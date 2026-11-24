#!/usr/bin/env python3

"""
Download per-state OSM data from Geofabrik and extract depression/pit polygons.
Processes states in parallel, utilizes local caching, and merges results into a single GeoParquet file.
"""

import argparse
import os
import random
import shlex
import shutil
import subprocess
import sys
import time
import traceback
from datetime import datetime, timezone
from pathlib import Path

import geopandas as gpd
import pandas as pd
import requests
from dotenv import load_dotenv
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.utils.io import write_geodataframe
from src.utils.shared_functions import run_with_mp, setup_mp_file_logger


gpd.options.io_engine = "pyogrio"

srcDir = os.getenv('srcDir')
load_dotenv(f'{srcDir}/bash_variables.env')

AMERICAN_OCEANIA_SLUG = "american-oceania"
GEOFABRIK_BASE_URL = "https://download.geofabrik.de/north-america/us"
GEOFABRIK_URL_OVERRIDES = {
    AMERICAN_OCEANIA_SLUG: "https://download.geofabrik.de/australia-oceania/american-oceania-latest.osm.pbf",
    "us-virgin-islands": "https://download.geofabrik.de/north-america/us/us-virgin-islands/us-virgin-islands-latest.osm.pbf",
}

# Standard FIM state list
ALL_STATES = [
    "alabama",
    "alaska",
    "arizona",
    "arkansas",
    "california",
    "colorado",
    "connecticut",
    "delaware",
    "district-of-columbia",
    "florida",
    "georgia",
    "hawaii",
    "idaho",
    "illinois",
    "indiana",
    "iowa",
    "kansas",
    "kentucky",
    "louisiana",
    "maine",
    "maryland",
    "massachusetts",
    "michigan",
    "minnesota",
    "mississippi",
    "missouri",
    "montana",
    "nebraska",
    "nevada",
    "new-hampshire",
    "new-jersey",
    "new-mexico",
    "new-york",
    "north-carolina",
    "north-dakota",
    "ohio",
    "oklahoma",
    "oregon",
    "pennsylvania",
    "rhode-island",
    "south-carolina",
    "south-dakota",
    "tennessee",
    "texas",
    "utah",
    "vermont",
    "virginia",
    "washington",
    "west-virginia",
    "wisconsin",
    "wyoming",
    "puerto-rico",
    AMERICAN_OCEANIA_SLUG,
]


def _pbf_url(state: str) -> str:
    return GEOFABRIK_URL_OVERRIDES.get(state, f"{GEOFABRIK_BASE_URL}/{state}-latest.osm.pbf")


def _download_pbf(state: str, pbf_dir: Path, overwrite: bool, file_logger, screen_queue) -> Path:
    dest = pbf_dir / f"{state}-latest.osm.pbf"

    if dest.exists() and not overwrite:
        msg = f"Cached PBF found for {state}. Skipping download."
        file_logger.info(msg)
        screen_queue.put(msg)
        return dest

    url = _pbf_url(state)

    # 1. Stagger the initial connections (Jitter)
    sleep_time = random.uniform(1, 15)
    time.sleep(sleep_time)

    msg = f"Downloading {url} (staggered {sleep_time:.1f}s)"
    file_logger.info(msg)
    screen_queue.put(msg)

    # 2. Implement robust API retry logic with exponential backoff
    session = requests.Session()
    retries = Retry(total=5, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504])
    session.mount('https://', HTTPAdapter(max_retries=retries))

    with session.get(url, stream=True, timeout=600) as r:
        r.raise_for_status()
        # Ensure the raw stream doesn't automatically decode zipped data if Geofabrik starts compressing streams
        r.raw.read_chunked = False

        with open(dest, "wb") as f:
            # 3. Optimized I/O stream copy
            shutil.copyfileobj(r.raw, f)

    return dest


def _run_osmium(cmd: list, file_logger) -> None:
    file_logger.info(f"Running: {' '.join(cmd)}")
    try:
        subprocess.run(cmd, check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as e:
        file_logger.error(f"Command failed: {' '.join(cmd)}\n{e.stderr}")
        raise


def _osmium_filter_export(pbf_path: Path, geojson_path: Path, file_logger, screen_queue):
    filtered_pbf = geojson_path.with_suffix(".filtered.osm.pbf")

    # Removed the comma: "wr/" correctly targets ways and relations
    filter_expr = ["wr/landuse=quarry,quaryy,landfill", "wr/man_made=excavation,wastewater_plant"]

    filter_cmd = [
        "osmium",
        "tags-filter",
        str(pbf_path),
        *filter_expr,
        "-o",
        str(filtered_pbf),
        "--overwrite",
        "--no-progress",
    ]
    _run_osmium(filter_cmd, file_logger)

    export_cmd = [
        "osmium",
        "export",
        str(filtered_pbf),
        "-o",
        str(geojson_path),
        "-f",
        "geojson",
        "-a",
        "id",
        "--overwrite",
        "--no-progress",
    ]
    _run_osmium(export_cmd, file_logger)

    filtered_pbf.unlink(missing_ok=True)


def _write_quarry_parquet(state: str, pbf_path: Path, parquet_dir: Path, file_logger, screen_queue):
    geojson_path = pbf_path.parent / f"{state}_quarries.geojson"
    _osmium_filter_export(pbf_path, geojson_path, file_logger, screen_queue)

    gdf = gpd.read_file(geojson_path)
    geojson_path.unlink(missing_ok=True)

    gdf = gdf[gdf.geometry.geom_type.isin(["Polygon", "MultiPolygon"])]

    if gdf.empty:
        msg = f"[quarries] {state}: no polygons found, skipping"
        file_logger.warning(msg)
        screen_queue.put(msg)
        return

    KEEP_COLS = {"@id", "landuse", "man_made"}
    gdf = gdf.drop(
        columns=[c for c in gdf.columns if c not in KEEP_COLS and c != gdf.geometry.name], errors="ignore"
    )

    if "@id" in gdf.columns:
        gdf = gdf.rename(columns={"@id": "osmid"})
        gdf["osmid"] = gdf["osmid"].astype(str)

    gdf = gdf.to_crs("EPSG:4326").copy()

    out_path = parquet_dir / f"{state}_quarries.parquet"
    write_geodataframe(gdf, out_path, index=False)

    msg = f"[quarries] {state}: wrote {len(gdf)} features -> {out_path.name}"
    file_logger.info(msg)
    screen_queue.put(msg)


def per_state_job(state, pbf_dir, parquet_dir, keep_pbf, overwrite, file_logger, screen_queue, task_id):
    try:
        parquet_out = parquet_dir / f"{state}_quarries.parquet"

        if parquet_out.exists() and not overwrite:
            msg = f"[{task_id}] Parquet file already exists, skipping processing."
            file_logger.info(msg)
            screen_queue.put(msg)
            return 1, [True]

        pbf_path = _download_pbf(state, pbf_dir, overwrite, file_logger, screen_queue)
        _write_quarry_parquet(state, pbf_path, parquet_dir, file_logger, screen_queue)

        if not keep_pbf:
            pbf_path.unlink(missing_ok=True)

        return 1, [True]

    except Exception as e:
        file_logger.error(f"[{task_id}] Failed: {e}")
        file_logger.error(traceback.format_exc())
        return 0, [False]


def merge_to_parquet(parquet_dir: Path, output_parquet: Path, file_logger):
    """Reads all intermediate state parquets and exports a unified GeoParquet file."""
    file_logger.info("Merging state parquets into final GeoParquet...")
    print("Merging state parquets into final GeoParquet...")

    parquet_files = list(parquet_dir.glob("*_quarries.parquet"))

    if not parquet_files:
        file_logger.warning("No parquet files generated. Skipping GeoParquet merge.")
        return

    gdfs = [gpd.read_parquet(pf) for pf in parquet_files]
    merged_gdf = gpd.GeoDataFrame(pd.concat(gdfs, ignore_index=True), crs="EPSG:4326")

    merged_gdf.to_parquet(output_parquet, index=False, write_covering_bbox=True)

    file_logger.info(f"Successfully wrote {len(merged_gdf)} total features to {output_parquet.name}")
    print(f"Successfully wrote {len(merged_gdf)} total features to {output_parquet.name}")


def pull_osm_quarries(
    output_dir: str,
    states: str = "",
    keep_pbf: bool = False,
    overwrite: bool = False,
    cli_args: str | None = None,
) -> None:
    start_time = datetime.now(timezone.utc)
    out = Path(output_dir)

    pbf_dir = out / "states_pbf"
    parquet_dir = out / "states_parquet"
    final_parquet = out / "us_quarries_excavations.parquet"

    for d in (pbf_dir, parquet_dir):
        d.mkdir(parents=True, exist_ok=True)

    log_path = out / f"pull_quarries_{start_time.strftime('%Y%m%d-%H%M')}.log"
    file_logger = setup_mp_file_logger(str(log_path), "pull_quarries")

    selected = [s.strip() for s in states.split()] if states.strip() else ALL_STATES

    tasks_args_list = [
        {
            "state": state,
            "pbf_dir": pbf_dir,
            "parquet_dir": parquet_dir,
            "keep_pbf": keep_pbf,
            "overwrite": overwrite,
        }
        for state in selected
    ]

    mp_results = run_with_mp(
        task_function=per_state_job,
        tasks_args_list=tasks_args_list,
        file_logger=file_logger,
        max_workers=4,
        task_id_key="state",
        show_progress=True,
    )

    failed = [k for k, v in mp_results.items() if not v[0]]

    if not failed:
        merge_to_parquet(parquet_dir, final_parquet, file_logger)

        if not keep_pbf:
            shutil.rmtree(parquet_dir, ignore_errors=True)
            shutil.rmtree(pbf_dir, ignore_errors=True)

    duration = datetime.now(timezone.utc) - start_time
    print(f"Done. Duration: {str(duration).split('.')[0]}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Download OSM extracts and output a unified Quarry/Excavation GeoParquet."
    )
    parser.add_argument("-o", "--output_dir", required=True, help="Root output folder.")
    parser.add_argument(
        "-s", "--states", default="", help="Optional space-delimited state slugs (e.g. 'delaware')."
    )
    parser.add_argument(
        "-k",
        "--keep_pbf",
        action="store_true",
        help="Keep downloaded .osm.pbf and intermediate parquet files.",
    )
    parser.add_argument(
        "-w",
        "--overwrite",
        action="store_true",
        help="Force download and processing even if cached files exist.",
    )

    args = vars(parser.parse_args())
    args["cli_args"] = shlex.join(sys.argv)
    pull_osm_quarries(**args)
