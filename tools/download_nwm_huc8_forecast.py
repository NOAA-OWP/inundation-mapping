#!/usr/bin/env python3
"""
Extract NWM feature_ids for a target HUC8 using local WBD and NWM flows GeoPackages,
then download the 3-hr Analysis & Assimilation lookback (tm02, tm01, tm00) and
18-hr Short-Range forecast (f001-f018) hourly discharge values via HTTPS into a Parquet file.
"""

import argparse
import io
import os
import sys

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
import xarray as xr


# Use pyogrio for fast SQL/bbox-filtered GeoPackage reads
gpd.options.io_engine = "pyogrio"


def get_huc8_feature_ids(
    huc8: str, wbd_gpkg: str, flows_gpkg: str, wbd_layer: str | None = None, flows_layer: str | None = None
) -> list[int]:
    """
    Filter the WBD GeoPackage to the target HUC8 polygon and spatially query
    intersecting stream `ID` values from the nwm_flows GeoPackage.
    """
    if not os.path.exists(wbd_gpkg):
        raise FileNotFoundError(f"WBD GeoPackage not found: {wbd_gpkg}")
    if not os.path.exists(flows_gpkg):
        raise FileNotFoundError(f"NWM flows GeoPackage not found: {flows_gpkg}")

    print(f"Reading HUC8 {huc8} boundary from {os.path.basename(wbd_gpkg)}...")
    wbd_kwargs = {"where": f"HUC8 = '{huc8}'"}
    if wbd_layer:
        wbd_kwargs["layer"] = wbd_layer

    huc_gdf = gpd.read_file(wbd_gpkg, **wbd_kwargs)

    # Fallback in case HUC8 was stored as an integer column in the WBD gpkg
    if huc_gdf.empty:
        fallback_kwargs = {"where": f"HUC8 = {int(huc8)}"}
        if wbd_layer:
            fallback_kwargs["layer"] = wbd_layer
        try:
            huc_gdf = gpd.read_file(wbd_gpkg, **fallback_kwargs)
        except Exception:
            pass

    if huc_gdf.empty:
        print(f"HUC8 '{huc8}' was not found in {wbd_gpkg} (checked attribute 'HUC8').")
        sys.exit(1)

    # Check flows CRS by reading 1 row so the spatial mask aligns with nwm_flows
    sample_kwargs = {"rows": 1}
    if flows_layer:
        sample_kwargs["layer"] = flows_layer
    flows_sample = gpd.read_file(flows_gpkg, **sample_kwargs)

    if "ID" not in flows_sample.columns:
        raise KeyError(
            f"Attribute 'ID' not found in {flows_gpkg}. Available columns: {list(flows_sample.columns)}"
        )

    if huc_gdf.crs and flows_sample.crs and huc_gdf.crs != flows_sample.crs:
        huc_gdf = huc_gdf.to_crs(flows_sample.crs)

    huc_geom = huc_gdf.geometry.union_all()

    print(f"Querying intersecting stream IDs from {os.path.basename(flows_gpkg)}...")
    flows_kwargs = {"mask": huc_geom, "columns": ["ID"]}
    if flows_layer:
        flows_kwargs["layer"] = flows_layer

    # Bounding-box + mask read via spatial index, then exact intersection check
    flows_sub = gpd.read_file(flows_gpkg, **flows_kwargs)
    if not flows_sub.empty:
        flows_sub = flows_sub[flows_sub.intersects(huc_geom)]

    feature_ids = sorted(flows_sub["ID"].dropna().astype("int64").unique().tolist())
    return feature_ids


def build_nwm_https_list(date_str: str, cycle_hour: str, domain: str) -> list[tuple[str, str]]:
    """
    Build direct AWS S3 HTTPS URLs in chronological order:
      - 3-hour AnA lookback: tm02 (-2 hr), tm01 (-1 hr), tm00 (0 hr)
      - 18-hour Short-Range forecast: f001 (+1 hr) through f018 (+18 hr)
    """
    dom = domain.lower()
    dir_suffix = "" if dom == "conus" else f"_{dom}"
    pad = "" if dom == "conus" else "00"
    base = f"https://noaa-nwm-pds.s3.amazonaws.com/nwm.{date_str}"

    targets = []

    for lb in ("02", "01", "00"):
        url = (
            f"{base}/analysis_assim{dir_suffix}/"
            f"nwm.t{cycle_hour}z.analysis_assim.channel_rt.tm{lb}{pad}.{dom}.nc"
        )
        targets.append((f"AnA_tm{lb}", url))

    for fh in range(1, 19):
        f_str = f"{fh:03d}"
        url = (
            f"{base}/short_range{dir_suffix}/"
            f"nwm.t{cycle_hour}z.short_range.channel_rt.f{f_str}{pad}.{dom}.nc"
        )
        targets.append((f"ShortRange_f{f_str}", url))

    return targets


def extract_hourly_forecasts(
    huc8: str,
    wbd_gpkg: str,
    flows_gpkg: str,
    date_str: str,
    cycle_hour: str,
    output_dir: str,
    domain: str = "conus",
    wbd_layer: str | None = None,
    flows_layer: str | None = None,
) -> None:
    huc8 = str(huc8).strip().zfill(8)
    cycle_hour = str(cycle_hour).strip().zfill(2)

    feature_ids = get_huc8_feature_ids(
        huc8=huc8, wbd_gpkg=wbd_gpkg, flows_gpkg=flows_gpkg, wbd_layer=wbd_layer, flows_layer=flows_layer
    )
    if not feature_ids:
        print(f"No stream features found intersecting HUC8 {huc8}.")
        sys.exit(1)

    print(f"Found {len(feature_ids)} stream reaches in HUC8 {huc8}.\n")

    targets = build_nwm_https_list(date_str, cycle_hour, domain)

    valid_ids = None
    cached_positions = None
    hourly_dfs = []
    cycle_label = f"{date_str}_t{cycle_hour}z"

    print(f"Downloading 21 hourly timesteps (3 AnA + 18 Short-Range) for {cycle_label}...")

    # Reuse a single HTTPS connection pool across all 21 files
    with requests.Session() as session:
        for idx, (product_label, https_url) in enumerate(targets, start=1):
            try:
                resp = session.get(https_url, timeout=60)
                if resp.status_code in (403, 404):
                    print(f"  [{idx:02d}/21] MISSING on AWS ({resp.status_code}): {https_url}")
                    continue
                resp.raise_for_status()

                with io.BytesIO(resp.content) as bio, xr.open_dataset(bio, engine="h5netcdf") as ds:
                    nc_fids = ds["feature_id"].values

                    if valid_ids is None:
                        mask = np.isin(nc_fids, feature_ids)
                        cached_positions = np.flatnonzero(mask)
                        if cached_positions.size == 0:
                            print(
                                f"None of the {len(feature_ids)} HUC8 reaches exist in the NWM {domain} NetCDF."
                            )
                            sys.exit(1)
                        valid_ids = nc_fids[cached_positions].astype("int64")
                        print(f"Matched {len(valid_ids)} NWM modeled reaches. Extracting timesteps...")

                    # Fast positional slice if feature_id order matches, fallback to .sel() otherwise
                    if cached_positions is not None and np.array_equal(nc_fids[cached_positions], valid_ids):
                        q_cms = ds["streamflow"].isel(feature_id=cached_positions).values.reshape(-1)
                    else:
                        q_cms = ds["streamflow"].sel(feature_id=valid_ids).values.reshape(-1)

                    # Read time directly from the parent Dataset
                    valid_time = pd.to_datetime(ds["time"].values.reshape(-1)[0])

                    df_step = pd.DataFrame(
                        {
                            "feature_id": valid_ids,
                            "Valid_Time": valid_time,
                            "Streamflow_cms": q_cms.astype("float32").round(3),
                            "Streamflow_cfs": (q_cms * 35.3147).astype("float32").round(2),
                            "HUC8": huc8,
                            "Cycle": cycle_label,
                            "Product": product_label,
                        }
                    )
                    hourly_dfs.append(df_step)
                    print(f"  [{idx:02d}/21] {product_label:<16} | {valid_time:%Y-%m-%d %H:%M:%S}")

            except requests.RequestException as e:
                print(f"  [{idx:02d}/21] HTTP ERROR reading {product_label}: {e}")
            except Exception as e:
                print(f"  [{idx:02d}/21] ERROR reading {product_label}: {e}")

    if not hourly_dfs:
        print("\nNo forecast files could be retrieved. Verify the date and cycle hour are available on AWS.")
        sys.exit(1)

    os.makedirs(output_dir, exist_ok=True)
    combined_df = pd.concat(hourly_dfs, ignore_index=True)
    combined_df.sort_values(["feature_id", "Valid_Time"], inplace=True, ignore_index=True)

    # Dictionary-encode repeated string columns for a compact Parquet footprint
    for col in ("HUC8", "Cycle", "Product"):
        combined_df[col] = combined_df[col].astype("category")

    out_file = os.path.join(output_dir, f"NWM_AnA_ShortRange_HUC{huc8}_{date_str}_t{cycle_hour}z.parquet")
    combined_df.to_parquet(out_file, index=False, compression="zstd")

    print(f"\nExported {len(combined_df):,} rows ({len(hourly_dfs)} timesteps) to:\n  {out_file}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download NWM 3-hr AnA lookback + 18-hr Short-Range hourly discharge for a HUC8 to Parquet."
    )
    parser.add_argument("-u", "--huc8", required=True, type=str, help="8-digit HUC code (e.g., 05080002).")
    parser.add_argument(
        "-w",
        "--wbd-gpkg",
        required=True,
        type=str,
        help="Path to WBD HUC8 polygons GeoPackage (attribute: 'HUC8').",
    )
    parser.add_argument(
        "-f",
        "--flows-gpkg",
        required=True,
        type=str,
        help="Path to NWM flows streams GeoPackage (attribute: 'ID').",
    )
    parser.add_argument(
        "-d",
        "--date",
        required=True,
        type=str,
        help="Forecast cycle date in YYYYMMDD format (e.g., 20261223).",
    )
    parser.add_argument(
        "-t",
        "--hour",
        required=True,
        type=str,
        help="Forecast cycle hour in UTC, 00-23 (e.g., 00, 06, 12, 18).",
    )
    parser.add_argument(
        "-o", "--output-dir", required=True, type=str, help="Output directory for the generated Parquet file."
    )
    parser.add_argument(
        "--domain",
        default="conus",
        choices=["conus", "hawaii", "puertorico", "alaska"],
        help="NWM model domain (default: conus).",
    )
    parser.add_argument(
        "--wbd-layer",
        default=None,
        type=str,
        help="Optional layer name inside the WBD GeoPackage (if multi-layer).",
    )
    parser.add_argument(
        "--flows-layer",
        default=None,
        type=str,
        help="Optional layer name inside the NWM flows GeoPackage (if multi-layer).",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    extract_hourly_forecasts(
        huc8=args.huc8,
        wbd_gpkg=args.wbd_gpkg,
        flows_gpkg=args.flows_gpkg,
        date_str=args.date,
        cycle_hour=args.hour,
        output_dir=args.output_dir,
        domain=args.domain,
        wbd_layer=args.wbd_layer,
        flows_layer=args.flows_layer,
    )
