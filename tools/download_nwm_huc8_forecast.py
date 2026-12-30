#!/usr/bin/env python3
"""
Extract NWM feature_ids for a target HUC8 (from local WBD + NWM flows GeoPackages
or an existing HUC8 inundation Zarr store), then download the 3-hr Analysis &
Assimilation lookback (tm02, tm01, tm00) plus either:
  - Short-Range forecast (f001-f018, hourly)
  - Medium-Range forecast (mem1 or blend: f001-f240; mem2-mem6: f001-f204)
via concurrent HTTPS requests into a Zstd-compressed Parquet file.
"""

import argparse
import io
import os
import sys
from collections import deque
from concurrent.futures import ThreadPoolExecutor

import geopandas as gpd
import numpy as np
import pandas as pd
import requests
import xarray as xr
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# Use pyogrio for fast SQL/bbox-filtered GeoPackage reads
gpd.options.io_engine = "pyogrio"

MEDIUM_RANGE_VALID_CYCLES = ("00", "06", "12", "18")
MEDIUM_RANGE_VALID_DOMAINS = ("conus", "alaska")


def get_feature_ids_from_zarr(zarr_path: str) -> list[int]:
    """Read the 1D `feature_ids` crosswalk array directly from a HUC8 Zarr store."""
    import zarr

    if not os.path.exists(zarr_path):
        raise FileNotFoundError(f"Zarr store not found: {zarr_path}")

    print(f"Reading feature_ids from Zarr store: {os.path.basename(zarr_path)}...")
    root = zarr.open_group(zarr_path, mode="r")
    if "feature_ids" not in root:
        raise KeyError(f"'feature_ids' array not found in {zarr_path}")

    fids = np.asarray(root["feature_ids"][:], dtype="int64")
    fids = fids[fids > 0]  # Skip slot 0 NoData sentinel
    return sorted(np.unique(fids).tolist())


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


def default_max_lead_hours(forecast_range: str, domain: str, member: str) -> int:
    """Return standard operational NWM maximum forecast lead hours."""
    dom = domain.lower()
    if forecast_range == "short":
        if dom == "conus":
            return 18
        if dom in ("puertorico", "hawaii"):
            return 48
        if dom == "alaska":
            return 15  # 15 hrs at 00/12z (45 hrs at 06/18z; override via --max-lead-hours if needed)
        return 18

    # Medium-Range: mem1 and blend run out to 240 hrs (10 days); mem2-mem6 run out to 204 hrs (8.5 days)
    if member == "blend" or member == "1":
        return 240
    return 204


def build_nwm_https_list(
    date_str: str,
    cycle_hour: str,
    domain: str,
    forecast_range: str = "short",
    member: str = "1",
    include_ana: bool = True,
    max_lead_hours: int | None = None,
    step_hours: int = 1,
) -> list[tuple[str, str]]:
    """
    Build direct AWS S3 HTTPS URLs in chronological order:
      - Optional 3-hour AnA lookback: tm02 (-2 hr), tm01 (-1 hr), tm00 (0 hr)
      - Short-Range or Medium-Range forecast lead times
    """
    dom = domain.lower()
    base = f"https://noaa-nwm-pds.s3.amazonaws.com/nwm.{date_str}"

    if forecast_range == "medium":
        if dom not in MEDIUM_RANGE_VALID_DOMAINS:
            raise ValueError(
                f"Medium-Range channel_rt forecasts are available for {MEDIUM_RANGE_VALID_DOMAINS}, "
                f"not '{domain}'."
            )
        if cycle_hour not in MEDIUM_RANGE_VALID_CYCLES:
            raise ValueError(
                f"Medium-Range forecasts only run at {MEDIUM_RANGE_VALID_CYCLES} UTC cycles "
                f"(got t{cycle_hour}z)."
            )

    if step_hours < 1:
        raise ValueError("--step-hours must be >= 1.")

    lead_limit = (
        max_lead_hours
        if (max_lead_hours is not None and max_lead_hours > 0)
        else default_max_lead_hours(forecast_range, dom, member)
    )

    targets: list[tuple[str, str]] = []

    # 1. 3-hour Analysis & Assimilation lookback (only Hawaii uses 4-digit minute padding tm0000)
    if include_ana:
        ana_dir = "analysis_assim" if dom == "conus" else f"analysis_assim_{dom}"
        tm_pad = "00" if dom == "hawaii" else ""
        for lb in ("02", "01", "00"):
            url = f"{base}/{ana_dir}/" f"nwm.t{cycle_hour}z.analysis_assim.channel_rt.tm{lb}{tm_pad}.{dom}.nc"
            targets.append((f"AnA_tm{lb}", url))

    # 2. Forecast files (Short-Range vs. Medium-Range)
    if forecast_range == "short":
        sr_dir = "short_range" if dom == "conus" else f"short_range_{dom}"
        f_pad = "00" if dom == "hawaii" else ""
        for fh in range(step_hours, lead_limit + 1, step_hours):
            f_str = f"{fh:03d}"
            url = f"{base}/{sr_dir}/" f"nwm.t{cycle_hour}z.short_range.channel_rt.f{f_str}{f_pad}.{dom}.nc"
            targets.append((f"ShortRange_f{f_str}", url))

    else:
        # Medium-Range ensemble member (1..6) or National Blend (blend)
        if member == "blend":
            mr_dir = "medium_range_blend" if dom == "conus" else f"medium_range_blend_{dom}"
            file_prod = "medium_range_blend.channel_rt"
            label_prefix = "MediumRange_blend"
        else:
            mr_dir = f"medium_range_mem{member}" if dom == "conus" else f"medium_range_{dom}_mem{member}"
            file_prod = f"medium_range.channel_rt_{member}"
            label_prefix = f"MediumRange_mem{member}"

        for fh in range(step_hours, lead_limit + 1, step_hours):
            f_str = f"{fh:03d}"
            url = f"{base}/{mr_dir}/nwm.t{cycle_hour}z.{file_prod}.f{f_str}.{dom}.nc"
            targets.append((f"{label_prefix}_f{f_str}", url))

    return targets


def _build_http_session(pool_size: int) -> requests.Session:
    """Create a persistent requests.Session with connection pooling and transient retries."""
    session = requests.Session()
    retry = Retry(
        total=3, backoff_factor=0.5, status_forcelist=(500, 502, 503, 504), allowed_methods=("GET",)
    )
    adapter = HTTPAdapter(pool_connections=pool_size, pool_maxsize=pool_size, max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def _download_netcdf_bytes(
    session: requests.Session, url: str, timeout: int = 60
) -> tuple[int | None, bytes | None, str | None]:
    """Fetch a single NetCDF file into memory; safe to run inside worker threads."""
    try:
        resp = session.get(url, timeout=timeout)
        if resp.status_code in (403, 404):
            return resp.status_code, None, None
        resp.raise_for_status()
        return 200, resp.content, None
    except requests.RequestException as exc:
        return None, None, str(exc)


def extract_hourly_forecasts(
    huc8: str,
    date_str: str,
    cycle_hour: str,
    output_dir: str,
    wbd_gpkg: str | None = None,
    flows_gpkg: str | None = None,
    zarr_store: str | None = None,
    forecast_range: str = "short",
    member: str = "1",
    include_ana: bool = True,
    max_lead_hours: int | None = None,
    step_hours: int = 1,
    domain: str = "conus",
    wbd_layer: str | None = None,
    flows_layer: str | None = None,
    workers: int = 6,
) -> None:
    huc8 = str(huc8).strip().zfill(8)
    cycle_hour = str(cycle_hour).strip().zfill(2)
    forecast_range = forecast_range.lower().strip()
    member = str(member).lower().strip()

    # Validate URL configuration early before querying large GeoPackages
    targets = build_nwm_https_list(
        date_str=date_str,
        cycle_hour=cycle_hour,
        domain=domain,
        forecast_range=forecast_range,
        member=member,
        include_ana=include_ana,
        max_lead_hours=max_lead_hours,
        step_hours=step_hours,
    )

    # Resolve HUC8 feature_ids from Zarr store or local WBD + nwm_flows GeoPackages
    if zarr_store:
        feature_ids = get_feature_ids_from_zarr(zarr_store)
    else:
        if not wbd_gpkg or not flows_gpkg:
            raise ValueError("Provide either --zarr OR both --wbd-gpkg and --flows-gpkg.")
        feature_ids = get_huc8_feature_ids(
            huc8=huc8, wbd_gpkg=wbd_gpkg, flows_gpkg=flows_gpkg, wbd_layer=wbd_layer, flows_layer=flows_layer
        )

    if not feature_ids:
        print(f"No stream features found for HUC8 {huc8}.")
        sys.exit(1)

    print(f"Found {len(feature_ids)} stream reaches in HUC8 {huc8}.\n")

    total_files = len(targets)
    width_pad = len(str(total_files))
    cycle_label = f"{date_str}_t{cycle_hour}z"
    ana_desc = "3 AnA + " if include_ana else ""
    fcst_count = total_files - (3 if include_ana else 0)
    range_desc = (
        "Short-Range"
        if forecast_range == "short"
        else f"Medium-Range ({'blend' if member == 'blend' else f'mem{member}'})"
    )

    print(
        f"Downloading {total_files} timesteps ({ana_desc}{fcst_count} {range_desc}) "
        f"for {cycle_label} using {max(1, workers)} worker(s)..."
    )

    valid_ids: np.ndarray | None = None
    cached_positions: np.ndarray | None = None
    hourly_dfs: list[pd.DataFrame] = []

    max_workers = max(1, int(workers))
    max_inflight = max_workers * 2  # Keeps concurrent speed high and RAM bounded

    with _build_http_session(pool_size=max_inflight) as session:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            target_iter = iter(enumerate(targets, start=1))
            inflight = deque()

            # Prime the sliding download queue
            for _ in range(min(max_inflight, total_files)):
                idx, (prod_lbl, url) = next(target_iter)
                fut = pool.submit(_download_netcdf_bytes, session, url)
                inflight.append((idx, prod_lbl, url, fut))

            while inflight:
                idx, product_label, https_url, fut = inflight.popleft()

                # Top up queue with the next file while we decode this one
                try:
                    next_idx, (next_lbl, next_url) = next(target_iter)
                    next_fut = pool.submit(_download_netcdf_bytes, session, next_url)
                    inflight.append((next_idx, next_lbl, next_url, next_fut))
                except StopIteration:
                    pass

                status_code, content_bytes, http_err = fut.result()

                if status_code in (403, 404):
                    print(
                        f"  [{idx:0{width_pad}d}/{total_files}] "
                        f"MISSING on AWS ({status_code}): {https_url}"
                    )
                    continue

                if http_err is not None or content_bytes is None:
                    print(
                        f"  [{idx:0{width_pad}d}/{total_files}] "
                        f"HTTP ERROR reading {product_label}: {http_err}"
                    )
                    continue

                try:
                    with io.BytesIO(content_bytes) as bio, xr.open_dataset(bio, engine="h5netcdf") as ds:
                        nc_fids = ds["feature_id"].values

                        if valid_ids is None:
                            mask = np.isin(nc_fids, feature_ids)
                            cached_positions = np.flatnonzero(mask)
                            if cached_positions.size == 0:
                                print(
                                    f"None of the {len(feature_ids)} HUC8 reaches exist "
                                    f"in the NWM {domain} NetCDF."
                                )
                                sys.exit(1)
                            valid_ids = nc_fids[cached_positions].astype("int64")
                            print(f"Matched {len(valid_ids)} NWM modeled reaches. " "Extracting timesteps...")

                        if cached_positions is not None and np.array_equal(
                            nc_fids[cached_positions], valid_ids
                        ):
                            q_cms = ds["streamflow"].isel(feature_id=cached_positions).values.reshape(-1)
                        else:
                            q_cms = ds["streamflow"].sel(feature_id=valid_ids).values.reshape(-1)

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
                        print(
                            f"  [{idx:0{width_pad}d}/{total_files}] "
                            f"{product_label:<24} | {valid_time:%Y-%m-%d %H:%M:%S}"
                        )
                except Exception as exc:
                    print(f"  [{idx:0{width_pad}d}/{total_files}] " f"ERROR reading {product_label}: {exc}")
                finally:
                    del content_bytes

    if not hourly_dfs:
        print(
            "\nNo forecast files could be retrieved. " "Verify the date and cycle hour are available on AWS."
        )
        sys.exit(1)

    os.makedirs(output_dir, exist_ok=True)
    combined_df = pd.concat(hourly_dfs, ignore_index=True)
    combined_df.sort_values(["feature_id", "Valid_Time"], inplace=True, ignore_index=True)

    # Dictionary-encode repeated string columns for a compact Parquet footprint
    for col in ("HUC8", "Cycle", "Product"):
        combined_df[col] = combined_df[col].astype("category")

    ana_prefix = "AnA_" if include_ana else ""
    if forecast_range == "short":
        prod_tag = f"{ana_prefix}ShortRange"
    else:
        mem_tag = "blend" if member == "blend" else f"mem{member}"
        prod_tag = f"{ana_prefix}MediumRange_{mem_tag}"

    out_file = os.path.join(output_dir, f"NWM_{prod_tag}_HUC{huc8}_{date_str}_t{cycle_hour}z.parquet")
    combined_df.to_parquet(out_file, index=False, compression="zstd")

    print(f"\nExported {len(combined_df):,} rows ({len(hourly_dfs)} timesteps) to:\n" f"  {out_file}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download NWM 3-hr AnA lookback + Short-Range (18-hr) or Medium-Range "
            "(up to 240-hr) discharge for a HUC8 to Parquet."
        )
    )
    parser.add_argument("-u", "--huc8", required=True, type=str, help="8-digit HUC code (e.g., 05080002).")
    parser.add_argument(
        "-r",
        "--forecast-range",
        "--range",
        dest="forecast_range",
        default="short",
        choices=["short", "medium"],
        help="Forecast product range: 'short' (18-hr) or 'medium' (up to 240-hr). Default: short.",
    )
    parser.add_argument(
        "-m",
        "--member",
        default="1",
        choices=["1", "2", "3", "4", "5", "6", "blend"],
        help=(
            "Medium-Range member when -r medium is selected: '1' (240-hr GFS member 1, default), "
            "'2'-'6' (204-hr GFS ensemble members), or 'blend' (240-hr National Blend)."
        ),
    )
    parser.add_argument(
        "-w",
        "--wbd-gpkg",
        default=None,
        type=str,
        help="Path to WBD HUC8 polygons GeoPackage (attribute: 'HUC8').",
    )
    parser.add_argument(
        "-f",
        "--flows-gpkg",
        default=None,
        type=str,
        help="Path to NWM flows streams GeoPackage (attribute: 'ID').",
    )
    parser.add_argument(
        "-z",
        "--zarr",
        default=None,
        type=str,
        help="Optional path to an existing HUC8 Zarr store to read 'feature_ids' directly.",
    )
    parser.add_argument(
        "-d",
        "--date",
        required=True,
        type=str,
        help="Forecast cycle date in YYYYMMDD format (e.g., 20261228).",
    )
    parser.add_argument(
        "-t",
        "--hour",
        required=True,
        type=str,
        help="Forecast cycle hour in UTC (00-23 for short; 00, 06, 12, or 18 for medium).",
    )
    parser.add_argument(
        "-o", "--output-dir", required=True, type=str, help="Output directory for the generated Parquet file."
    )
    parser.add_argument(
        "--max-lead-hours",
        default=None,
        type=int,
        help="Optional maximum forecast lead hour override (e.g., 120 for a 5-day medium-range slice).",
    )
    parser.add_argument(
        "--step-hours",
        default=1,
        type=int,
        help="Forecast timestep interval in hours (default: 1; use 3 or 6 to subsample medium-range).",
    )
    parser.add_argument(
        "--no-ana",
        action="store_true",
        help="Skip the 3-hour Analysis & Assimilation lookback (tm02, tm01, tm00).",
    )
    parser.add_argument(
        "-j", "--workers", default=6, type=int, help="Concurrent HTTPS download threads (default: 6)."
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
    try:
        extract_hourly_forecasts(
            huc8=args.huc8,
            date_str=args.date,
            cycle_hour=args.hour,
            output_dir=args.output_dir,
            wbd_gpkg=args.wbd_gpkg,
            flows_gpkg=args.flows_gpkg,
            zarr_store=args.zarr,
            forecast_range=args.forecast_range,
            member=args.member,
            include_ana=not args.no_ana,
            max_lead_hours=args.max_lead_hours,
            step_hours=args.step_hours,
            domain=args.domain,
            wbd_layer=args.wbd_layer,
            flows_layer=args.flows_layer,
            workers=args.workers,
        )
    except ValueError as err:
        print(f"Configuration error: {err}", file=sys.stderr)
        sys.exit(1)
