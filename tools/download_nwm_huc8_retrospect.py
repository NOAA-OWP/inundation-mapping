#!/usr/bin/env python3
"""
Extract NWM feature_ids for a target HUC8 using local WBD and NWM flows GeoPackages
(or directly from an existing HUC8 Q_thresh inundation Zarr store), then slice
hourly retrospective streamflow from NOAA's public AWS NWM Retrospective Zarr archive
over HTTPS (no s3fs/aiobotocore needed) and export to a Zstd-compressed Parquet file.
"""

import argparse
import os
import sys

import geopandas as gpd
import numpy as np
import pandas as pd
import xarray as xr


# Use pyogrio for fast SQL/bbox-filtered GeoPackage reads
gpd.options.io_engine = "pyogrio"

# Public HTTPS endpoints for NWM Retrospective CHRTOUT Zarr stores (bypasses s3fs/aiobotocore)
RETRO_ZARR_URLS = {
    "3.0": {
        "conus": "https://noaa-nwm-retrospective-3-0-pds.s3.amazonaws.com/CONUS/zarr/chrtout.zarr",
        "alaska": "https://noaa-nwm-retrospective-3-0-pds.s3.amazonaws.com/Alaska/zarr/chrtout.zarr",
        "hawaii": "https://noaa-nwm-retrospective-3-0-pds.s3.amazonaws.com/Hawaii/zarr/chrtout.zarr",
        "puertorico": "https://noaa-nwm-retrospective-3-0-pds.s3.amazonaws.com/PR/zarr/chrtout.zarr",
    },
    "2.1": {"conus": "https://noaa-nwm-retrospective-2-1-zarr-pds.s3.amazonaws.com/chrtout.zarr"},
}


def get_feature_ids_from_qthresh_zarr(qthresh_zarr_path: str) -> list[int]:
    """
    Read the exact 1D `feature_ids` crosswalk table directly from an existing
    HUC8 Q_thresh inundation Zarr store (skipping index 0 reserved for NoData).
    """
    import zarr

    if not os.path.exists(qthresh_zarr_path):
        raise FileNotFoundError(f"Q_thresh Zarr store not found: {qthresh_zarr_path}")

    print(f"Reading feature_ids crosswalk from Zarr store: {os.path.basename(qthresh_zarr_path)}...")
    root = zarr.open_group(qthresh_zarr_path, mode="r")
    if "feature_ids" not in root:
        raise KeyError(f"'feature_ids' array not found in {qthresh_zarr_path}")

    fids = np.asarray(root["feature_ids"][:], dtype="int64")
    fids = fids[fids > 0]  # Drop slot 0 NoData sentinel
    return sorted(np.unique(fids).tolist())


def get_huc8_feature_ids_from_gpkg(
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

    flows_sub = gpd.read_file(flows_gpkg, **flows_kwargs)
    if not flows_sub.empty:
        flows_sub = flows_sub[flows_sub.intersects(huc_geom)]

    return sorted(flows_sub["ID"].dropna().astype("int64").unique().tolist())


def parse_utc_timestamp(ts_str: str, is_end: bool = False) -> pd.Timestamp:
    """
    Parse YYYY-MM-DD, YYYYMMDD, YYYY-MM-DDTHH:MM, or 'YYYY-MM-DD HH:MM' into naive UTC Timestamp.
    If only a date (YYYY-MM-DD or YYYYMMDD) is given for --end, expand to 23:00:00 of that day.
    """
    s = ts_str.strip()
    date_only = len(s) in (8, 10) and ":" not in s and "T" not in s
    ts = pd.to_datetime(s, utc=False)
    if ts.tzinfo is not None:
        ts = ts.tz_convert("UTC").tz_localize(None)
    if is_end and date_only:
        ts = ts + pd.Timedelta(hours=23)
    return ts


def download_retrospective_flows(
    huc8: str,
    start_str: str,
    end_str: str,
    output_dir: str,
    wbd_gpkg: str | None = None,
    flows_gpkg: str | None = None,
    qthresh_zarr: str | None = None,
    nwm_version: str = "3.0",
    domain: str = "conus",
    zarr_url: str | None = None,
    peak_only: bool = False,
    layout: str = "long",
    time_batch_hours: int = 2160,  # Process in ~90-day batches to keep RAM predictable
    wbd_layer: str | None = None,
    flows_layer: str | None = None,
) -> None:
    huc8 = str(huc8).strip().zfill(8)
    start_ts = parse_utc_timestamp(start_str, is_end=False)
    end_ts = parse_utc_timestamp(end_str, is_end=True)

    if end_ts < start_ts:
        raise ValueError(f"--end ({end_ts}) must be >= --start ({start_ts}).")

    # 1. Resolve target feature_ids (either from existing Q_thresh Zarr store or WBD + nwm_flows GPKGs)
    if qthresh_zarr:
        feature_ids = get_feature_ids_from_qthresh_zarr(qthresh_zarr)
    else:
        if not wbd_gpkg or not flows_gpkg:
            raise ValueError("Provide either --qthresh-zarr OR both --wbd-gpkg and --flows-gpkg.")
        feature_ids = get_huc8_feature_ids_from_gpkg(
            huc8=huc8, wbd_gpkg=wbd_gpkg, flows_gpkg=flows_gpkg, wbd_layer=wbd_layer, flows_layer=flows_layer
        )

    if not feature_ids:
        print(f"No stream feature_ids found for HUC8 {huc8}.")
        sys.exit(1)

    print(f"Identified {len(feature_ids)} target feature_ids for HUC8 {huc8}.")

    # 2. Resolve retrospective Zarr URL
    dom = domain.lower()
    if zarr_url is None:
        ver_map = RETRO_ZARR_URLS.get(nwm_version, {})
        if dom not in ver_map:
            raise ValueError(
                f"Domain '{domain}' is not available in NWM Retrospective v{nwm_version}. "
                f"Available: {list(ver_map.keys())}"
            )
        zarr_url = ver_map[dom]

    print(f"\nOpening NWM v{nwm_version} Retrospective Zarr store over HTTPS:\n  {zarr_url}")
    ds = xr.open_zarr(zarr_url, consolidated=True)

    # Validate date bounds against the retrospective archive
    archive_start = pd.to_datetime(ds["time"].values[0])
    archive_end = pd.to_datetime(ds["time"].values[-1])
    if start_ts < archive_start or end_ts > archive_end:
        print(
            f"Requested window [{start_ts} -> {end_ts}] falls outside archive bounds "
            f"[{archive_start} -> {archive_end}]."
        )
        start_ts = max(start_ts, archive_start)
        end_ts = min(end_ts, archive_end)
        if end_ts < start_ts:
            sys.exit(1)
        print(f"Clamped query window to [{start_ts} -> {end_ts}].")

    # 3. Match feature_ids by integer position so xarray slices Zarr chunks cleanly
    print("Matching HUC8 feature_ids against Zarr coordinate index...")
    zarr_fids = ds["feature_id"].values
    mask = np.isin(zarr_fids, feature_ids)
    fid_positions = np.flatnonzero(mask)

    if fid_positions.size == 0:
        print(f"None of the {len(feature_ids)} HUC8 reaches exist in {zarr_url}.")
        sys.exit(1)

    valid_ids = zarr_fids[fid_positions].astype("int64")
    print(f"Matched {len(valid_ids)} modeled reaches in NWM v{nwm_version} ({domain}).")

    # Slice time first, then integer-index feature_id
    da_window = ds["streamflow"].sel(time=slice(start_ts, end_ts)).isel(feature_id=fid_positions)
    times_all = pd.to_datetime(da_window["time"].values)
    n_steps = len(times_all)

    if n_steps == 0:
        print("No hourly timesteps matched the requested date window.")
        sys.exit(1)

    print(
        f"Downloading {n_steps:,} hourly timesteps "
        f"({times_all[0]:%Y-%m-%d %H:%M} to {times_all[-1]:%Y-%m-%d %H:%M} UTC)..."
    )

    # 4. Pull data in time batches so multi-year queries stay fast and low-memory
    q_batches = []
    for t0 in range(0, n_steps, time_batch_hours):
        t1 = min(t0 + time_batch_hours, n_steps)
        # Load chunk batch into a (T_batch, N_reaches) float32 NumPy array (xarray auto-applies scale_factor)
        batch_vals = da_window.isel(time=slice(t0, t1)).values.astype("float32")
        q_batches.append(batch_vals)
        print(
            f"  Fetched hours {t0 + 1:,}–{t1:,} / {n_steps:,} "
            f"({times_all[t0]:%Y-%m-%d %H:%M} -> {times_all[t1 - 1]:%Y-%m-%d %H:%M})"
        )

    # Full matrix of shape (n_steps, n_reaches) in cms
    q_matrix = np.concatenate(q_batches, axis=0)
    source_tag = f"NWM_Retro_v{nwm_version}"
    start_tag = times_all[0].strftime("%Y%m%d%H")
    end_tag = times_all[-1].strftime("%Y%m%d%H")

    os.makedirs(output_dir, exist_ok=True)

    # 5. Format output Parquet for inundation Zarr workflows
    if peak_only:
        # Collapse window to peak discharge per feature_id (ideal for peak event inundation Zarr runs)
        safe_q = np.where(np.isnan(q_matrix), -np.inf, q_matrix)
        peak_t_idx = np.argmax(safe_q, axis=0)
        peak_cms = q_matrix[peak_t_idx, np.arange(len(valid_ids))]
        peak_cms = np.where(np.isneginf(safe_q.max(axis=0)), np.nan, peak_cms).astype("float32")

        out_df = pd.DataFrame(
            {
                "feature_id": valid_ids,
                "Peak_Time": times_all[peak_t_idx],
                "Streamflow_cms": np.round(peak_cms, 3),
                "Streamflow_cfs": np.round(peak_cms * np.float32(35.3147), 2),
                "HUC8": huc8,
                "Source": source_tag,
            }
        ).sort_values("feature_id", ignore_index=True)

        for col in ("HUC8", "Source"):
            out_df[col] = out_df[col].astype("category")

        out_name = f"NWM_Retro_v{nwm_version}_Peak_HUC{huc8}_{start_tag}_{end_tag}.parquet"

    elif layout == "wide":
        # Wide matrix: rows = Valid_Time, columns = string feature_id (instant 1D array lookup per timestep)
        out_df = pd.DataFrame(np.round(q_matrix, 3), columns=[str(fid) for fid in valid_ids])
        out_df.insert(0, "Valid_Time", times_all)
        out_name = f"NWM_Retro_v{nwm_version}_Wide_HUC{huc8}_{start_tag}_{end_tag}.parquet"

    else:
        # Standard 'long' layout matching download_nwm_huc8_forecast.py
        # Ordered by (Valid_Time, feature_id) for fast timestep-by-timestep Zarr inundation slicing
        n_reaches = len(valid_ids)
        flat_cms = np.round(q_matrix.reshape(-1), 3)

        out_df = pd.DataFrame(
            {
                "feature_id": np.tile(valid_ids, n_steps),
                "Valid_Time": np.repeat(times_all.values, n_reaches),
                "Streamflow_cms": flat_cms,
                "Streamflow_cfs": np.round(flat_cms * np.float32(35.3147), 2),
                "HUC8": huc8,
                "Source": source_tag,
            }
        )

        for col in ("HUC8", "Source"):
            out_df[col] = out_df[col].astype("category")

        out_name = f"NWM_Retro_v{nwm_version}_HUC{huc8}_{start_tag}_{end_tag}.parquet"

    out_file = os.path.join(output_dir, out_name)
    out_df.to_parquet(out_file, index=False, compression="zstd")

    print(f"\nExported {len(out_df):,} rows to:\n  {out_file}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Download NWM Retrospective hourly streamflow (v3.0 or v2.1) for a HUC8 to Parquet."
    )
    parser.add_argument("-u", "--huc8", required=True, type=str, help="8-digit HUC code (e.g., 05080002).")
    parser.add_argument(
        "-s",
        "--start",
        required=True,
        type=str,
        help="Start UTC date/datetime, e.g., '2019-05-20' or '2019-05-20T00:00'.",
    )
    parser.add_argument(
        "-e",
        "--end",
        required=True,
        type=str,
        help="End UTC date/datetime, e.g., '2019-05-30' (expands to 23:00) or '2019-05-30T18:00'.",
    )
    parser.add_argument(
        "-o", "--output-dir", required=True, type=str, help="Output directory for the generated Parquet file."
    )

    # Feature ID source options: either local GPKGs (matching forecast script) OR existing Q_thresh Zarr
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
        "--qthresh-zarr",
        default=None,
        type=str,
        help="Optional path to an existing HUC8 Q_thresh inundation Zarr store to pull feature_ids directly.",
    )

    # Archive & formatting options
    parser.add_argument(
        "--version",
        default="3.0",
        choices=["3.0", "2.1"],
        help="NWM Retrospective version (default: 3.0, covers Feb 1979 - Jan 2023).",
    )
    parser.add_argument(
        "--domain",
        default="conus",
        choices=["conus", "alaska", "hawaii", "puertorico"],
        help="NWM domain (default: conus; OCONUS available in v3.0).",
    )
    parser.add_argument("--zarr-url", default=None, type=str, help="Optional custom Zarr URL override.")
    parser.add_argument(
        "--layout",
        default="long",
        choices=["long", "wide"],
        help="'long' (same columns as forecast Parquet) or 'wide' (Valid_Time x feature_id cms matrix).",
    )
    parser.add_argument(
        "--peak-only",
        action="store_true",
        help="Export only the peak discharge (cms/cfs) and Peak_Time per feature_id over the window.",
    )
    parser.add_argument(
        "--wbd-layer", default=None, type=str, help="Optional layer name inside the WBD GeoPackage."
    )
    parser.add_argument(
        "--flows-layer", default=None, type=str, help="Optional layer name inside the NWM flows GeoPackage."
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    download_retrospective_flows(
        huc8=args.huc8,
        start_str=args.start,
        end_str=args.end,
        output_dir=args.output_dir,
        wbd_gpkg=args.wbd_gpkg,
        flows_gpkg=args.flows_gpkg,
        qthresh_zarr=args.qthresh_zarr,
        nwm_version=args.version,
        domain=args.domain,
        zarr_url=args.zarr_url,
        peak_only=args.peak_only,
        layout=args.layout,
        wbd_layer=args.wbd_layer,
        flows_layer=args.flows_layer,
    )
