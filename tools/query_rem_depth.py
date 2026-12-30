#!/usr/bin/env python3
"""
Generate a catchment-exact flood depth GeoTIFF on the fly from a HUC8 REM+SRC
Zarr store (`build_huc_rem_zarr.py`) and a flow file (`feature_id`, `discharge` in cms).
"""

import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import rasterio
import zarr
from rasterio.transform import Affine


MM_TO_M = np.float32(0.001)
M_TO_FT = np.float32(3.2808399)
DEFAULT_NODATA = np.float32(-9999.0)


def _load_flow_table(flow_path: Path) -> Tuple[np.ndarray, np.ndarray]:
    """Load (feature_id, discharge_cms) from either a CSV or Parquet flow file."""
    suffix = flow_path.suffix.lower()
    if suffix in (".parquet", ".pq"):
        df = pd.read_parquet(flow_path)
    else:
        df = pd.read_csv(flow_path, engine="c")

    col_map = {c.strip().lower(): c for c in df.columns}
    fid_col = col_map.get("feature_id") or col_map.get("id")
    q_col = col_map.get("discharge") or col_map.get("discharge_cms") or col_map.get("streamflow_cms")
    if fid_col is None or q_col is None:
        raise KeyError(
            f"Flow file {flow_path} must contain 'feature_id' and 'discharge' columns. "
            f"Found: {list(df.columns)}"
        )

    sub = df[[fid_col, q_col]].dropna().drop_duplicates(subset=[fid_col], keep="last")
    return sub[fid_col].to_numpy(dtype=np.int64), sub[q_col].to_numpy(dtype=np.float32)


def compute_depth_from_rem_zarr(
    zarr_path: Path,
    flow_file_path: Path,
    output_depth_tif: Optional[Path] = None,
    min_depth_m: float = 0.0,
    units: str = "meters",
    nodata_val: float = -9999.0,
    workers: int = 8,
    return_full_array: bool = False,
) -> Tuple[Optional[np.ndarray], dict]:
    t0 = time.perf_counter()
    root = zarr.open_group(str(zarr_path), mode="r")
    attrs = dict(root.attrs)

    height = int(attrs["height"])
    width = int(attrs["width"])
    chunk_size = int(attrs["chunk_size"])
    uniform_stage_grid = bool(attrs.get("uniform_stage_grid", True))
    transform = Affine(*attrs["transform"])
    crs_wkt = attrs["crs_wkt"]
    ndv = np.float32(nodata_val)
    unit_scale = M_TO_FT if units == "feet" else np.float32(1.0)

    # 1. Crosswalk input feature_id discharges -> dense hydroid_idx (1..M)
    lut_fids = root["feature_ids"][:]
    hydroid_to_fidx = root["hydroid_to_feature_idx"][:]
    src_stages = root["src_stages_m"][:]
    src_q = root["src_discharge_cms"][:]

    feature_q_lut = np.full(len(lut_fids), np.nan, dtype=np.float32)
    csv_fids, csv_q = _load_flow_table(flow_file_path)

    pos_q = np.isfinite(csv_q) & (csv_q > 0.0)
    csv_fids = csv_fids[pos_q]
    csv_q = csv_q[pos_q]

    if csv_fids.size > 0 and len(lut_fids) > 1:
        valid_lut = lut_fids[1:]
        idx_pos = np.searchsorted(valid_lut, csv_fids)
        idx_clip = np.clip(idx_pos, 0, len(valid_lut) - 1)
        matched = valid_lut[idx_clip] == csv_fids
        feature_q_lut[idx_clip[matched] + 1] = csv_q[matched]

    # Map feature_id flow -> every catchment hydroid_idx in O(1)
    hydroid_q = feature_q_lut[hydroid_to_fidx]
    hydroid_q[0] = np.nan

    # 2. Interpolate stage (meters) per active catchment using exact NumPy np.interp
    stage_m_lut = np.full(len(hydroid_to_fidx), -9999.0, dtype=np.float32)
    active_hids = np.nonzero(np.isfinite(hydroid_q) & (hydroid_q > 0.0))[0]

    if uniform_stage_grid:
        stages_1d = src_stages.astype(np.float64)
        for h in active_hids:
            stage_m_lut[h] = np.float32(np.interp(float(hydroid_q[h]), src_q[h], stages_1d))
    else:
        for h in active_hids:
            stage_m_lut[h] = np.float32(np.interp(float(hydroid_q[h]), src_q[h], src_stages[h]))

    t_interp = time.perf_counter()

    # 3. Exact CSR Block Pruning in Stage-vs-REM space
    tile_has_data = root["tile_has_data"][:]
    tile_max_slots = root["tile_max_slots"][:]
    csr_offsets = root["tile_hidx_offsets"][:]
    csr_hidx = root["tile_hidx_values"][:]
    csr_min_rem_mm = root["tile_hidx_min_rem_mm"][:]

    n_ty, n_tx = tile_has_data.shape
    wet_tiles: List[Tuple[int, int]] = []
    min_d_f32 = np.float32(min_depth_m)

    if csr_hidx.size > 0 and active_hids.size > 0:
        pair_max_depth_m = stage_m_lut[csr_hidx] - (csr_min_rem_mm.astype(np.float32) * MM_TO_M)
        if min_depth_m > 0.0:
            pair_wet = (pair_max_depth_m >= min_d_f32).astype(np.int32)
        else:
            pair_wet = (pair_max_depth_m > np.float32(0.0)).astype(np.int32)

        csum = np.empty(len(pair_wet) + 1, dtype=np.int32)
        csum[0] = 0
        np.cumsum(pair_wet, out=csum[1:])
        tile_wet_counts = csum[csr_offsets[1:]] - csum[csr_offsets[:-1]]

        wet_flat = np.nonzero(tile_wet_counts > 0)[0]
        wet_tiles = [(int(t // n_tx), int(t % n_tx)) for t in wet_flat]

    t_prune = time.perf_counter()

    # 4. Evaluate max depth across active GMS branch slots ONLY on wet tiles
    rem_arr = root["rem_mm"]
    hidx_arr = root["hydroid_idx"]

    def _eval_depth_tile(coord: Tuple[int, int]) -> Optional[Tuple[int, int, int, int, np.ndarray]]:
        ty, tx = coord
        k_tile = int(tile_max_slots[ty, tx])
        if k_tile == 0:
            return None

        r0, r1 = ty * chunk_size, min((ty + 1) * chunk_size, height)
        c0, c1 = tx * chunk_size, min((tx + 1) * chunk_size, width)

        h_blk = hidx_arr[:k_tile, r0:r1, c0:c1]
        r_blk = rem_arr[:k_tile, r0:r1, c0:c1]

        # h_blk == 0 maps to stage_m_lut[0] == -9999.0 -> negative depth, ignored by max()
        depth_slots_m = stage_m_lut[h_blk] - (r_blk.astype(np.float32) * MM_TO_M)
        max_depth_m = np.max(depth_slots_m, axis=0)

        if min_depth_m > 0.0:
            wet_mask = max_depth_m >= min_d_f32
        else:
            wet_mask = max_depth_m > np.float32(0.0)

        if not np.any(wet_mask):
            return None

        out_blk = np.where(wet_mask, max_depth_m * unit_scale, ndv).astype(np.float32)
        return r0, r1, c0, c1, out_blk

    tile_results = []
    if wet_tiles:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for res in pool.map(_eval_depth_tile, wet_tiles):
                if res is not None:
                    tile_results.append(res)

    t_eval = time.perf_counter()

    profile = {
        "driver": "GTiff",
        "height": height,
        "width": width,
        "count": 1,
        "dtype": "float32",
        "crs": crs_wkt,
        "transform": transform,
        "nodata": float(ndv),
        "tiled": True,
        "blockxsize": chunk_size,
        "blockysize": chunk_size,
        "compress": "zstd",
        "predictor": 3,
        "SPARSE_OK": "TRUE",
    }

    if output_depth_tif is not None:
        output_depth_tif = Path(output_depth_tif)
        output_depth_tif.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(output_depth_tif, "w", **profile) as dst:
            dst.set_band_description(1, f"flood_depth_{units}")
            for r0, r1, c0, c1, out_blk in tile_results:
                win = rasterio.windows.Window(c0, r0, c1 - c0, r1 - r0)
                dst.write(out_blk, 1, window=win)

    full_depth = None
    if return_full_array:
        full_depth = np.full((height, width), ndv, dtype=np.float32)
        for r0, r1, c0, c1, out_blk in tile_results:
            full_depth[r0:r1, c0:c1] = out_blk

    t_end = time.perf_counter()
    print(
        f"Active catchments: {len(active_hids):,}/{len(hydroid_to_fidx) - 1:,} | "
        f"Wet tiles written: {len(tile_results)}/{tile_has_data.size} "
        f"(SRC interp: {(t_interp - t0) * 1000:.1f} ms | "
        f"CSR prune: {(t_prune - t_interp) * 1000:.1f} ms | "
        f"tile depth: {(t_eval - t_prune) * 1000:.1f} ms | "
        f"total w/ IO: {(t_end - t0) * 1000:.1f} ms)"
    )
    return full_depth, profile


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Fast catchment-exact flood depth query from a HUC8 REM+SRC Zarr store."
    )
    parser.add_argument("-z", "--zarr", required=True, type=Path, help="Path to HUC8 REM .zarr store")
    parser.add_argument(
        "-f",
        "--flow-file",
        required=True,
        type=Path,
        help="CSV or Parquet file containing 'feature_id' and 'discharge' (cms)",
    )
    parser.add_argument(
        "-o", "--output-tif", required=True, type=Path, help="Output float32 depth GeoTIFF path"
    )
    parser.add_argument(
        "--min-depth-m",
        type=float,
        default=0.0,
        help="Minimum depth floor in meters (use 0.030 to match inundation.py min_value=30mm floor; default: 0.0)",
    )
    parser.add_argument(
        "--units",
        choices=["meters", "feet"],
        default="meters",
        help="Output flood depth units (default: meters)",
    )
    parser.add_argument(
        "--nodata",
        type=float,
        default=-9999.0,
        help="NoData value for dry pixels (default: -9999.0 to match NOAA FIM elev_raster_ndv)",
    )
    parser.add_argument(
        "-w", "--workers", type=int, default=8, help="Worker threads for chunk reads (default: 8)"
    )
    args = parser.parse_args()

    compute_depth_from_rem_zarr(
        zarr_path=args.zarr,
        flow_file_path=args.flow_file,
        output_depth_tif=args.output_tif,
        min_depth_m=args.min_depth_m,
        units=args.units,
        nodata_val=args.nodata,
        workers=args.workers,
    )
