#!/usr/bin/env python3
"""
Fast on-the-fly binary inundation query from a HUC8 Q_thresh Zarr store
and a flow CSV (`feature_id`, `discharge` in cms).
"""

import argparse
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Optional, Tuple

import numpy as np
import pandas as pd
import rasterio
import zarr
from rasterio.transform import Affine


def compute_inundation_from_zarr(
    zarr_path: Path,
    flow_csv_path: Path,
    output_tif_path: Optional[Path] = None,
    workers: int = 8,
    min_positive_flow_cms: float = 1e-4,
) -> Tuple[np.ndarray, dict]:
    t0 = time.perf_counter()
    root = zarr.open_group(str(zarr_path), mode="r")
    attrs = dict(root.attrs)

    height = int(attrs["height"])
    width = int(attrs["width"])
    chunk_size = int(attrs["chunk_size"])
    transform = Affine(*attrs["transform"])
    crs_wkt = attrs["crs_wkt"]

    # 1. Build 1D forecast lookup table indexed by local uint16 feature_idx
    lut_fids = root["feature_ids"][:]
    forecast_lut = np.full(len(lut_fids), -1.0, dtype=np.float32)

    flow_df = pd.read_csv(flow_csv_path, usecols=["feature_id", "discharge"], engine="c")
    csv_fids = flow_df["feature_id"].to_numpy(dtype=np.int64)
    csv_q = flow_df["discharge"].to_numpy(dtype=np.float32)

    pos_mask = np.isfinite(csv_q) & (csv_q >= min_positive_flow_cms)
    csv_fids = csv_fids[pos_mask]
    csv_q = csv_q[pos_mask]

    if csv_fids.size > 0 and len(lut_fids) > 1:
        valid_lut = lut_fids[1:]
        idx_pos = np.searchsorted(valid_lut, csv_fids)
        idx_clip = np.clip(idx_pos, 0, len(valid_lut) - 1)
        matched = valid_lut[idx_clip] == csv_fids
        forecast_lut[idx_clip[matched] + 1] = csv_q[matched]

    # 2. Exact CSR Block-Index Pruning
    tile_has_data = root["tile_has_data"][:]
    tile_max_slots = root["tile_max_slots"][:] if "tile_max_slots" in root else None
    csr_offsets = root["tile_fidx_offsets"][:]
    csr_fidx = root["tile_fidx_values"][:]
    csr_min_q = root["tile_fidx_min_q"][:]

    n_ty, n_tx = tile_has_data.shape
    wet_tiles: list[Tuple[int, int]] = []

    if csr_fidx.size > 0:
        pair_is_wet = (forecast_lut[csr_fidx] >= csr_min_q).astype(np.int32)
        csum = np.empty(len(pair_is_wet) + 1, dtype=np.int32)
        csum[0] = 0
        np.cumsum(pair_is_wet, out=csum[1:])
        tile_wet_pair_counts = csum[csr_offsets[1:]] - csum[csr_offsets[:-1]]

        wet_flat = np.nonzero(tile_wet_pair_counts > 0)[0]
        wet_tiles = [(int(t // n_tx), int(t % n_tx)) for t in wet_flat]

    t_prune = time.perf_counter()

    # 3. Evaluate only active slots in wet-candidate chunks
    inundated = np.zeros((height, width), dtype=np.uint8)
    q_arr = root["q_thresh"]
    idx_arr = root["feature_idx"]
    default_slots = idx_arr.shape[0]

    def _eval_tile(coord: Tuple[int, int]) -> None:
        ty, tx = coord
        k_tile = int(tile_max_slots[ty, tx]) if tile_max_slots is not None else default_slots
        if k_tile == 0:
            return
        r0, r1 = ty * chunk_size, min((ty + 1) * chunk_size, height)
        c0, c1 = tx * chunk_size, min((tx + 1) * chunk_size, width)

        idx_blk = idx_arr[:k_tile, r0:r1, c0:c1]
        q_blk = q_arr[:k_tile, r0:r1, c0:c1]
        inundated[r0:r1, c0:c1] = np.any(forecast_lut[idx_blk] >= q_blk, axis=0).astype(np.uint8)

    if wet_tiles:
        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(_eval_tile, wet_tiles))

    t_eval = time.perf_counter()

    profile = {
        "driver": "GTiff",
        "height": height,
        "width": width,
        "count": 1,
        "dtype": "uint8",
        "crs": crs_wkt,
        "transform": transform,
        "nodata": 0,
        "tiled": True,
        "blockxsize": chunk_size,
        "blockysize": chunk_size,
        "compress": "zstd",
        "SPARSE_OK": "TRUE",
    }

    if output_tif_path is not None:
        output_tif_path = Path(output_tif_path)
        output_tif_path.parent.mkdir(parents=True, exist_ok=True)
        with rasterio.open(output_tif_path, "w", **profile) as dst:
            for ty, tx in wet_tiles:
                r0, r1 = ty * chunk_size, min((ty + 1) * chunk_size, height)
                c0, c1 = tx * chunk_size, min((tx + 1) * chunk_size, width)
                blk = inundated[r0:r1, c0:c1]
                if np.any(blk):
                    win = rasterio.windows.Window(c0, r0, c1 - c0, r1 - r0)
                    dst.write(blk, 1, window=win)

    t_end = time.perf_counter()
    print(
        f"Evaluated {len(wet_tiles)}/{tile_has_data.size} tiles "
        f"(prune: {(t_prune - t0) * 1000:.1f} ms | compute: {(t_eval - t_prune) * 1000:.1f} ms | "
        f"total w/ IO: {(t_end - t0) * 1000:.1f} ms)"
    )
    return inundated, profile


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Fast inundation query against a HUC8 Q_thresh Zarr store.")
    parser.add_argument("-z", "--zarr", required=True, type=Path, help="Path to HUC8 .zarr store")
    parser.add_argument(
        "-f", "--flow-csv", required=True, type=Path, help="CSV with 'feature_id' and 'discharge' columns"
    )
    parser.add_argument("-o", "--output-tif", required=True, type=Path, help="Output uint8 GeoTIFF path")
    parser.add_argument("-w", "--workers", type=int, default=8, help="Worker threads for chunk reads")
    args = parser.parse_args()

    compute_inundation_from_zarr(
        zarr_path=args.zarr,
        flow_csv_path=args.flow_csv,
        output_tif_path=args.output_tif,
        workers=args.workers,
    )
