#!/usr/bin/env python3
"""
High-performance pre-compute script to build a HUC8 Threshold-Discharge (Q_thresh)
Zarr store from NOAA HAND outputs.

Collapses Branch 0 + all GMS levelpath branches into a K-slot driver stack ranked by
HAND elevation (rem_mm), with (1, chunk_size, chunk_size) sparse slot chunking and
an exact CSR block-index for sub-second inundation queries.
"""

import argparse
import math
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import rasterio
import zarr


ZARR_MAJOR = int(zarr.__version__.split(".")[0])
if ZARR_MAJOR >= 3:
    from zarr.codecs import ZstdCodec
else:
    from numcodecs import Blosc

MAX_HAND_M = 25.0
MM_SCALE = np.float32(0.001)
INT16_NODATA = 32767
Q_FILL = np.float32(np.inf)
REM_FILL_MM = np.uint16(65535)
HTABLE_COLS = {"HydroID", "feature_id", "stage", "discharge_cms", "LakeID"}


def _init_zarr_array(
    group: zarr.Group,
    name: str,
    shape: Tuple[int, ...],
    chunks: Tuple[int, ...],
    dtype: np.dtype,
    fill_value,
    clevel: int = 3,
):
    """Initialize an empty Zarr v2 or v3 array without single-threaded full-array scanning."""
    if ZARR_MAJOR >= 3:
        return group.create_array(
            name=name,
            shape=shape,
            chunks=chunks,
            dtype=dtype,
            fill_value=fill_value,
            compressors=ZstdCodec(level=clevel),
            config={"write_empty_chunks": False},
            overwrite=True,
        )
    compressor = Blosc(cname="zstd", clevel=clevel, shuffle=Blosc.BITSHUFFLE)
    return group.create_dataset(
        name=name,
        shape=shape,
        chunks=chunks,
        dtype=dtype,
        fill_value=fill_value,
        compressor=compressor,
        write_empty_chunks=False,
        overwrite=True,
    )


def _write_small_zarr_array(
    group: zarr.Group, name: str, data: np.ndarray, fill_value, clevel: int = 3
) -> None:
    """Create and write a compact 1D/2D metadata array in a single chunk."""
    chunks = tuple(max(1, s) for s in data.shape)
    arr = _init_zarr_array(group, name, data.shape, chunks, data.dtype, fill_value, clevel)
    if data.size > 0:
        arr[:] = data


def _read_single_branch_csv(args: Tuple[str, Path]) -> Tuple[str, Optional[pd.DataFrame]]:
    bid, csv_path = args
    if not csv_path.exists():
        return bid, None
    df = pd.read_csv(
        csv_path,
        usecols=lambda c: c.strip() in HTABLE_COLS,
        dtype={"HydroID": "int64", "feature_id": "int64", "stage": "float32", "discharge_cms": "float32"},
        engine="c",
    )
    return bid, df


def load_huc_hydrotables(huc_dir: Path, branch_ids: List[str], workers: int = 8) -> Dict[str, pd.DataFrame]:
    """
    Load branch hydroTables in parallel. Prefers branch-level `hydroTable_{bid}.csv`,
    falling back to HUC-level `hydrotable.feather`, `hydrotable.parquet`, or `hydrotable.csv`.
    """
    branch_tables: Dict[str, pd.DataFrame] = {}
    missing_branches: List[str] = []

    tasks = [(bid, huc_dir / "branches" / bid / f"hydroTable_{bid}.csv") for bid in branch_ids]
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for bid, df in pool.map(_read_single_branch_csv, tasks):
            if df is not None:
                branch_tables[bid] = df
            else:
                missing_branches.append(bid)

    if missing_branches:
        root_df = None
        for fname, reader in (
            ("hydrotable.feather", pd.read_feather),
            ("hydrotable.parquet", pd.read_parquet),
            ("hydrotable.csv", lambda p: pd.read_csv(p, low_memory=False)),
        ):
            fpath = huc_dir / fname
            if fpath.exists():
                root_df = reader(fpath)
                break

        if root_df is not None:
            b_col = "branch_id" if "branch_id" in root_df.columns else "BranchID"
            root_df[b_col] = root_df[b_col].astype(str)
            keep_cols = [c for c in root_df.columns if c in HTABLE_COLS or c == b_col]
            root_df = root_df[keep_cols]
            for bid, grp in root_df.groupby(b_col, sort=False):
                if bid in missing_branches and not grp.empty:
                    branch_tables[bid] = grp.copy()

    cleaned: Dict[str, pd.DataFrame] = {}
    for bid, df in branch_tables.items():
        if "LakeID" in df.columns:
            df = df[df["LakeID"] == -999]
        df = df.dropna(subset=["HydroID", "feature_id", "stage", "discharge_cms"])
        if df.empty:
            continue
        cleaned[bid] = df

    return cleaned


def build_branch_src_matrix(
    df: pd.DataFrame, is_int16_catchments: bool, lut_feature_ids: np.ndarray, stage_grid: np.ndarray
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """
    Pack a branch's HydroTables into a dense 2D matrix `q_matrix[local_hid, stage_idx]`
    with enforced monotonicity (`np.maximum.accumulate`).
    Returns `(sorted_uniq_hid_keys, q_matrix, hid_to_feat_idx)`.
    """
    valid_lut = lut_feature_ids[1:]  # sorted int64 array for local indices 1..N
    if valid_lut.size == 0:
        return (
            np.empty(0, dtype=np.int64),
            np.empty((1, len(stage_grid)), dtype=np.float32),
            np.zeros(1, dtype=np.uint16),
        )

    fids = df["feature_id"].to_numpy(dtype=np.int64)
    pos = np.searchsorted(valid_lut, fids)
    pos_clip = np.clip(pos, 0, len(valid_lut) - 1)
    f_idxs = np.where(valid_lut[pos_clip] == fids, pos_clip + 1, 0).astype(np.uint16)

    keep = f_idxs > 0
    if not np.any(keep):
        return (
            np.empty(0, dtype=np.int64),
            np.empty((1, len(stage_grid)), dtype=np.float32),
            np.zeros(1, dtype=np.uint16),
        )

    raw_hids = df["HydroID"].to_numpy(dtype=np.int64)[keep]
    if is_int16_catchments:
        hid_keys = (np.abs(raw_hids) % 10000).astype(np.int64)
    else:
        hid_keys = raw_hids

    stages = df["stage"].to_numpy(dtype=np.float32)[keep]
    flows = df["discharge_cms"].to_numpy(dtype=np.float32)[keep]
    f_idxs = f_idxs[keep]

    # Pure NumPy lexsort by (hid_key, stage)
    order = np.lexsort((stages, hid_keys))
    hid_keys = hid_keys[order]
    stages = stages[order]
    flows = flows[order]
    f_idxs = f_idxs[order]

    uniq_hids, first_idx, counts = np.unique(hid_keys, return_index=True, return_counts=True)
    n_hids = len(uniq_hids)
    n_steps = len(stage_grid)

    q_matrix = np.full((n_hids + 1, n_steps), np.inf, dtype=np.float32)
    hid_to_feat_idx = np.zeros(n_hids + 1, dtype=np.uint16)

    # Fast vectorized path when all catchments use the standard 84-step stage array
    if n_hids > 0 and np.all(counts == n_steps):
        stages_2d = stages.reshape(n_hids, n_steps)
        if (
            np.allclose(stages_2d[0], stage_grid, atol=1e-3)
            and np.allclose(stages_2d[:, 0], stage_grid[0], atol=1e-3)
            and np.allclose(stages_2d[:, -1], stage_grid[-1], atol=1e-3)
        ):
            flows_2d = flows.reshape(n_hids, n_steps)
            q_matrix[1:, :] = np.maximum.accumulate(flows_2d, axis=1)
            hid_to_feat_idx[1:] = f_idxs[first_idx]
            return uniq_hids, q_matrix, hid_to_feat_idx

    # Fallback path for variable-count or non-standard stage steps
    for row_idx, (start, cnt) in enumerate(zip(first_idx, counts), start=1):
        if cnt < 2:
            continue
        s_sub = stages[start : start + cnt]
        q_sub = np.maximum.accumulate(flows[start : start + cnt])
        if cnt == n_steps and np.allclose(s_sub, stage_grid, atol=1e-3):
            q_matrix[row_idx, :] = q_sub
        else:
            q_matrix[row_idx, :] = np.interp(stage_grid, s_sub, q_sub).astype(np.float32)
        hid_to_feat_idx[row_idx] = f_idxs[start]

    return uniq_hids, q_matrix, hid_to_feat_idx


def interpolate_single_branch(
    bid: str,
    rem_p: Path,
    cat_p: Path,
    htable_df: pd.DataFrame,
    lut_feature_ids: np.ndarray,
    stage_grid: np.ndarray,
    d_stage: np.float32,
    min_left: float,
    max_top: float,
    res_x: float,
    res_y: float,
    master_width: int,
    min_rem_m: float,
) -> Optional[Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]]:
    """
    Read and interpolate one branch's active pixels into compact 1D sparse arrays:
    `(global_flat_idx, q_interp, feat_idx, rem_mm)`.
    """
    with rasterio.open(rem_p) as rem_src, rasterio.open(cat_p) as cat_src:
        rem_raw = rem_src.read(1)
        cat_raw = cat_src.read(1)
        rem_ndv = rem_src.nodata
        b = rem_src.bounds

    if rem_raw.shape != cat_raw.shape:
        raise ValueError(f"Branch {bid} shape mismatch: REM {rem_raw.shape} vs Catchments {cat_raw.shape}")

    r0 = int(round((max_top - b.top) / res_y))
    c0 = int(round((b.left - min_left) / res_x))
    is_int16_cat = np.issubdtype(cat_raw.dtype, np.int16)

    uniq_hids, q_matrix, hid_to_fidx = build_branch_src_matrix(
        htable_df, is_int16_cat, lut_feature_ids, stage_grid
    )
    if uniq_hids.size == 0:
        return None

    # Mask directly on native raster dtypes before converting active pixels to float32
    is_float_rem = np.issubdtype(rem_raw.dtype, np.floating)
    if is_float_rem:
        valid_mask = np.isfinite(rem_raw) & (rem_raw >= min_rem_m) & (rem_raw <= MAX_HAND_M)
        if rem_ndv is not None and not np.isnan(rem_ndv):
            valid_mask &= rem_raw != rem_ndv
    else:
        max_mm = int(round(MAX_HAND_M * 1000.0))
        min_mm = int(round(min_rem_m * 1000.0))
        valid_mask = (rem_raw >= min_mm) & (rem_raw <= max_mm) & (rem_raw != INT16_NODATA)
        if rem_ndv is not None:
            valid_mask &= rem_raw != rem_ndv

    valid_mask &= cat_raw > 0
    if is_int16_cat:
        valid_mask &= cat_raw != INT16_NODATA

    vy, vx = np.nonzero(valid_mask)
    if vy.size == 0:
        return None

    cat_vals = cat_raw[vy, vx]

    # Map catchment HydroIDs to compact branch row index 1..M
    if is_int16_cat:
        cat_lut = np.zeros(32768, dtype=np.int32)
        valid_k = (uniq_hids > 0) & (uniq_hids < 32768)
        row_ids = np.arange(1, len(uniq_hids) + 1, dtype=np.int32)
        cat_lut[uniq_hids[valid_k]] = row_ids[valid_k]
        local_hid = cat_lut[cat_vals]
    else:
        pos_idx = np.searchsorted(uniq_hids, cat_vals)
        pos_clip = np.clip(pos_idx, 0, len(uniq_hids) - 1)
        local_hid = np.where(uniq_hids[pos_clip] == cat_vals, pos_clip + 1, 0).astype(np.int32)

    fidx_valid = hid_to_fidx[local_hid]
    rated = fidx_valid > 0
    if not np.any(rated):
        return None

    if not np.all(rated):
        vy = vy[rated]
        vx = vx[rated]
        local_hid = local_hid[rated]
        fidx_valid = fidx_valid[rated]

    rem_vals = rem_raw[vy, vx]
    if is_float_rem:
        rem_m = rem_vals.astype(np.float32, copy=False)
        rem_mm = np.clip(np.round(rem_m * np.float32(1000.0)), 0, 60000).astype(np.uint16)
    else:
        rem_mm = np.clip(rem_vals, 0, 60000).astype(np.uint16)
        rem_m = rem_vals.astype(np.float32) * MM_SCALE

    # Vectorized linear interpolation across all rated pixels
    pos = rem_m / d_stage
    s0 = np.clip(pos.astype(np.int32), 0, len(stage_grid) - 2)
    frac = np.clip(pos - s0, np.float32(0.0), np.float32(1.0))

    q0 = q_matrix[local_hid, s0]
    q1 = q_matrix[local_hid, s0 + 1]
    q_interp = q0 + frac * (q1 - q0)

    # Convert (vy, vx) directly to 1D master-grid flat index
    g_flat = (vy.astype(np.int64) + r0) * master_width + (vx.astype(np.int64) + c0)
    return g_flat, q_interp, fidx_valid, rem_mm


def merge_branch_into_slots_flat(
    q_flat: np.ndarray,
    idx_flat: np.ndarray,
    rem_flat: np.ndarray,
    overflow_flat: np.ndarray,
    g_flat: np.ndarray,
    b_q: np.ndarray,
    b_idx: np.ndarray,
    b_rem: np.ndarray,
) -> None:
    """
    O(K) zero-argsort in-place slot reducer on flattened (K, H*W) master views:
      - Matching feature_id: collapse to min(Q_thresh) and min(REM)
      - Distinct feature_ids: keep top-K lowest HAND (rem_mm) drivers, breaking
        exact millimeter ties by lower Q_thresh.
    """
    k_slots = q_flat.shape[0]
    cur_idx = idx_flat[:, g_flat]  # (K, N)

    same_mask = cur_idx == b_idx[np.newaxis, :]
    has_dup = np.any(same_mask, axis=0)

    # 1. Deduplicate pixels where incoming feature_id already occupies a slot
    if np.any(has_dup):
        dup_pos = np.nonzero(has_dup)[0]
        g_dup = g_flat[dup_pos]
        same_dup = same_mask[:, dup_pos]

        dq = np.where(same_dup, np.minimum(q_flat[:, g_dup], b_q[dup_pos][np.newaxis, :]), q_flat[:, g_dup])
        dr = np.where(
            same_dup, np.minimum(rem_flat[:, g_dup], b_rem[dup_pos][np.newaxis, :]), rem_flat[:, g_dup]
        )
        di = cur_idx[:, dup_pos].copy()

        for s in range(k_slots - 1, 0, -1):
            swap = (dr[s] < dr[s - 1]) | ((dr[s] == dr[s - 1]) & (dq[s] < dq[s - 1]))
            if np.any(swap):
                tmp_r = dr[s - 1, swap]
                dr[s - 1, swap] = dr[s, swap]
                dr[s, swap] = tmp_r

                tmp_q = dq[s - 1, swap]
                dq[s - 1, swap] = dq[s, swap]
                dq[s, swap] = tmp_q

                tmp_i = di[s - 1, swap]
                di[s - 1, swap] = di[s, swap]
                di[s, swap] = tmp_i

        q_flat[:, g_dup] = dq
        idx_flat[:, g_dup] = di
        rem_flat[:, g_dup] = dr

    # 2. Insert genuinely new feature_ids into top-K lowest-REM slots
    new_pos = np.nonzero(~has_dup)[0]
    if new_pos.size > 0:
        g_new = g_flat[new_pos]
        last_idx = cur_idx[-1, new_pos]
        if np.any(last_idx > 0):
            overflow_flat[g_new[last_idx > 0]] = True

        last_rem = rem_flat[-1, g_new]
        b_rem_new = b_rem[new_pos]
        b_q_new = b_q[new_pos]

        enter = (b_rem_new < last_rem) | ((b_rem_new == last_rem) & (b_q_new < q_flat[-1, g_new]))
        if np.any(enter):
            epos = new_pos[enter]
            g_ent = g_new[enter]

            nq = q_flat[:, g_ent]
            ni = cur_idx[:, epos].copy()
            nr = rem_flat[:, g_ent]

            nq[-1, :] = b_q[epos]
            ni[-1, :] = b_idx[epos]
            nr[-1, :] = b_rem[epos]

            for s in range(k_slots - 1, 0, -1):
                swap = (nr[s] < nr[s - 1]) | ((nr[s] == nr[s - 1]) & (nq[s] < nq[s - 1]))
                if np.any(swap):
                    tmp_r = nr[s - 1, swap]
                    nr[s - 1, swap] = nr[s, swap]
                    nr[s, swap] = tmp_r

                    tmp_q = nq[s - 1, swap]
                    nq[s - 1, swap] = nq[s, swap]
                    nq[s, swap] = tmp_q

                    tmp_i = ni[s - 1, swap]
                    ni[s - 1, swap] = ni[s, swap]
                    ni[s, swap] = tmp_i

            q_flat[:, g_ent] = nq
            idx_flat[:, g_ent] = ni
            rem_flat[:, g_ent] = nr


def build_csr_tile_index(
    q_slots: np.ndarray, idx_slots: np.ndarray, chunk_size: int, num_features: int
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """
    Single-pass 512x512 block indexer using L1-resident `np.minimum.at` (no per-tile argsort).
    Computes `tile_has_data`, `tile_max_slots`, `tile_min_q`, and CSR `(feature_idx, min_q)`.
    """
    k_slots, height, width = q_slots.shape
    n_ty = math.ceil(height / chunk_size)
    n_tx = math.ceil(width / chunk_size)
    n_tiles = n_ty * n_tx

    tile_has_data = np.zeros((n_ty, n_tx), dtype=bool)
    tile_max_slots = np.zeros((n_ty, n_tx), dtype=np.uint8)
    tile_min_q = np.full((n_ty, n_tx), np.inf, dtype=np.float32)

    offsets = np.zeros(n_tiles + 1, dtype=np.int32)
    fidx_list: List[np.ndarray] = []
    fminq_list: List[np.ndarray] = []
    tile_buf = np.full(num_features + 1, np.inf, dtype=np.float32)
    running = 0

    for ty in range(n_ty):
        r0 = ty * chunk_size
        r1 = min(r0 + chunk_size, height)
        for tx in range(n_tx):
            c0 = tx * chunk_size
            c1 = min(c0 + chunk_size, width)
            flat_t = ty * n_tx + tx

            # Occupied slots form a contiguous prefix 0 .. k_tile - 1
            k_tile = 0
            for s in range(k_slots):
                if np.any(idx_slots[s, r0:r1, c0:c1] > 0):
                    k_tile = s + 1
                else:
                    break

            if k_tile == 0:
                offsets[flat_t + 1] = running
                continue

            tile_has_data[ty, tx] = True
            tile_max_slots[ty, tx] = k_tile

            sub_idx = idx_slots[:k_tile, r0:r1, c0:c1]
            sub_q = q_slots[:k_tile, r0:r1, c0:c1]
            active = sub_idx > 0

            valid_f = sub_idx[active]
            valid_q = sub_q[active]

            tile_buf.fill(np.inf)
            np.minimum.at(tile_buf, valid_f, valid_q)

            uniq_f = np.nonzero(np.isfinite(tile_buf))[0].astype(np.uint16)
            min_q_per_f = tile_buf[uniq_f]

            tile_min_q[ty, tx] = float(np.min(min_q_per_f))
            fidx_list.append(uniq_f)
            fminq_list.append(min_q_per_f)
            running += len(uniq_f)
            offsets[flat_t + 1] = running

    if fidx_list:
        csr_fidx = np.concatenate(fidx_list)
        csr_min_q = np.concatenate(fminq_list)
    else:
        csr_fidx = np.empty(0, dtype=np.uint16)
        csr_min_q = np.empty(0, dtype=np.float32)

    return tile_has_data, tile_max_slots, tile_min_q, offsets, csr_fidx, csr_min_q


def build_huc8_zarr(
    fim_huc_dir: Path,
    output_zarr_path: Path,
    n_slots: int = 4,
    chunk_size: int = 512,
    min_rem_m: float = 0.0,
    workers: int = 6,
    clevel: int = 3,
) -> None:
    t_start = time.perf_counter()
    branches_dir = fim_huc_dir / "branches"
    if not branches_dir.is_dir():
        raise FileNotFoundError(f"Branches directory not found: {branches_dir}")

    branch_ids = sorted(
        [d.name for d in branches_dir.iterdir() if d.is_dir()], key=lambda x: (0 if x == "0" else 1, x)
    )

    # 1. Establish master HUC8 pixel grid from branch raster headers
    valid_branches: List[Tuple[str, Path, Path]] = []
    bounds_list: List[rasterio.coords.BoundingBox] = []
    res_x, res_y, master_crs_wkt = None, None, ""

    for bid in branch_ids:
        b_dir = branches_dir / bid
        rem_p = b_dir / f"rem_zeroed_masked_{bid}.tif"
        cat_p = b_dir / f"gw_catchments_reaches_filtered_addedAttributes_{bid}.tif"
        if not (rem_p.exists() and cat_p.exists()):
            continue
        with rasterio.open(rem_p) as src:
            bounds_list.append(src.bounds)
            if res_x is None:
                res_x, res_y = src.res
                master_crs_wkt = src.crs.to_wkt() if src.crs else ""
        valid_branches.append((bid, rem_p, cat_p))

    if not valid_branches:
        raise RuntimeError(f"No valid REM + catchment raster pairs found in {branches_dir}")

    min_left = min(b.left for b in bounds_list)
    max_top = max(b.top for b in bounds_list)
    master_width = max(int(round((b.right - min_left) / res_x)) for b in bounds_list)
    master_height = max(int(round((max_top - b.bottom) / res_y)) for b in bounds_list)
    master_transform = rasterio.transform.from_origin(min_left, max_top, res_x, res_y)

    print(
        f"HUC {fim_huc_dir.name}: {len(valid_branches)} branches | "
        f"Grid: {master_height} x {master_width} ({res_x}m) | Slots: {n_slots} | Workers: {workers}"
    )

    # 2. Load HydroTables & build HUC-wide dense uint16 feature_id index (1..N, 0=NoData)
    t_ht0 = time.perf_counter()
    htables = load_huc_hydrotables(fim_huc_dir, [b[0] for b in valid_branches], workers=workers)
    all_fids = sorted({int(fid) for df in htables.values() for fid in df["feature_id"].unique() if fid > 0})
    if len(all_fids) >= 65535:
        raise ValueError(f"HUC contains {len(all_fids)} unique feature_ids (exceeds uint16 limit).")

    lut_feature_ids = np.array([0] + all_fids, dtype=np.int64)
    d_stage = np.float32(0.3048)
    stage_grid = np.arange(84, dtype=np.float32) * d_stage
    t_ht1 = time.perf_counter()

    # 3. Allocate HUC-level K-slot buffers (plus temporary REM buffer for physical slot ranking)
    total_px = master_height * master_width
    q_slots = np.full((n_slots, master_height, master_width), Q_FILL, dtype=np.float32)
    idx_slots = np.zeros((n_slots, master_height, master_width), dtype=np.uint16)
    rem_slots = np.full((n_slots, master_height, master_width), REM_FILL_MM, dtype=np.uint16)
    overflow_mask = np.zeros(total_px, dtype=bool)

    q_flat = q_slots.reshape(n_slots, total_px)
    idx_flat = idx_slots.reshape(n_slots, total_px)
    rem_flat = rem_slots.reshape(n_slots, total_px)

    # 4. Interpolate & merge branches (Branch 0 directly, then bounded thread pool for GMS branches)
    rated_branches = [(bid, rp, cp) for bid, rp, cp in valid_branches if bid in htables]

    def _run_branch(item: Tuple[str, Path, Path]):
        bid, rp, cp = item
        return interpolate_single_branch(
            bid=bid,
            rem_p=rp,
            cat_p=cp,
            htable_df=htables[bid],
            lut_feature_ids=lut_feature_ids,
            stage_grid=stage_grid,
            d_stage=d_stage,
            min_left=min_left,
            max_top=max_top,
            res_x=res_x,
            res_y=res_y,
            master_width=master_width,
            min_rem_m=min_rem_m,
        )

    if rated_branches:
        # Process first branch (typically HUC-wide branch '0') directly to keep peak RAM low
        first_res = _run_branch(rated_branches[0])
        if first_res is not None:
            merge_branch_into_slots_flat(q_flat, idx_flat, rem_flat, overflow_mask, *first_res)
            del first_res

        # Stream remaining GMS branches through a bounded sliding window of worker threads
        rem_branches = rated_branches[1:]
        if rem_branches:
            max_inflight = max(1, workers)
            with ThreadPoolExecutor(max_workers=max_inflight) as pool:
                it = iter(rem_branches)
                inflight = deque()
                for _ in range(min(max_inflight, len(rem_branches))):
                    inflight.append(pool.submit(_run_branch, next(it)))

                while inflight:
                    res = inflight.popleft().result()
                    try:
                        nxt = next(it)
                        inflight.append(pool.submit(_run_branch, nxt))
                    except StopIteration:
                        pass

                    if res is not None:
                        merge_branch_into_slots_flat(q_flat, idx_flat, rem_flat, overflow_mask, *res)
                        del res

    # Free temporary millimeter-REM buffer immediately after branch merging
    del rem_flat, rem_slots
    t_merge = time.perf_counter()

    # 5. Log per-slot occupancy & truncation diagnostics
    slot_counts = [int(np.count_nonzero(idx_slots[s] > 0)) for s in range(n_slots)]
    over_px = int(np.count_nonzero(overflow_mask))
    del overflow_mask

    active_px = slot_counts[0]
    slot_summary = " | ".join(f"Slot {s}: {cnt:,}" for s, cnt in enumerate(slot_counts))
    print(
        f"Active pixels: {active_px:,} / {total_px:,} ({100.0 * active_px / total_px:.1f}%) | "
        f"{slot_summary} | >{n_slots} truncated: {over_px:,}"
    )

    # 6. Build CSR block-index & tile_max_slots
    tile_has_data, tile_max_slots, tile_min_q, csr_offsets, csr_fidx, csr_min_q = build_csr_tile_index(
        q_slots, idx_slots, chunk_size, len(all_fids)
    )
    t_idx = time.perf_counter()

    # 7. Write Zarr store using (1, chunk_size, chunk_size) chunks & parallel active-chunk I/O
    output_zarr_path = Path(output_zarr_path)
    root = zarr.open_group(str(output_zarr_path), mode="w")

    q_zarr = _init_zarr_array(
        root,
        "q_thresh",
        shape=q_slots.shape,
        chunks=(1, chunk_size, chunk_size),
        dtype=q_slots.dtype,
        fill_value=float("inf"),
        clevel=clevel,
    )
    idx_zarr = _init_zarr_array(
        root,
        "feature_idx",
        shape=idx_slots.shape,
        chunks=(1, chunk_size, chunk_size),
        dtype=idx_slots.dtype,
        fill_value=0,
        clevel=clevel,
    )

    n_ty, n_tx = tile_max_slots.shape
    write_tasks = [
        (s, ty, tx) for ty in range(n_ty) for tx in range(n_tx) for s in range(int(tile_max_slots[ty, tx]))
    ]

    def _write_slot_chunk(task: Tuple[int, int, int]) -> None:
        s, ty, tx = task
        r0, r1 = ty * chunk_size, min((ty + 1) * chunk_size, master_height)
        c0, c1 = tx * chunk_size, min((tx + 1) * chunk_size, master_width)
        q_zarr[s : s + 1, r0:r1, c0:c1] = q_slots[s : s + 1, r0:r1, c0:c1]
        idx_zarr[s : s + 1, r0:r1, c0:c1] = idx_slots[s : s + 1, r0:r1, c0:c1]

    if write_tasks:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            list(pool.map(_write_slot_chunk, write_tasks))

    _write_small_zarr_array(root, "feature_ids", lut_feature_ids, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_has_data", tile_has_data, fill_value=False, clevel=clevel)
    _write_small_zarr_array(root, "tile_max_slots", tile_max_slots, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_min_q", tile_min_q, fill_value=float("inf"), clevel=clevel)
    _write_small_zarr_array(root, "tile_fidx_offsets", csr_offsets, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_fidx_values", csr_fidx, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_fidx_min_q", csr_min_q, fill_value=float("inf"), clevel=clevel)

    root.attrs.update(
        {
            "huc8": fim_huc_dir.name,
            "crs_wkt": master_crs_wkt,
            "transform": list(master_transform)[:6],
            "height": master_height,
            "width": master_width,
            "n_slots": n_slots,
            "chunk_size": chunk_size,
            "min_rem_m": min_rem_m,
            "num_unique_features": len(all_fids),
            "active_pixels": active_px,
            "slot_pixel_counts": slot_counts,
            "overflow_pixels_gt_k_slots": over_px,
        }
    )

    t_end = time.perf_counter()
    active_tiles = int(np.count_nonzero(tile_has_data))
    total_possible_chunks = n_slots * tile_has_data.size
    print(
        f"Active spatial tiles: {active_tiles}/{tile_has_data.size} | "
        f"Slot-chunks written: {len(write_tasks)}/{total_possible_chunks}"
    )
    print(
        f"Timings -> HydroTables: {t_ht1 - t_ht0:.2f}s | "
        f"Interpolate+Merge: {t_merge - t_ht1:.2f}s | "
        f"CSR Index: {t_idx - t_merge:.2f}s | "
        f"Zarr Write: {t_end - t_idx:.2f}s | "
        f"Total: {t_end - t_start:.2f}s"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Build HUC8 Q_thresh Zarr store from HAND outputs.")
    parser.add_argument("-i", "--huc-dir", required=True, type=Path, help="Path to FIM HUC8 folder")
    parser.add_argument("-o", "--output-zarr", required=True, type=Path, help="Output .zarr directory path")
    parser.add_argument(
        "-s", "--slots", type=int, default=4, help="Max overlapping feature_id slots (default: 4)"
    )
    parser.add_argument(
        "-c", "--chunk-size", type=int, default=512, help="Spatial chunk size in pixels (default: 512)"
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=6,
        help="Worker threads for branch I/O and Zarr writes (default: 6)",
    )
    parser.add_argument("--clevel", type=int, default=3, help="Zstd compression level 1-9 (default: 3)")
    parser.add_argument(
        "--min-rem-m",
        type=float,
        default=0.0,
        help="Minimum REM threshold in meters (use 0.030 to match inundation.py 30mm floor)",
    )
    args = parser.parse_args()

    build_huc8_zarr(
        fim_huc_dir=args.huc_dir,
        output_zarr_path=args.output_zarr,
        n_slots=args.slots,
        chunk_size=args.chunk_size,
        min_rem_m=args.min_rem_m,
        workers=args.workers,
        clevel=args.clevel,
    )
