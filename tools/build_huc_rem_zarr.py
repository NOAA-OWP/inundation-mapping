#!/usr/bin/env python3
"""
Build a HUC8 REM + HydroID Zarr store (`rem_mm` + `hydroid_idx` + compact 2D SRC table)
from NOAA HAND outputs for fast, catchment-exact flood depth generation.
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
MAX_HAND_MM = 25000
INT16_NODATA = 32767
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
    """Initialize an empty Zarr v2 or v3 array with empty-chunk skipping enabled."""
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
    """Create and write a compact 1D or 2D metadata/SRC array in a single chunk."""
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


def load_huc_hydrotables(huc_dir: Path, branch_ids: List[str], workers: int = 6) -> Dict[str, pd.DataFrame]:
    """
    Load per-branch HydroTables in parallel. Prefers `branches/{bid}/hydroTable_{bid}.csv`,
    with fallback to HUC-level `hydrotable.feather`, `hydrotable.parquet`, or `hydrotable.csv`.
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
        df = df[df["feature_id"] > 0]
        if not df.empty:
            cleaned[bid] = df

    return cleaned


def compile_global_hydroid_src_tables(
    valid_branches: List[Tuple[str, Path, Path, bool]],
    htables: Dict[str, pd.DataFrame],
    enforce_monotonic_src: bool = False,
) -> Tuple[
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    np.ndarray,
    bool,
    Dict[str, Tuple[np.ndarray, np.ndarray]],
]:
    """
    Assign a globally unique uint16 `hydroid_idx` (1..M, 0=NoData) to every rated
    `(branch_id, HydroID)` in the HUC8, build the `feature_id -> hydroid_idx` crosswalk,
    and pack all catchment rating curves into compact 1D/2D NumPy tables.
    """
    all_fids = sorted({int(fid) for df in htables.values() for fid in df["feature_id"].unique() if fid > 0})
    lut_feature_ids = np.array([0] + all_fids, dtype=np.int64)
    valid_fid_lut = lut_feature_ids[1:]

    d_stage = np.float32(0.3048)
    std_stage_grid = np.arange(84, dtype=np.float32) * d_stage

    branch_parsed = []
    total_catchments = 0
    max_steps = 0
    all_standard_84 = True

    for bid, _, _, is_int16_cat in valid_branches:
        if bid not in htables:
            continue
        df = htables[bid]

        raw_hids = df["HydroID"].to_numpy(dtype=np.int64)
        fids = df["feature_id"].to_numpy(dtype=np.int64)
        stages = df["stage"].to_numpy(dtype=np.float32)
        flows = df["discharge_cms"].to_numpy(dtype=np.float32)

        # Sort by (HydroID, stage)
        order = np.lexsort((stages, raw_hids))
        raw_hids = raw_hids[order]
        fids = fids[order]
        stages = stages[order]
        flows = flows[order]

        uniq_hids, first_idx, counts = np.unique(raw_hids, return_index=True, return_counts=True)
        valid_c = counts >= 2
        if not np.any(valid_c):
            continue

        uniq_hids = uniq_hids[valid_c]
        first_idx = first_idx[valid_c]
        counts = counts[valid_c]

        n_c = len(uniq_hids)
        total_catchments += n_c
        max_steps = max(max_steps, int(counts.max()))

        # Fast check if every catchment in this branch matches standard 84-step HAND stages
        branch_is_std = False
        if np.all(counts == 84) and first_idx[-1] + 84 <= len(stages):
            # Contiguous slice check when no invalid single-row catchments were dropped
            if len(stages) == n_c * 84:
                s_2d = stages.reshape(n_c, 84)
                if (
                    np.allclose(s_2d[0], std_stage_grid, atol=1e-3)
                    and np.allclose(s_2d[:, 0], std_stage_grid[0], atol=1e-3)
                    and np.allclose(s_2d[:, -1], std_stage_grid[-1], atol=1e-3)
                ):
                    branch_is_std = True

        if not branch_is_std:
            all_standard_84 = False

        branch_parsed.append(
            (bid, is_int16_cat, uniq_hids, first_idx, counts, fids[first_idx], stages, flows, branch_is_std)
        )

    if total_catchments == 0:
        raise RuntimeError("No valid rated catchments (>=2 stage rows) found in HydroTables.")
    if total_catchments >= 65535:
        raise ValueError(f"HUC8 has {total_catchments} branch catchments, exceeding uint16 limit (65,534).")

    n_steps = 84 if all_standard_84 else max_steps

    hydro_ids = np.zeros(total_catchments + 1, dtype=np.int64)
    hydroid_branch_ids = np.full(total_catchments + 1, -1, dtype=np.int64)
    hydroid_to_feature_idx = np.zeros(total_catchments + 1, dtype=np.uint16)
    src_discharge_cms = np.zeros((total_catchments + 1, n_steps), dtype=np.float32)

    if all_standard_84:
        src_stages_m = std_stage_grid.copy()
    else:
        src_stages_m = np.zeros((total_catchments + 1, n_steps), dtype=np.float32)

    # Map per-branch raster catchment values -> global uint16 hydroid_idx (1..M)
    branch_cat_Crosswalk: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
    cursor = 1

    for (
        bid,
        is_int16_cat,
        uniq_hids,
        first_idx,
        counts,
        c_fids,
        stages,
        flows,
        branch_is_std,
    ) in branch_parsed:
        n_c = len(uniq_hids)
        g_idxs = np.arange(cursor, cursor + n_c, dtype=np.uint16)

        hydro_ids[cursor : cursor + n_c] = uniq_hids
        hydroid_branch_ids[cursor : cursor + n_c] = int(bid) if bid.isdigit() else -1

        pos = np.searchsorted(valid_fid_lut, c_fids)
        pos_clip = np.clip(pos, 0, len(valid_fid_lut) - 1)
        f_idxs = np.where(valid_fid_lut[pos_clip] == c_fids, pos_clip + 1, 0).astype(np.uint16)
        hydroid_to_feature_idx[cursor : cursor + n_c] = f_idxs

        if branch_is_std and all_standard_84:
            q_2d = flows.reshape(n_c, 84)
            if enforce_monotonic_src:
                q_2d = np.maximum.accumulate(q_2d, axis=1)
            src_discharge_cms[cursor : cursor + n_c, :] = q_2d
        else:
            for i, (st_i, cnt) in enumerate(zip(first_idx, counts)):
                row_id = cursor + i
                s_sub = stages[st_i : st_i + cnt]
                q_sub = flows[st_i : st_i + cnt]
                if enforce_monotonic_src:
                    q_sub = np.maximum.accumulate(q_sub)

                src_discharge_cms[row_id, :cnt] = q_sub
                if cnt < n_steps:
                    # Pad tail with final point so np.interp clamps identically at max stage
                    src_discharge_cms[row_id, cnt:] = q_sub[-1]

                if not all_standard_84:
                    src_stages_m[row_id, :cnt] = s_sub
                    if cnt < n_steps:
                        src_stages_m[row_id, cnt:] = s_sub[-1]

        # Build raster catchment key -> global hydroid_idx lookup arrays for this branch
        if is_int16_cat:
            ras_keys = (np.abs(uniq_hids) % 10000).astype(np.int64)
        else:
            ras_keys = uniq_hids

        k_ord = np.argsort(ras_keys)
        branch_cat_Crosswalk[bid] = (ras_keys[k_ord], g_idxs[k_ord])
        cursor += n_c

    return (
        lut_feature_ids,
        hydro_ids,
        hydroid_branch_ids,
        hydroid_to_feature_idx,
        src_stages_m,
        src_discharge_cms,
        all_standard_84,
        branch_cat_Crosswalk,
    )


def extract_single_branch_pixels(
    bid: str,
    rem_p: Path,
    cat_p: Path,
    ras_keys_sorted: np.ndarray,
    global_hidxs_sorted: np.ndarray,
    min_left: float,
    max_top: float,
    res_x: float,
    res_y: float,
    master_width: int,
) -> Optional[Tuple[np.ndarray, np.ndarray, np.ndarray]]:
    """
    Read one branch's REM and catchment rasters and extract valid active floodplain
    pixels as compact 1D arrays `(global_flat_idx, global_hydroid_idx, rem_mm)`.
    """
    with rasterio.open(rem_p) as rem_src, rasterio.open(cat_p) as cat_src:
        rem_raw = rem_src.read(1)
        cat_raw = cat_src.read(1)
        rem_ndv = rem_src.nodata
        b = rem_src.bounds

    if rem_raw.shape != cat_raw.shape:
        raise ValueError(f"Branch {bid} raster mismatch: REM {rem_raw.shape} vs Catchments {cat_raw.shape}")

    r0 = int(round((max_top - b.top) / res_y))
    c0 = int(round((b.left - min_left) / res_x))
    is_int16_cat = np.issubdtype(cat_raw.dtype, np.int16)
    is_float_rem = np.issubdtype(rem_raw.dtype, np.floating)

    if is_float_rem:
        valid_mask = np.isfinite(rem_raw) & (rem_raw >= 0.0) & (rem_raw <= MAX_HAND_M)
        if rem_ndv is not None and not np.isnan(rem_ndv):
            valid_mask &= rem_raw != rem_ndv
    else:
        valid_mask = (rem_raw >= 0) & (rem_raw <= MAX_HAND_MM) & (rem_raw != INT16_NODATA)
        if rem_ndv is not None:
            valid_mask &= rem_raw != rem_ndv

    valid_mask &= cat_raw > 0
    if is_int16_cat:
        valid_mask &= cat_raw != INT16_NODATA

    vy, vx = np.nonzero(valid_mask)
    if vy.size == 0:
        return None

    cat_vals = cat_raw[vy, vx]

    if is_int16_cat:
        cat_lut = np.zeros(32768, dtype=np.uint16)
        in_rng = (ras_keys_sorted > 0) & (ras_keys_sorted < 32768)
        cat_lut[ras_keys_sorted[in_rng]] = global_hidxs_sorted[in_rng]
        hidx_valid = cat_lut[cat_vals]
    else:
        pos = np.searchsorted(ras_keys_sorted, cat_vals)
        pos_clip = np.clip(pos, 0, len(ras_keys_sorted) - 1)
        hidx_valid = np.where(ras_keys_sorted[pos_clip] == cat_vals, global_hidxs_sorted[pos_clip], 0).astype(
            np.uint16
        )

    rated = hidx_valid > 0
    if not np.any(rated):
        return None

    if not np.all(rated):
        vy = vy[rated]
        vx = vx[rated]
        hidx_valid = hidx_valid[rated]

    rem_vals = rem_raw[vy, vx]
    if is_float_rem:
        rem_mm = np.clip(np.round(rem_vals * np.float32(1000.0)), 0, MAX_HAND_MM).astype(np.uint16)
    else:
        rem_mm = np.clip(rem_vals, 0, MAX_HAND_MM).astype(np.uint16)

    g_flat = (vy.astype(np.int64) + r0) * master_width + (vx.astype(np.int64) + c0)
    return g_flat, hidx_valid, rem_mm


def merge_branch_into_rem_slots_flat(
    rem_flat: np.ndarray,
    hidx_flat: np.ndarray,
    overflow_flat: np.ndarray,
    g_flat: np.ndarray,
    b_hidx: np.ndarray,
    b_rem: np.ndarray,
) -> None:
    """
    O(K) zero-argsort in-place slot reducer on flattened `(K, H*W)` master views.
    Keeps each overlapping branch catchment (`hydroid_idx`) in its own slot so
    per-branch rating curves are evaluated independently at query time, ranking
    slots by ascending `rem_mm` (lowest HAND channel first).
    """
    k_slots = rem_flat.shape[0]
    cur_last_hidx = hidx_flat[-1, g_flat]
    if np.any(cur_last_hidx > 0):
        overflow_flat[g_flat[cur_last_hidx > 0]] = True

    last_rem = rem_flat[-1, g_flat]
    enter = (b_rem < last_rem) | ((b_rem == last_rem) & (b_hidx < cur_last_hidx))
    if not np.any(enter):
        return

    epos = np.nonzero(enter)[0]
    g_ent = g_flat[epos]

    nr = rem_flat[:, g_ent]
    ni = hidx_flat[:, g_ent]

    nr[-1, :] = b_rem[epos]
    ni[-1, :] = b_hidx[epos]

    for s in range(k_slots - 1, 0, -1):
        swap = (nr[s] < nr[s - 1]) | ((nr[s] == nr[s - 1]) & (ni[s] < ni[s - 1]))
        if np.any(swap):
            tmp_r = nr[s - 1, swap]
            nr[s - 1, swap] = nr[s, swap]
            nr[s, swap] = tmp_r

            tmp_i = ni[s - 1, swap]
            ni[s - 1, swap] = ni[s, swap]
            ni[s, swap] = tmp_i

    rem_flat[:, g_ent] = nr
    hidx_flat[:, g_ent] = ni


def build_rem_csr_tile_index(
    rem_slots: np.ndarray, hidx_slots: np.ndarray, chunk_size: int, num_hydroids: int
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """
    Build lightweight 512x512 CSR block metadata storing `(hydroid_idx, min_rem_mm)`
    per chunk using linear-time `np.minimum.at`. Enables exact stage-vs-REM tile
    pruning at query time without needing a Q_thresh raster.
    """
    k_slots, height, width = rem_slots.shape
    n_ty = math.ceil(height / chunk_size)
    n_tx = math.ceil(width / chunk_size)
    n_tiles = n_ty * n_tx

    tile_has_data = np.zeros((n_ty, n_tx), dtype=bool)
    tile_max_slots = np.zeros((n_ty, n_tx), dtype=np.uint8)

    offsets = np.zeros(n_tiles + 1, dtype=np.int32)
    hidx_list: List[np.ndarray] = []
    min_rem_list: List[np.ndarray] = []
    tile_buf = np.full(num_hydroids + 1, REM_FILL_MM, dtype=np.uint16)
    running = 0

    for ty in range(n_ty):
        r0 = ty * chunk_size
        r1 = min(r0 + chunk_size, height)
        for tx in range(n_tx):
            c0 = tx * chunk_size
            c1 = min(c0 + chunk_size, width)
            flat_t = ty * n_tx + tx

            k_tile = 0
            for s in range(k_slots):
                if np.any(hidx_slots[s, r0:r1, c0:c1] > 0):
                    k_tile = s + 1
                else:
                    break

            if k_tile == 0:
                offsets[flat_t + 1] = running
                continue

            tile_has_data[ty, tx] = True
            tile_max_slots[ty, tx] = k_tile

            sub_hidx = hidx_slots[:k_tile, r0:r1, c0:c1]
            sub_rem = rem_slots[:k_tile, r0:r1, c0:c1]
            active = sub_hidx > 0

            valid_h = sub_hidx[active]
            valid_r = sub_rem[active]

            tile_buf.fill(REM_FILL_MM)
            np.minimum.at(tile_buf, valid_h, valid_r)

            uniq_h = np.nonzero(tile_buf < REM_FILL_MM)[0].astype(np.uint16)
            min_r_per_h = tile_buf[uniq_h]

            hidx_list.append(uniq_h)
            min_rem_list.append(min_r_per_h)
            running += len(uniq_h)
            offsets[flat_t + 1] = running

    if hidx_list:
        csr_hidx = np.concatenate(hidx_list)
        csr_min_rem = np.concatenate(min_rem_list)
    else:
        csr_hidx = np.empty(0, dtype=np.uint16)
        csr_min_rem = np.empty(0, dtype=np.uint16)

    return tile_has_data, tile_max_slots, offsets, csr_hidx, csr_min_rem


def build_huc8_rem_zarr(
    fim_huc_dir: Path,
    output_zarr_path: Path,
    n_slots: int = 5,
    chunk_size: int = 512,
    workers: int = 6,
    clevel: int = 3,
    enforce_monotonic_src: bool = False,
) -> None:
    t_start = time.perf_counter()
    branches_dir = fim_huc_dir / "branches"
    if not branches_dir.is_dir():
        raise FileNotFoundError(f"Branches directory not found: {branches_dir}")

    branch_ids = sorted(
        [d.name for d in branches_dir.iterdir() if d.is_dir()], key=lambda x: (0 if x == "0" else 1, x)
    )

    # 1. Inspect branch raster footprints & catchment dtypes
    valid_branches: List[Tuple[str, Path, Path, bool]] = []
    bounds_list: List[rasterio.coords.BoundingBox] = []
    res_x, res_y, master_crs_wkt = None, None, ""

    for bid in branch_ids:
        b_dir = branches_dir / bid
        rem_p = b_dir / f"rem_zeroed_masked_{bid}.tif"
        cat_p = b_dir / f"gw_catchments_reaches_filtered_addedAttributes_{bid}.tif"
        if not (rem_p.exists() and cat_p.exists()):
            continue
        with rasterio.open(rem_p) as r_src, rasterio.open(cat_p) as c_src:
            bounds_list.append(r_src.bounds)
            is_int16_cat = np.issubdtype(np.dtype(c_src.dtypes[0]), np.int16)
            if res_x is None:
                res_x, res_y = r_src.res
                master_crs_wkt = r_src.crs.to_wkt() if r_src.crs else ""
        valid_branches.append((bid, rem_p, cat_p, is_int16_cat))

    if not valid_branches:
        raise RuntimeError(f"No valid REM + catchment raster pairs found in {branches_dir}")

    min_left = min(b.left for b in bounds_list)
    max_top = max(b.top for b in bounds_list)
    master_width = max(int(round((b.right - min_left) / res_x)) for b in bounds_list)
    master_height = max(int(round((max_top - b.bottom) / res_y)) for b in bounds_list)
    master_transform = rasterio.transform.from_origin(min_left, max_top, res_x, res_y)

    # 2. Load HydroTables & compile compact global HydroID SRC tables
    t_ht0 = time.perf_counter()
    htables = load_huc_hydrotables(fim_huc_dir, [b[0] for b in valid_branches], workers=workers)
    (
        lut_feature_ids,
        hydro_ids,
        hydroid_branch_ids,
        hydroid_to_feature_idx,
        src_stages_m,
        src_discharge_cms,
        uniform_stage_grid,
        branch_cat_crosswalk,
    ) = compile_global_hydroid_src_tables(
        valid_branches, htables, enforce_monotonic_src=enforce_monotonic_src
    )
    del htables
    t_ht1 = time.perf_counter()

    num_hydroids = len(hydro_ids) - 1
    num_features = len(lut_feature_ids) - 1
    print(
        f"HUC {fim_huc_dir.name}: {len(valid_branches)} branches | "
        f"Grid: {master_height} x {master_width} ({res_x}m) | "
        f"Rated catchments: {num_hydroids:,} across {num_features:,} feature_ids | Slots: {n_slots}"
    )

    # 3. Allocate HUC-level uint16 K-slot buffers (4 bytes per slot-pixel)
    total_px = master_height * master_width
    rem_slots = np.full((n_slots, master_height, master_width), REM_FILL_MM, dtype=np.uint16)
    hidx_slots = np.zeros((n_slots, master_height, master_width), dtype=np.uint16)
    overflow_mask = np.zeros(total_px, dtype=bool)

    rem_flat = rem_slots.reshape(n_slots, total_px)
    hidx_flat = hidx_slots.reshape(n_slots, total_px)

    # 4. Extract & merge branch pixels (Branch 0 directly, then bounded worker pool)
    rated_branches = [(bid, rp, cp) for bid, rp, cp, _ in valid_branches if bid in branch_cat_crosswalk]

    def _run_branch(item: Tuple[str, Path, Path]):
        bid, rp, cp = item
        rk_sorted, gh_sorted = branch_cat_crosswalk[bid]
        return extract_single_branch_pixels(
            bid=bid,
            rem_p=rp,
            cat_p=cp,
            ras_keys_sorted=rk_sorted,
            global_hidxs_sorted=gh_sorted,
            min_left=min_left,
            max_top=max_top,
            res_x=res_x,
            res_y=res_y,
            master_width=master_width,
        )

    if rated_branches:
        first_res = _run_branch(rated_branches[0])
        if first_res is not None:
            merge_branch_into_rem_slots_flat(rem_flat, hidx_flat, overflow_mask, *first_res)
            del first_res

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
                        merge_branch_into_rem_slots_flat(rem_flat, hidx_flat, overflow_mask, *res)
                        del res

    t_merge = time.perf_counter()

    # 5. Log per-slot occupancy & truncation diagnostics
    slot_counts = [int(np.count_nonzero(hidx_slots[s] > 0)) for s in range(n_slots)]
    over_px = int(np.count_nonzero(overflow_mask))
    del overflow_mask

    active_px = slot_counts[0]
    slot_summary = " | ".join(f"Slot {s}: {cnt:,}" for s, cnt in enumerate(slot_counts))
    print(
        f"Active pixels: {active_px:,} / {total_px:,} ({100.0 * active_px / total_px:.1f}%) | "
        f"{slot_summary} | >{n_slots} branches truncated: {over_px:,}"
    )

    # 6. Build exact stage-vs-REM CSR block index
    tile_has_data, tile_max_slots, csr_offsets, csr_hidx, csr_min_rem = build_rem_csr_tile_index(
        rem_slots, hidx_slots, chunk_size, num_hydroids
    )
    t_idx = time.perf_counter()

    # 7. Write sparse Zarr store (writing ONLY occupied (1, chunk_size, chunk_size) slot chunks)
    output_zarr_path = Path(output_zarr_path)
    root = zarr.open_group(str(output_zarr_path), mode="w")

    rem_zarr = _init_zarr_array(
        root,
        "rem_mm",
        shape=rem_slots.shape,
        chunks=(1, chunk_size, chunk_size),
        dtype=rem_slots.dtype,
        fill_value=int(REM_FILL_MM),
        clevel=clevel,
    )
    hidx_zarr = _init_zarr_array(
        root,
        "hydroid_idx",
        shape=hidx_slots.shape,
        chunks=(1, chunk_size, chunk_size),
        dtype=hidx_slots.dtype,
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
        rem_zarr[s : s + 1, r0:r1, c0:c1] = rem_slots[s : s + 1, r0:r1, c0:c1]
        hidx_zarr[s : s + 1, r0:r1, c0:c1] = hidx_slots[s : s + 1, r0:r1, c0:c1]

    if write_tasks:
        with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
            list(pool.map(_write_slot_chunk, write_tasks))

    # Write compact 1D/2D SRC & crosswalk tables
    _write_small_zarr_array(root, "feature_ids", lut_feature_ids, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "hydro_ids", hydro_ids, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "hydroid_branch_ids", hydroid_branch_ids, fill_value=-1, clevel=clevel)
    _write_small_zarr_array(
        root, "hydroid_to_feature_idx", hydroid_to_feature_idx, fill_value=0, clevel=clevel
    )
    _write_small_zarr_array(root, "src_stages_m", src_stages_m, fill_value=0.0, clevel=clevel)
    _write_small_zarr_array(root, "src_discharge_cms", src_discharge_cms, fill_value=0.0, clevel=clevel)

    # Write CSR block-pruning metadata
    _write_small_zarr_array(root, "tile_has_data", tile_has_data, fill_value=False, clevel=clevel)
    _write_small_zarr_array(root, "tile_max_slots", tile_max_slots, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_hidx_offsets", csr_offsets, fill_value=0, clevel=clevel)
    _write_small_zarr_array(root, "tile_hidx_values", csr_hidx, fill_value=0, clevel=clevel)
    _write_small_zarr_array(
        root, "tile_hidx_min_rem_mm", csr_min_rem, fill_value=int(REM_FILL_MM), clevel=clevel
    )

    root.attrs.update(
        {
            "store_type": "huc8_rem_hydroid_src",
            "huc8": fim_huc_dir.name,
            "crs_wkt": master_crs_wkt,
            "transform": list(master_transform)[:6],
            "height": master_height,
            "width": master_width,
            "n_slots": n_slots,
            "chunk_size": chunk_size,
            "num_unique_features": num_features,
            "num_rated_hydroids": num_hydroids,
            "uniform_stage_grid": uniform_stage_grid,
            "enforce_monotonic_src": enforce_monotonic_src,
            "active_pixels": active_px,
            "slot_pixel_counts": slot_counts,
            "overflow_pixels_gt_k_slots": over_px,
        }
    )

    t_end = time.perf_counter()
    active_tiles = int(np.count_nonzero(tile_has_data))
    print(
        f"Active spatial tiles: {active_tiles}/{tile_has_data.size} | "
        f"Slot-chunks written: {len(write_tasks)}/{n_slots * tile_has_data.size}"
    )
    print(
        f"Timings -> HydroTables+SRC: {t_ht1 - t_ht0:.2f}s | "
        f"Extract+Merge: {t_merge - t_ht1:.2f}s | "
        f"CSR Index: {t_idx - t_merge:.2f}s | "
        f"Zarr Write: {t_end - t_idx:.2f}s | "
        f"Total: {t_end - t_start:.2f}s"
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Build HUC8 REM + HydroID + SRC Zarr store for exact catchment-level flood depths."
    )
    parser.add_argument("-i", "--huc-dir", required=True, type=Path, help="Path to FIM HUC8 folder")
    parser.add_argument("-o", "--output-zarr", required=True, type=Path, help="Output .zarr directory path")
    parser.add_argument(
        "-s", "--slots", type=int, default=5, help="Max overlapping branch catchment slots (default: 5)"
    )
    parser.add_argument(
        "-c", "--chunk-size", type=int, default=512, help="Spatial chunk size in pixels (default: 512)"
    )
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=6,
        help="Worker threads for raster I/O and Zarr writes (default: 6)",
    )
    parser.add_argument("--clevel", type=int, default=3, help="Zstd compression level 1-9 (default: 3)")
    parser.add_argument(
        "--enforce-monotonic-src",
        action="store_true",
        help="Apply np.maximum.accumulate to SRC discharge arrays (omit for exact raw inundation.py np.interp parity)",
    )
    args = parser.parse_args()

    build_huc8_rem_zarr(
        fim_huc_dir=args.huc_dir,
        output_zarr_path=args.output_zarr,
        n_slots=args.slots,
        chunk_size=args.chunk_size,
        workers=args.workers,
        clevel=args.clevel,
        enforce_monotonic_src=args.enforce_monotonic_src,
    )
