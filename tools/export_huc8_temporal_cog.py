#!/usr/bin/env python3
"""
Export a multi-band time-enabled Cloud-Optimized GeoTIFF (COG) and paired QGIS
.qml style file for an entire HUC8 from a pre-computed Q_thresh Zarr store and
an NWM hourly forecast Parquet file (e.g., 3-hr AnA + 18-hr Short-Range).
"""

import argparse
import re
import sys
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from xml.sax.saxutils import escape as xml_escape

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import rasterio
import zarr
from rasterio.enums import Resampling
from rasterio.shutil import copy as rio_copy
from rasterio.transform import Affine
from rasterio.windows import Window


def sanitize_token(val: str) -> str:
    """Keep alphanumeric, underscore, and hyphen characters for safe filenames."""
    return re.sub(r"[^A-Za-z0-9_\-]+", "", str(val).strip())


def parse_product_badge(product_str: str) -> Tuple[str, str, str]:
    """
    Parse NWM Parquet `Product` category into `(mode_tag, step_code, rel_hours)`.
    Examples:
      'AnA_tm02'        -> ('AnA',      'tm02', '-2 hr')
      'ShortRange_f001' -> ('FORECAST', 'f001', '+1 hr')
    """
    p = str(product_str).strip()
    m_tm = re.search(r"tm(\d+)", p, flags=re.IGNORECASE)
    if m_tm:
        hrs = int(m_tm.group(1))
        rel = "0 hr" if hrs == 0 else f"-{hrs} hr"
        return "AnA", f"tm{hrs:02d}", rel

    m_f = re.search(r"f(\d+)", p, flags=re.IGNORECASE)
    if m_f:
        hrs = int(m_f.group(1))
        return "FORECAST", f"f{hrs:03d}", f"+{hrs} hr"

    is_ana = "ana" in p.lower() or "assim" in p.lower()
    return ("AnA" if is_ana else "FORECAST"), (p or "step"), ""


def load_huc_forecast_parquet(
    parquet_path: Path, lut_fids: np.ndarray, zarr_huc8: Optional[str], min_positive_flow_cms: float = 1e-4
) -> Tuple[str, str, List[dict], np.ndarray]:
    """
    Read the NWM discharge Parquet file, extract HUC8 + forecast cycle/time metadata
    for output naming, and pack flows into a `(n_steps, len(lut_fids))` float32 matrix.
    """
    schema_names = set(pq.read_schema(parquet_path).names)
    required = {"feature_id", "Valid_Time", "Streamflow_cms"}
    missing = required - schema_names
    if missing:
        raise KeyError(f"Parquet file {parquet_path} is missing required columns: {sorted(missing)}")

    read_cols = ["feature_id", "Valid_Time", "Streamflow_cms"]
    for opt_col in ("HUC8", "Cycle", "Product"):
        if opt_col in schema_names:
            read_cols.append(opt_col)

    df = pd.read_parquet(parquet_path, columns=read_cols, engine="pyarrow")
    if df.empty:
        raise ValueError(f"Input Parquet file contains 0 rows: {parquet_path}")

    # 1. Resolve and validate HUC8 ID
    pq_huc8: Optional[str] = None
    if "HUC8" in df.columns:
        non_null_hucs = df["HUC8"].dropna()
        if not non_null_hucs.empty:
            raw_huc = str(non_null_hucs.iloc[0]).strip()
            raw_huc = re.sub(r"\.0+$", "", raw_huc)
            pq_huc8 = raw_huc.zfill(8) if raw_huc.isdigit() and len(raw_huc) <= 8 else sanitize_token(raw_huc)

    z_huc_clean = str(zarr_huc8).strip().zfill(8) if zarr_huc8 else None
    if pq_huc8 and z_huc_clean and pq_huc8 != z_huc_clean:
        raise ValueError(
            f"HUC8 mismatch: Parquet contains HUC8='{pq_huc8}', " f"but Zarr store is HUC8='{z_huc_clean}'."
        )
    huc8 = pq_huc8 or z_huc_clean or "UNKNOWNHUC"

    # 2. Build chronological timestep table
    df["Valid_Time"] = pd.to_datetime(df["Valid_Time"], utc=False)
    df["Product_str"] = df["Product"].astype(str) if "Product" in df.columns else "Forecast"
    df["Cycle_str"] = df["Cycle"].astype(str) if "Cycle" in df.columns else ""

    step_df = (
        df[["Valid_Time", "Product_str", "Cycle_str"]]
        .drop_duplicates()
        .assign(is_fcst=lambda x: ~x["Product_str"].str.contains("tm", case=False))
        .sort_values(["Valid_Time", "is_fcst"])
        .reset_index(drop=True)
    )
    n_steps = len(step_df)

    # Compute half-open [begin_time, end_time) intervals for every band
    valid_times = list(step_df["Valid_Time"])
    if n_steps >= 2:
        deltas = [
            (valid_times[i + 1] - valid_times[i])
            for i in range(n_steps - 1)
            if valid_times[i + 1] > valid_times[i]
        ]
        default_delta = pd.Series(deltas).median() if deltas else pd.Timedelta(hours=1)
    else:
        default_delta = pd.Timedelta(hours=1)

    steps_meta: List[dict] = []
    for i, row in enumerate(step_df.itertuples(index=False)):
        t_start = row.Valid_Time
        if i + 1 < n_steps and valid_times[i + 1] > t_start:
            t_end = valid_times[i + 1]
        else:
            t_end = t_start + default_delta

        mode_tag, step_code, rel_hrs = parse_product_badge(row.Product_str)
        steps_meta.append(
            {
                "band": i + 1,
                "valid_time": t_start,
                "start_time": t_start,
                "end_time": t_end,
                "product_raw": row.Product_str,
                "cycle": row.Cycle_str,
                "mode_tag": mode_tag,
                "step_code": step_code,
                "rel_hours": rel_hrs,
            }
        )

    # 3. Resolve forecast cycle tag from Parquet `Cycle` column or `tm00` / first Valid_Time
    raw_cycle = next((m["cycle"] for m in steps_meta if m["cycle"] and m["cycle"] != "nan"), "")
    if raw_cycle:
        cycle_tag = sanitize_token(raw_cycle)
    else:
        tm00_matches = [m["valid_time"] for m in steps_meta if m["step_code"].lower() == "tm00"]
        ref_dt = tm00_matches[0] if tm00_matches else steps_meta[0]["valid_time"]
        cycle_tag = ref_dt.strftime("%Y%m%d_t%Hz")

    # 4. Populate dense `(n_steps, len(lut_fids))` forecast lookup table
    lut_matrix = np.full((n_steps, len(lut_fids)), -1.0, dtype=np.float32)
    valid_lut = lut_fids[1:]

    if valid_lut.size > 0:
        fids_np = df["feature_id"].to_numpy(dtype=np.int64)
        pos = np.searchsorted(valid_lut, fids_np)
        pos_clip = np.clip(pos, 0, len(valid_lut) - 1)
        local_idx = np.where(valid_lut[pos_clip] == fids_np, pos_clip + 1, 0)

        step_keys = list(zip(step_df["Valid_Time"], step_df["Product_str"]))
        step_to_idx: Dict[Tuple[pd.Timestamp, str], int] = {k: i for i, k in enumerate(step_keys)}
        row_step = np.array(
            [step_to_idx[(vt, pr)] for vt, pr in zip(df["Valid_Time"], df["Product_str"])], dtype=np.int32
        )

        q_np = df["Streamflow_cms"].to_numpy(dtype=np.float32)
        keep = (local_idx > 0) & np.isfinite(q_np) & (q_np >= min_positive_flow_cms)
        lut_matrix[row_step[keep], local_idx[keep]] = q_np[keep]

    return huc8, cycle_tag, steps_meta, lut_matrix


def hex_to_rgb(hex_color: str) -> Tuple[int, int, int]:
    h = hex_color.lstrip("#")
    if len(h) != 6:
        raise ValueError(f"Expected 6-digit hex color like '#1276f5', got '{hex_color}'")
    return int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)


def write_qgis_qml(
    qml_path: Path, steps_meta: List[dict], hex_color: str = "#1276f5", opacity: float = 0.72
) -> None:
    """
    Write a sidecar QGIS .qml style file configuring:
      - Paletted single-band flood symbology (1 = flood blue, 0 = transparent)
      - Crisp nearest-neighbor pixel rendering
      - QGIS 3.38+ FixedRangePerBand temporal properties (mode=3)
    """
    overall_start = steps_meta[0]["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
    overall_end = steps_meta[-1]["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
    color_clean = xml_escape(hex_color)

    band_range_lines = []
    for m in steps_meta:
        b_num = m["band"]
        b_start = m["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
        b_end = m["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
        band_range_lines.append(
            f'      <band band="{b_num}" start="{b_start}" end="{b_end}" '
            f'includeLower="1" includeUpper="0"/>'
        )
    per_band_xml = "\n".join(band_range_lines)

    qml_xml = f"""<!DOCTYPE qgis PUBLIC 'http://mrcc.com/qgis.dtd' 'SYSTEM'>
<qgis version="3.40.0" styleCategories="Symbology|Temporal|Rendering">
  <temporal enabled="1" mode="3" fetchMode="0" bandNumber="1" intervalHandlingMethod="0">
    <fixedRange>
      <start>{overall_start}</start>
      <end>{overall_end}</end>
    </fixedRange>
    <fixedRangePerBand>
{per_band_xml}
    </fixedRangePerBand>
  </temporal>
  <pipe>
    <provider>
      <resampling enabled="false" maxOversampling="2" zoomedInResamplingMethod="nearestNeighbour" zoomedOutResamplingMethod="nearestNeighbour"/>
    </provider>
    <rasterrenderer type="paletted" opacity="{opacity:.3f}" alphaBand="-1" band="1" nodataColor="">
      <rasterTransparency>
        <singleValuePixelList>
          <pixelListEntry min="0" max="0" percentTransparent="100"/>
        </singleValuePixelList>
      </rasterTransparency>
      <minMaxOrigin>
        <limits>None</limits>
        <extent>WholeRaster</extent>
        <statAccuracy>Estimated</statAccuracy>
        <cumulativeCutLower>0.02</cumulativeCutLower>
        <cumulativeCutUpper>0.98</cumulativeCutUpper>
        <stdDevFactor>2</stdDevFactor>
      </minMaxOrigin>
      <colorPalette>
        <paletteEntry value="1" color="{color_clean}" alpha="255" label="Inundated (Wet)"/>
      </colorPalette>
    </rasterrenderer>
    <brightnesscontrast brightness="0" contrast="0" gamma="1"/>
    <huesaturation colorizeGreen="128" colorizeOn="0" colorizeRed="255" colorizeBlue="128" grayscaleMode="0" saturation="0" colorizeStrength="100" invertColors="0"/>
    <rasterresampler maxOversampling="2"/>
    <resamplingStage>resamplingFilter</resamplingStage>
  </pipe>
  <blendMode>0</blendMode>
</qgis>
"""
    qml_path.write_text(qml_xml, encoding="utf-8")


def write_pyqgis_loader_script(
    py_path: Path, cog_path: Path, qml_path: Path, layer_title: str, steps_meta: List[dict]
) -> None:
    """
    Optional PyQGIS helper script that loads the COG, applies the .qml style,
    sets QgsRasterLayerTemporalProperties.setFixedRangePerBand via the official
    PyQGIS API (QGIS >= 3.38), and configures the canvas Temporal Controller to 1-hr steps.
    """
    range_entries = []
    for m in steps_meta:
        s_iso = m["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
        e_iso = m["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
        range_entries.append(
            f'    {m["band"]}: QgsDateTimeRange('
            f'QDateTime.fromString("{s_iso}", Qt.ISODate), '
            f'QDateTime.fromString("{e_iso}", Qt.ISODate), True, False),'
        )
    ranges_block = "\n".join(range_entries)
    full_start = steps_meta[0]["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ")
    full_end = steps_meta[-1]["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ")

    script_text = f'''"""
Run inside QGIS (>= 3.38): Plugins -> Python Console -> Show Editor -> Open & Run.
Loads {cog_path.name}, applies {qml_path.name}, populates Fixed Time Range Per Band,
and sets the QGIS Temporal Controller range and 1-hour step duration.
"""
from pathlib import Path
from qgis.PyQt.QtCore import QDateTime, Qt
from qgis.core import Qgis, QgsDateTimeRange, QgsInterval, QgsProject, QgsRasterLayer
from qgis.utils import iface

base_dir = Path(__file__).resolve().parent
tif_path = str(base_dir / "{cog_path.name}")
qml_path = str(base_dir / "{qml_path.name}")

rl = QgsRasterLayer(tif_path, "{layer_title}")
if not rl.isValid():
    raise RuntimeError(f"Failed to load raster: {{tif_path}}")

rl.loadNamedStyle(qml_path)

t_props = rl.temporalProperties()
t_props.setMode(Qgis.RasterTemporalMode.FixedRangePerBand)
t_props.setFixedRangePerBand({{
{ranges_block}
}})
t_props.setIsActive(True)

QgsProject.instance().addMapLayer(rl)

nav = iface.mapCanvas().temporalController()
if nav is not None:
    nav.setTemporalExtents(
        QgsDateTimeRange(
            QDateTime.fromString("{full_start}", Qt.ISODate),
            QDateTime.fromString("{full_end}", Qt.ISODate),
        )
    )
    nav.setFrameDuration(QgsInterval(1.0, Qgis.TemporalUnit.Hours))
    nav.setNavigationMode(Qgis.TemporalNavigationMode.Animated)

rl.triggerRepaint()
print("Loaded time-enabled HUC8 inundation COG with", rl.bandCount(), "hourly bands.")
'''
    py_path.write_text(script_text, encoding="utf-8")


def export_huc8_temporal_cog(
    zarr_path: Path,
    parquet_path: Path,
    output_dir: Path,
    filename_prefix: str = "FIM",
    hex_color: str = "#1276f5",
    opacity: float = 0.72,
    overview_resampling: str = "rms",
    clevel: int = 6,
    workers: int = 8,
    write_pyqgis: bool = False,
) -> Tuple[Path, Path]:
    t0 = time.perf_counter()

    # 1. Open Zarr store metadata & lookup arrays
    root = zarr.open_group(str(zarr_path), mode="r")
    attrs = dict(root.attrs)

    height = int(attrs["height"])
    width = int(attrs["width"])
    chunk_size = int(attrs["chunk_size"])
    transform = Affine(*attrs["transform"])
    crs_wkt = attrs["crs_wkt"]
    zarr_huc8 = attrs.get("huc8")
    lut_fids = root["feature_ids"][:]

    # 2. Load Parquet timeseries & construct automatic output filename
    huc8, cycle_tag, steps_meta, lut_matrix = load_huc_forecast_parquet(
        parquet_path=parquet_path, lut_fids=lut_fids, zarr_huc8=zarr_huc8
    )
    n_steps = len(steps_meta)

    start_tag = steps_meta[0]["start_time"].strftime("%Y%m%dT%H%MZ")
    end_tag = steps_meta[-1]["start_time"].strftime("%Y%m%dT%H%MZ")
    prefix_clean = sanitize_token(filename_prefix) or "FIM"
    stem = f"{prefix_clean}_HUC{huc8}_{cycle_tag}_{start_tag}_to_{end_tag}"

    output_dir = Path(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    cog_path = output_dir / f"{stem}.tif"
    qml_path = output_dir / f"{stem}.qml"
    tmp_tif_path = output_dir / f".tmp_{stem}.tif"

    print(
        f"HUC8 {huc8} | Cycle: {cycle_tag} | Bands: {n_steps} "
        f"({steps_meta[0]['product_raw']} -> {steps_meta[-1]['product_raw']})\n"
        f"Grid: {height} x {width} | Output stem: {stem}"
    )

    # 3. Single-pass CSR tile pruning using PEAK discharge across all timesteps
    tile_has_data = root["tile_has_data"][:]
    tile_max_slots = root["tile_max_slots"][:] if "tile_max_slots" in root else None
    csr_offsets = root["tile_fidx_offsets"][:]
    csr_fidx = root["tile_fidx_values"][:]
    csr_min_q = root["tile_fidx_min_q"][:]

    n_ty, n_tx = tile_has_data.shape
    wet_tiles: List[Tuple[int, int]] = []

    if csr_fidx.size > 0:
        peak_lut = np.max(lut_matrix, axis=0)
        pair_ever_wet = (peak_lut[csr_fidx] >= csr_min_q).astype(np.int32)
        csum = np.empty(len(pair_ever_wet) + 1, dtype=np.int32)
        csum[0] = 0
        np.cumsum(pair_ever_wet, out=csum[1:])
        tile_wet_counts = csum[csr_offsets[1:]] - csum[csr_offsets[:-1]]

        wet_flat = np.nonzero(tile_wet_counts > 0)[0]
        wet_tiles = [(int(t // n_tx), int(t % n_tx)) for t in wet_flat]

    t_prune = time.perf_counter()
    print(
        f"Peak-flow CSR prune: {len(wet_tiles)}/{tile_has_data.size} chunks active "
        f"({(t_prune - t0) * 1000.0:.1f} ms)"
    )

    # 4. Stream wet chunks in parallel into a sparse tiled temporary GeoTIFF
    q_arr = root["q_thresh"]
    idx_arr = root["feature_idx"]
    default_slots = idx_arr.shape[0]
    r_rgb, g_rgb, b_rgb = hex_to_rgb(hex_color)

    def _eval_tile_all_bands(coord: Tuple[int, int]) -> Optional[Tuple[int, int, int, int, np.ndarray]]:
        ty, tx = coord
        k_tile = int(tile_max_slots[ty, tx]) if tile_max_slots is not None else default_slots
        if k_tile == 0:
            return None

        r0, r1 = ty * chunk_size, min((ty + 1) * chunk_size, height)
        c0, c1 = tx * chunk_size, min((tx + 1) * chunk_size, width)
        win_h, win_w = r1 - r0, c1 - c0

        # Decompress Zarr chunk once for all N hourly bands
        idx_blk = idx_arr[:k_tile, r0:r1, c0:c1]
        q_blk = q_arr[:k_tile, r0:r1, c0:c1]

        tile_stack = np.zeros((n_steps, win_h, win_w), dtype=np.uint8)
        any_wet = False
        for s_idx in range(n_steps):
            wet_t = np.any(lut_matrix[s_idx][idx_blk] >= q_blk, axis=0)
            if np.any(wet_t):
                tile_stack[s_idx] = wet_t.astype(np.uint8)
                any_wet = True

        if not any_wet:
            return None
        return r0, c0, win_h, win_w, tile_stack

    # Only GDALBuildOverviews-compatible binary-safe enums (0/1 preserved strictly)
    resamp_map = {"rms": Resampling.rms, "nearest": Resampling.nearest, "mode": Resampling.mode}
    oview_enum = resamp_map[overview_resampling]

    tmp_profile = {
        "driver": "GTiff",
        "height": height,
        "width": width,
        "count": n_steps,
        "dtype": "uint8",
        "crs": crs_wkt,
        "transform": transform,
        "nodata": 0,
        "tiled": True,
        "blockxsize": chunk_size,
        "blockysize": chunk_size,
        "compress": "zstd",
        "zstd_level": clevel,
        "SPARSE_OK": "TRUE",
        "BIGTIFF": "IF_SAFER",
        "NUM_THREADS": "ALL_CPUS",
    }

    written_tiles = 0
    try:
        with rasterio.open(tmp_tif_path, "w", **tmp_profile) as tmp_dst:
            tmp_dst.update_tags(
                HUC8=huc8,
                FORECAST_CYCLE=cycle_tag,
                TIME_START=steps_meta[0]["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                TIME_END=steps_meta[-1]["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ"),
            )

            cmap = {0: (0, 0, 0, 0), 1: (r_rgb, g_rgb, b_rgb, 255)}
            for m in steps_meta:
                b_num = m["band"]
                vt_disp = m["valid_time"].strftime("%Y-%m-%d %H:%M UTC")
                rel_disp = f" ({m['rel_hours']})" if m["rel_hours"] else ""
                desc = f"B{b_num:02d} | {m['product_raw']}{rel_disp} | {vt_disp}"
                tmp_dst.set_band_description(b_num, desc)
                tmp_dst.update_tags(
                    b_num,
                    NWM_PRODUCT=m["product_raw"],
                    MODE=m["mode_tag"],
                    STEP_CODE=m["step_code"],
                    VALID_TIME=m["valid_time"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                    START_TIME=m["start_time"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                    END_TIME=m["end_time"].strftime("%Y-%m-%dT%H:%M:%SZ"),
                )
                if b_num == 1:
                    tmp_dst.write_colormap(1, cmap)

            if wet_tiles:
                max_inflight = max(1, workers)
                with ThreadPoolExecutor(max_workers=max_inflight) as pool:
                    it = iter(wet_tiles)
                    inflight = deque()
                    for _ in range(min(max_inflight, len(wet_tiles))):
                        inflight.append(pool.submit(_eval_tile_all_bands, next(it)))

                    while inflight:
                        res = inflight.popleft().result()
                        try:
                            nxt = next(it)
                            inflight.append(pool.submit(_eval_tile_all_bands, nxt))
                        except StopIteration:
                            pass

                        if res is not None:
                            r0, c0, win_h, win_w, tile_stack = res
                            tmp_dst.write(tile_stack, window=Window(c0, r0, win_w, win_h))
                            written_tiles += 1
                            del tile_stack, res

            t_eval = time.perf_counter()

            # Build internal overview pyramids across all bands before COG layout copy
            overview_factors = [f for f in (2, 4, 8, 16, 32) if min(height, width) // f >= 256]
            if not overview_factors:
                overview_factors = [2, 4, 8]
            tmp_dst.build_overviews(overview_factors, oview_enum)
            tmp_dst.update_tags(ns="rio_overview", resampling=overview_resampling)

        t_ovw = time.perf_counter()

        # 5. Reorganize into spec-compliant Cloud-Optimized GeoTIFF preserving overviews
        if cog_path.exists():
            cog_path.unlink()

        rio_copy(
            tmp_tif_path,
            cog_path,
            driver="COG",
            BLOCKSIZE=chunk_size,
            COMPRESS="ZSTD",
            LEVEL=clevel,
            OVERVIEWS="FORCE_USE_EXISTING",
            BIGTIFF="IF_SAFER",
            NUM_THREADS="ALL_CPUS",
        )
    finally:
        if tmp_tif_path.exists():
            tmp_tif_path.unlink()

    # 6. Write paired QGIS .qml style file (and optional PyQGIS 1-click setup helper)
    write_qgis_qml(qml_path, steps_meta, hex_color=hex_color, opacity=opacity)

    if write_pyqgis:
        py_helper_path = output_dir / f"{stem}_qgis_setup.py"
        write_pyqgis_loader_script(
            py_path=py_helper_path,
            cog_path=cog_path,
            qml_path=qml_path,
            layer_title=stem,
            steps_meta=steps_meta,
        )

    t_end = time.perf_counter()
    size_mb = cog_path.stat().st_size / (1024.0 * 1024.0)
    print(
        f"Wrote {written_tiles} non-empty {n_steps}-band tiles | Size: {size_mb:.2f} MB\n"
        f"Timings -> Evaluate+Write: {t_eval - t_prune:.2f}s | "
        f"Overviews ({overview_resampling}): {t_ovw - t_eval:.2f}s | "
        f"COG Copy: {t_end - t_ovw:.2f}s | Total: {t_end - t0:.2f}s\n"
        f"COG : {cog_path}\n"
        f"QML : {qml_path}"
    )
    if write_pyqgis:
        print(f"PyQGIS Helper: {output_dir / f'{stem}_qgis_setup.py'}")

    return cog_path, qml_path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Produce a HUC8 multi-band time-enabled Cloud-Optimized GeoTIFF (COG) "
            "and paired QGIS .qml style file from a Q_thresh Zarr store and NWM Parquet file."
        )
    )
    parser.add_argument("-z", "--zarr", required=True, type=Path, help="Path to HUC8 Q_thresh .zarr store")
    parser.add_argument(
        "-p", "--parquet", required=True, type=Path, help="Path to NWM hourly forecast .parquet file"
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        required=True,
        type=Path,
        help="Output directory (filenames are built automatically from HUC8 and forecast timestamps)",
    )
    parser.add_argument(
        "--prefix",
        type=str,
        default="FIM",
        help="Filename prefix before HUC8 and forecast timestamps (default: FIM)",
    )
    parser.add_argument(
        "--color",
        type=str,
        default="#1276f5",
        help="Hex color for inundated pixels in QGIS .qml (default: #1276f5)",
    )
    parser.add_argument(
        "--opacity", type=float, default=0.72, help="Layer opacity 0.0-1.0 in QGIS .qml (default: 0.72)"
    )
    parser.add_argument(
        "--overview-resampling",
        choices=["rms", "nearest", "mode"],
        default="rms",
        help=(
            "GDAL overview pyramid resampling: 'rms' keeps thin 10m streams visible at full-HUC8 "
            "zoom, 'nearest' is fastest, 'mode' smooths wide rivers (default: rms)"
        ),
    )
    parser.add_argument("--clevel", type=int, default=6, help="ZSTD compression level 1-22 (default: 6)")
    parser.add_argument(
        "-w",
        "--workers",
        type=int,
        default=8,
        help="Worker threads for parallel Zarr chunk decompression (default: 8)",
    )
    parser.add_argument(
        "--write-pyqgis",
        action="store_true",
        help="Also write a <stem>_qgis_setup.py script to auto-configure QGIS Temporal Controller in 1 click",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        export_huc8_temporal_cog(
            zarr_path=args.zarr,
            parquet_path=args.parquet,
            output_dir=args.output_dir,
            filename_prefix=args.prefix,
            hex_color=args.color,
            opacity=args.opacity,
            overview_resampling=args.overview_resampling,
            clevel=args.clevel,
            workers=args.workers,
            write_pyqgis=args.write_pyqgis,
        )
    except (ValueError, KeyError, FileNotFoundError) as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
