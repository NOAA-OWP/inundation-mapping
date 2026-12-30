#!/usr/bin/env python3
"""
Generate an animated GIF of hourly flood inundation extents over a target lat/lon
and zoom window using a pre-computed HUC8 Q_thresh Zarr store and an NWM hourly
forecast Parquet file (AnA lookback + Short-Range forecast).
"""

import argparse
import io
import math
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests
import zarr
from PIL import Image, ImageDraw, ImageFont
from pyproj import CRS, Transformer
from rasterio.enums import Resampling
from rasterio.features import rasterize
from rasterio.transform import Affine
from rasterio.transform import from_bounds as transform_from_bounds
from rasterio.warp import reproject, transform_bounds


WEB_MERCATOR_HALF_CIRCUM = 20037508.342789244
INITIAL_WEB_MERCATOR_RES = (2.0 * WEB_MERCATOR_HALF_CIRCUM) / 256.0  # m/px at zoom 0


# ------------------------------------------------------------------------------
# Web Mercator Viewport & Basemap Tile Helpers
# ------------------------------------------------------------------------------
def compute_viewport_3857(
    lat: float, lon: float, zoom: float, width_px: int, height_px: int
) -> Tuple[Tuple[float, float, float, float], Affine, float]:
    """
    Compute EPSG:3857 (xmin, ymin, xmax, ymax), Affine transform, and ground
    resolution (m/px) for a map centered at (lat, lon) and Web Mercator zoom.
    """
    to_3857 = Transformer.from_crs("EPSG:4326", "EPSG:3857", always_xy=True)
    cx, cy = to_3857.transform(lon, lat)

    res_3857 = INITIAL_WEB_MERCATOR_RES / (2.0**zoom)
    half_w = 0.5 * width_px * res_3857
    half_h = 0.5 * height_px * res_3857

    bounds_3857 = (cx - half_w, cy - half_h, cx + half_w, cy + half_h)
    dst_transform = transform_from_bounds(*bounds_3857, width_px, height_px)
    ground_res_m = res_3857 * math.cos(math.radians(lat))
    return bounds_3857, dst_transform, ground_res_m


def _lonlat_to_tile_xy_frac(lon: float, lat: float, z_int: int) -> Tuple[float, float]:
    lat_rad = math.radians(max(min(lat, 85.05112878), -85.05112878))
    n = 2.0**z_int
    xtile = (lon + 180.0) / 360.0 * n
    ytile = (1.0 - math.asinh(math.tan(lat_rad)) / math.pi) / 2.0 * n
    return xtile, ytile


def _restyle_osm_to_monochrome(img_rgb: Image.Image, theme: str) -> Image.Image:
    """
    Convert standard colorful OpenStreetMap RGB tiles into a neutral white/light-grey
    or dark-grey road basemap so flood blues stand out clearly.
    """
    arr = np.asarray(img_rgb, dtype=np.float32)
    lum = 0.299 * arr[..., 0] + 0.587 * arr[..., 1] + 0.114 * arr[..., 2]

    if theme == "light":
        # Soften background toward off-white while keeping roads/labels crisp grey
        g = np.clip(252.0 - (255.0 - lum) * 0.62, 70.0, 252.0)
        out = np.stack([g * 0.99, g * 0.995, g], axis=-1)
    else:
        # Invert luminance into a dark slate palette similar to Dark Matter
        g = np.clip(24.0 + (255.0 - lum) * 0.68, 22.0, 195.0)
        out = np.stack([g * 0.94, g * 0.98, np.minimum(255.0, g * 1.06)], axis=-1)

    return Image.fromarray(out.astype(np.uint8), mode="RGB")


def fetch_xyz_basemap(
    bounds_3857: Tuple[float, float, float, float],
    zoom: float,
    width_px: int,
    height_px: int,
    theme: str = "light",
    provider: str = "esri",
    carto_key: Optional[str] = None,
    workers: int = 4,
) -> Image.Image:
    """
    Fetch and stitch a light or dark Web Mercator road basemap covering `bounds_3857`.
    Providers:
      - 'esri' : Keyless Esri Light/Dark Gray Canvas + Reference road/label overlay (default)
      - 'osm'  : Keyless OpenStreetMap tiles restyled to light or dark monochrome
      - 'carto': CARTO Positron / Dark Matter (requires free `--carto-key` since Sept 2026)
      - 'none' : Solid light or dark background canvas (pair with `--roads-gpkg` for offline use)
    """
    bg_rgb = (244, 246, 248) if theme == "light" else (26, 30, 36)
    if provider == "none":
        return Image.new("RGB", (width_px, height_px), bg_rgb)

    to_4326 = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)
    west, south = to_4326.transform(bounds_3857[0], bounds_3857[1])
    east, north = to_4326.transform(bounds_3857[2], bounds_3857[3])

    # Build ordered provider chain
    chain: List[Tuple[str, int, List[str]]] = []

    if provider == "carto":
        if not carto_key:
            print(
                "Warning: '--tile-provider carto' selected without --carto-key (or CARTO_API_KEY). "
                "Switching to keyless 'esri' basemap to avoid 'API Key Required' watermarks."
            )
        else:
            style = "light_all" if theme == "light" else "dark_all"
            z_c = max(1, min(19, int(round(zoom))))
            chain.append(
                (
                    "carto",
                    z_c,
                    [f"https://{{s}}.basemaps.cartocdn.com/{style}/{z_c}/{{x}}/{{y}}.png?key={carto_key}"],
                )
            )

    if provider in ("esri", "carto"):
        # Cap Esri Gray Canvas fetch at native zoom 16 so rural areas avoid missing-tile placeholders
        z_e = max(1, min(16, int(round(zoom))))
        if theme == "light":
            chain.append(
                (
                    "esri",
                    z_e,
                    [
                        f"https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z_e}/{{y}}/{{x}}",
                        f"https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Reference/MapServer/tile/{z_e}/{{y}}/{{x}}",
                    ],
                )
            )
        else:
            chain.append(
                (
                    "esri",
                    z_e,
                    [
                        f"https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z_e}/{{y}}/{{x}}",
                        f"https://services.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{z_e}/{{y}}/{{x}}",
                    ],
                )
            )

    # Keyless OpenStreetMap (either primary if --tile-provider osm, or fallback for Esri)
    z_o = max(1, min(19, int(round(zoom))))
    chain.append(("osm", z_o, [f"https://tile.openstreetmap.org/{z_o}/{{x}}/{{y}}.png"]))

    headers = {"User-Agent": "NOAA-OWP-FIM-Inundation-Animator/1.1 (Python/requests)"}
    subdomains = ("a", "b", "c", "d")

    for prov_name, z_int, url_templates in chain:
        n_tiles = 1 << z_int
        x0_f, y0_f = _lonlat_to_tile_xy_frac(west, north, z_int)
        x1_f, y1_f = _lonlat_to_tile_xy_frac(east, south, z_int)

        tx_min, tx_max = int(math.floor(x0_f)), int(math.floor(x1_f))
        ty_min = max(0, int(math.floor(y0_f)))
        ty_max = min(n_tiles - 1, int(math.floor(y1_f)))

        coords = [(tx, ty) for ty in range(ty_min, ty_max + 1) for tx in range(tx_min, tx_max + 1)]
        mosaic_w = (tx_max - tx_min + 1) * 256
        mosaic_h = (ty_max - ty_min + 1) * 256
        mosaic = Image.new("RGBA", (mosaic_w, mosaic_h), (*bg_rgb, 255))
        success_count = 0

        # Respect OSM's 2-connection tile usage policy
        max_threads = min(2, max(1, workers)) if prov_name == "osm" else max(1, workers)

        with requests.Session() as session:
            session.headers.update(headers)

            def _fetch_one(coord: Tuple[int, int]) -> Tuple[int, int, Optional[Image.Image]]:
                tx, ty = coord
                tx_wrap = tx % n_tiles
                s = subdomains[(tx_wrap + ty) % len(subdomains)]
                tile_rgba: Optional[Image.Image] = None

                for tmpl in url_templates:
                    url = tmpl.format(s=s, x=tx_wrap, y=ty)
                    try:
                        resp = session.get(url, timeout=10)
                        if resp.status_code == 200 and resp.content:
                            layer = Image.open(io.BytesIO(resp.content)).convert("RGBA")
                            tile_rgba = (
                                layer if tile_rgba is None else Image.alpha_composite(tile_rgba, layer)
                            )
                    except Exception:
                        continue
                return tx, ty, tile_rgba

            with ThreadPoolExecutor(max_workers=max_threads) as pool:
                for tx, ty, tile_img in pool.map(_fetch_one, coords):
                    if tile_img is not None:
                        px = (tx - tx_min) * 256
                        py = (ty - ty_min) * 256
                        mosaic.alpha_composite(tile_img, (px, py))
                        success_count += 1

        if success_count > 0:
            crop_left = (x0_f - tx_min) * 256.0
            crop_top = (y0_f - ty_min) * 256.0
            crop_right = (x1_f - tx_min) * 256.0
            crop_bottom = (y1_f - ty_min) * 256.0

            cropped = mosaic.crop(
                (
                    int(round(crop_left)),
                    int(round(crop_top)),
                    max(int(round(crop_left)) + 1, int(round(crop_right))),
                    max(int(round(crop_top)) + 1, int(round(crop_bottom))),
                )
            ).convert("RGB")

            if cropped.size != (width_px, height_px):
                cropped = cropped.resize((width_px, height_px), Image.Resampling.BILINEAR)

            if prov_name == "osm":
                cropped = _restyle_osm_to_monochrome(cropped, theme)

            print(f"Basemap loaded via '{prov_name}' provider (tile zoom {z_int}, {success_count} tiles).")
            return cropped

    print("Warning: Basemap tile servers unreachable; falling back to solid canvas.")
    return Image.new("RGB", (width_px, height_px), bg_rgb)


def burn_local_roads_gpkg(
    basemap_rgb: Image.Image,
    roads_gpkg: Path,
    bounds_3857: Tuple[float, float, float, float],
    dst_transform: Affine,
    theme: str,
) -> Image.Image:
    """Optional offline/supplemental road overlay from a local OSM roads GeoPackage."""
    import geopandas as gpd

    gpd.options.io_engine = "pyogrio"
    sample = gpd.read_file(roads_gpkg, rows=1)
    src_crs = sample.crs or CRS.from_epsg(4326)
    bbox_src = transform_bounds("EPSG:3857", src_crs, *bounds_3857, densify_pts=21)

    roads_gdf = gpd.read_file(roads_gpkg, bbox=bbox_src)
    if roads_gdf.empty:
        return basemap_rgb

    if roads_gdf.crs and roads_gdf.crs != CRS.from_epsg(3857):
        roads_gdf = roads_gdf.to_crs("EPSG:3857")

    w, h = basemap_rgb.size
    arr = np.array(basemap_rgb, dtype=np.uint8)

    # Differentiate major highways vs local streets when an OSM 'highway' column is present
    major_types = {"motorway", "trunk", "primary", "secondary", "motorway_link", "trunk_link", "primary_link"}
    if "highway" in roads_gdf.columns:
        is_major = roads_gdf["highway"].astype(str).isin(major_types)
        minor_geoms = [g for g in roads_gdf.loc[~is_major].geometry if g is not None and not g.is_empty]
        major_geoms = [g for g in roads_gdf.loc[is_major].geometry if g is not None and not g.is_empty]
    else:
        minor_geoms = [g for g in roads_gdf.geometry if g is not None and not g.is_empty]
        major_geoms = []

    minor_col = np.array([175, 182, 192] if theme == "light" else [76, 84, 96], dtype=np.uint8)
    major_col = np.array([130, 138, 150] if theme == "light" else [118, 128, 144], dtype=np.uint8)

    if minor_geoms:
        m_mask = rasterize(
            ((g, 1) for g in minor_geoms),
            out_shape=(h, w),
            transform=dst_transform,
            fill=0,
            all_touched=True,
            dtype="uint8",
        )
        arr[m_mask > 0] = minor_col

    if major_geoms:
        # Slight buffer in meters (~1.5 px) so major highways read clearly
        px_m = abs(dst_transform.a)
        maj_mask = rasterize(
            ((g.buffer(px_m * 0.8), 1) for g in major_geoms),
            out_shape=(h, w),
            transform=dst_transform,
            fill=0,
            all_touched=True,
            dtype="uint8",
        )
        arr[maj_mask > 0] = major_col

    return Image.fromarray(arr, mode="RGB")


# ------------------------------------------------------------------------------
# Windowed Zarr & Filtered Parquet Loaders
# ------------------------------------------------------------------------------
def load_zarr_viewport_window(
    zarr_path: Path, bounds_3857: Tuple[float, float, float, float]
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, Affine, CRS, float]:
    """
    Clip the Zarr store strictly to the visualization window and load ONLY
    occupied slot depth `[:k_win]` within that bounding box.
    """
    root = zarr.open_group(str(zarr_path), mode="r")
    attrs = dict(root.attrs)

    height = int(attrs["height"])
    width = int(attrs["width"])
    chunk_size = int(attrs["chunk_size"])
    zarr_transform = Affine(*attrs["transform"])
    zarr_crs = CRS.from_wkt(attrs["crs_wkt"])

    zarr_left = zarr_transform.c
    zarr_top = zarr_transform.f
    zarr_right = zarr_left + width * zarr_transform.a
    zarr_bottom = zarr_top + height * zarr_transform.e

    vp_xmin, vp_ymin, vp_xmax, vp_ymax = transform_bounds("EPSG:3857", zarr_crs, *bounds_3857, densify_pts=21)

    if vp_xmax <= zarr_left or vp_xmin >= zarr_right or vp_ymax <= zarr_bottom or vp_ymin >= zarr_top:
        z_lon_min, z_lat_min, z_lon_max, z_lat_max = transform_bounds(
            zarr_crs, "EPSG:4326", zarr_left, zarr_bottom, zarr_right, zarr_top, densify_pts=21
        )
        c_lat = 0.5 * (z_lat_min + z_lat_max)
        c_lon = 0.5 * (z_lon_min + z_lon_max)
        raise ValueError(
            f"Requested lat/lon viewport lies outside Zarr store '{zarr_path.name}'.\n"
            f"  Zarr lat range : [{z_lat_min:.4f}, {z_lat_max:.4f}]\n"
            f"  Zarr lon range : [{z_lon_min:.4f}, {z_lon_max:.4f}]\n"
            f"  Suggested center: --lat {c_lat:.4f} --lon {c_lon:.4f}"
        )

    inv_tf = ~zarr_transform
    col_a, row_a = inv_tf * (vp_xmin, vp_ymax)
    col_b, row_b = inv_tf * (vp_xmax, vp_ymin)

    c0 = max(0, int(math.floor(min(col_a, col_b))) - 2)
    c1 = min(width, int(math.ceil(max(col_a, col_b))) + 2)
    r0 = max(0, int(math.floor(min(row_a, row_b))) - 2)
    r1 = min(height, int(math.ceil(max(row_a, row_b))) + 2)

    win_transform = zarr_transform * Affine.translation(c0, r0)
    pixel_area_m2 = abs(zarr_transform.a * zarr_transform.e)
    lut_fids = root["feature_ids"][:]

    ty0, ty1 = r0 // chunk_size, (r1 - 1) // chunk_size
    tx0, tx1 = c0 // chunk_size, (c1 - 1) // chunk_size

    tile_has_data = root["tile_has_data"][ty0 : ty1 + 1, tx0 : tx1 + 1]
    if not np.any(tile_has_data):
        empty_idx = np.zeros((1, r1 - r0, c1 - c0), dtype=np.uint16)
        empty_q = np.full((1, r1 - r0, c1 - c0), np.inf, dtype=np.float32)
        return empty_q, empty_idx, lut_fids, win_transform, zarr_crs, pixel_area_m2

    if "tile_max_slots" in root:
        k_win = int(np.max(root["tile_max_slots"][ty0 : ty1 + 1, tx0 : tx1 + 1]))
    else:
        k_win = int(root["feature_idx"].shape[0])

    k_win = max(1, k_win)
    q_win = root["q_thresh"][:k_win, r0:r1, c0:c1]
    idx_win = root["feature_idx"][:k_win, r0:r1, c0:c1]

    n_chunks_win = (ty1 - ty0 + 1) * (tx1 - tx0 + 1)
    n_active_win = int(np.count_nonzero(tile_has_data))
    print(
        f"Zarr window: {r1 - r0}x{c1 - c0} px | "
        f"Active chunks in view: {n_active_win}/{n_chunks_win} | Max slots in view: {k_win}"
    )
    return q_win, idx_win, lut_fids, win_transform, zarr_crs, pixel_area_m2


def parse_product_badge(product_str: str) -> Tuple[str, str, str]:
    """
    Parse NWM Parquet `Product` category into `(mode_tag, step_code, rel_hours)`.
    """
    p = str(product_str).strip()
    m_tm = re.search(r"tm(\d+)", p, flags=re.IGNORECASE)
    if m_tm:
        hrs = int(m_tm.group(1))
        code = f"tm{hrs:02d}"
        rel = "0 hr" if hrs == 0 else f"-{hrs} hr"
        return "AnA", code, rel

    m_f = re.search(r"f(\d+)", p, flags=re.IGNORECASE)
    if m_f:
        hrs = int(m_f.group(1))
        code = f"f{hrs:02d}" if hrs < 100 else f"f{hrs:03d}"
        rel = f"+{hrs} hr"
        return "FORECAST", code, rel

    is_ana = "ana" in p.lower() or "assim" in p.lower()
    return ("AnA" if is_ana else "FORECAST"), p, ""


def load_window_forecast_timeseries(
    parquet_path: Path, lut_fids: np.ndarray, window_local_fidxs: np.ndarray
) -> Tuple[List[dict], np.ndarray]:
    """
    Read ONLY `feature_id`s visible inside the viewport window via PyArrow pushdown.
    """
    window_fids = [int(lut_fids[i]) for i in window_local_fidxs if i > 0]
    read_cols = ["feature_id", "Valid_Time", "Streamflow_cms", "Product", "Cycle"]

    if window_fids:
        df = pd.read_parquet(
            parquet_path, columns=read_cols, filters=[("feature_id", "in", window_fids)], engine="pyarrow"
        )
    else:
        df = pd.DataFrame(columns=read_cols)

    if df.empty:
        meta_df = pd.read_parquet(
            parquet_path, columns=["Valid_Time", "Product", "Cycle"], engine="pyarrow"
        ).drop_duplicates()
        meta_df["Valid_Time"] = pd.to_datetime(meta_df["Valid_Time"])
        meta_df["is_fcst"] = ~meta_df["Product"].astype(str).str.contains("tm", case=False)
        meta_df = meta_df.sort_values(["Valid_Time", "is_fcst"]).reset_index(drop=True)

        steps_meta = []
        for row in meta_df.itertuples(index=False):
            mode_tag, code, rel = parse_product_badge(row.Product)
            steps_meta.append(
                {
                    "valid_time": row.Valid_Time,
                    "product_raw": str(row.Product),
                    "cycle": str(row.Cycle),
                    "mode_tag": mode_tag,
                    "step_code": code,
                    "rel_hours": rel,
                }
            )
        lut_matrix = np.full((len(steps_meta), len(lut_fids)), -1.0, dtype=np.float32)
        return steps_meta, lut_matrix

    df["Valid_Time"] = pd.to_datetime(df["Valid_Time"])
    df["Product_str"] = df["Product"].astype(str)
    df["Cycle_str"] = df["Cycle"].astype(str)

    step_df = (
        df[["Valid_Time", "Product_str", "Cycle_str"]]
        .drop_duplicates()
        .assign(is_fcst=lambda x: ~x["Product_str"].str.contains("tm", case=False))
        .sort_values(["Valid_Time", "is_fcst"])
        .reset_index(drop=True)
    )

    n_steps = len(step_df)
    lut_matrix = np.full((n_steps, len(lut_fids)), -1.0, dtype=np.float32)

    valid_lut = lut_fids[1:]
    fids_np = df["feature_id"].to_numpy(dtype=np.int64)
    pos = np.searchsorted(valid_lut, fids_np)
    pos_clip = np.clip(pos, 0, max(0, len(valid_lut) - 1))
    local_idx = np.where(valid_lut[pos_clip] == fids_np, pos_clip + 1, 0)

    step_keys = list(zip(step_df["Valid_Time"], step_df["Product_str"]))
    step_to_row: Dict[Tuple[pd.Timestamp, str], int] = {k: i for i, k in enumerate(step_keys)}
    row_step_idx = np.array(
        [step_to_row[(vt, pr)] for vt, pr in zip(df["Valid_Time"], df["Product_str"])], dtype=np.int32
    )

    q_np = df["Streamflow_cms"].to_numpy(dtype=np.float32)
    valid_rows = (local_idx > 0) & np.isfinite(q_np) & (q_np >= 1e-4)
    lut_matrix[row_step_idx[valid_rows], local_idx[valid_rows]] = q_np[valid_rows]

    steps_meta = []
    for row in step_df.itertuples(index=False):
        mode_tag, code, rel = parse_product_badge(row.Product_str)
        steps_meta.append(
            {
                "valid_time": row.Valid_Time,
                "product_raw": row.Product_str,
                "cycle": row.Cycle_str,
                "mode_tag": mode_tag,
                "step_code": code,
                "rel_hours": rel,
            }
        )

    print(
        f"Loaded Parquet subset: {len(window_fids)} local reaches x {n_steps} timesteps "
        f"({len(df):,} rows read via PyArrow filter)"
    )
    return steps_meta, lut_matrix


# ------------------------------------------------------------------------------
# Frame Rendering, HUD Overlay & GIF Encoding
# ------------------------------------------------------------------------------
def _load_font(size: int, bold: bool = False) -> ImageFont.ImageFont:
    candidates = (
        [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
        ]
        if bold
        else [
            "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
        ]
    )
    # Check matplotlib's bundled DejaVu fonts (installed via seaborn/ipympl)
    try:
        import matplotlib

        mpl_ttf = Path(matplotlib.get_data_path()) / "fonts" / "ttf"
        candidates.append(str(mpl_ttf / ("DejaVuSans-Bold.ttf" if bold else "DejaVuSans.ttf")))
    except Exception:
        pass

    for path in candidates:
        if Path(path).exists():
            return ImageFont.truetype(path, size=size)
    return ImageFont.load_default(size=size)


def draw_frame_hud(
    frame_rgb: Image.Image,
    meta: dict,
    step_idx: int,
    total_steps: int,
    wet_area_km2: float,
    ground_res_m: float,
    theme: str,
) -> Image.Image:
    """Draw timestamp, AnA vs. Forecast pill badge, wet area, timeline bar, and scale bar."""
    img = frame_rgb.convert("RGBA")
    overlay = Image.new("RGBA", img.size, (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    w, h = img.size

    # Slightly larger HUD typography + ASCII superscript font
    f_title = _load_font(21, bold=True)
    f_badge = _load_font(16, bold=True)
    f_sub = _load_font(16, bold=False)
    f_tiny = _load_font(13, bold=False)
    f_sup = _load_font(11, bold=False)

    is_dark = theme == "dark"
    panel_fill = (18, 22, 28, 222) if is_dark else (255, 255, 255, 232)
    panel_border = (70, 80, 96, 255) if is_dark else (195, 204, 214, 255)
    text_main = (245, 247, 250, 255) if is_dark else (20, 26, 34, 255)
    text_muted = (172, 182, 196, 255) if is_dark else (90, 102, 118, 255)

    # Prepare pure-ASCII HUD strings
    vt_str = meta["valid_time"].strftime("%Y-%m-%d  %H:%M UTC")
    title_text = f"Valid: {vt_str}"

    is_ana = meta["mode_tag"] == "AnA"
    badge_bg = (14, 116, 144, 255) if is_ana else (29, 78, 216, 255)
    rel_part = f" ({meta['rel_hours']})" if meta["rel_hours"] else ""
    badge_text = f"{meta['mode_tag']}  |  {meta['step_code']}{rel_part}"

    area_str = f"Wet Area: {wet_area_km2:,.2f} km"
    cycle_str = f"Cycle: {meta['cycle']}   [{step_idx + 1}/{total_steps}]"

    # Measure text widths so the card scales cleanly with the larger fonts
    title_b = draw.textbbox((0, 0), title_text, font=f_title)
    tb = draw.textbbox((0, 0), badge_text, font=f_badge)
    area_b = draw.textbbox((0, 0), area_str, font=f_sub)
    sup_b = draw.textbbox((0, 0), "2", font=f_sup)
    cycle_b = draw.textbbox((0, 0), cycle_str, font=f_tiny)

    bw = (tb[2] - tb[0]) + 20
    bh = 28
    line1_w = title_b[2] - title_b[0]
    line2_w = bw + 14 + (area_b[2] - area_b[0]) + (sup_b[2] - sup_b[0]) + 2
    line3_w = (cycle_b[2] - cycle_b[0]) + 140

    pad = 14
    card_w = min(w - 2 * pad, max(480, max(line1_w, line2_w, line3_w) + 28))
    card_h = 112
    x0, y0 = pad, pad
    x1, y1 = x0 + card_w, y0 + card_h

    draw.rounded_rectangle([x0, y0, x1, y1], radius=8, fill=panel_fill, outline=panel_border, width=1)

    # Line 1: Valid Date/Time
    draw.text((x0 + 14, y0 + 10), title_text, fill=text_main, font=f_title)

    # Line 2: AnA/Forecast Pill + Wet Area (with pure-ASCII superscript "2")
    bx0, by0 = x0 + 14, y0 + 44
    draw.rounded_rectangle([bx0, by0, bx0 + bw, by0 + bh], radius=5, fill=badge_bg)
    draw.text((bx0 + 10, by0 + 5), badge_text, fill=(255, 255, 255, 255), font=f_badge)

    ax0, ay0 = bx0 + bw + 14, by0 + 5
    draw.text((ax0, ay0), area_str, fill=text_main, font=f_sub)
    area_end_x = draw.textbbox((ax0, ay0), area_str, font=f_sub)[2]
    draw.text((area_end_x + 1, ay0), "2", fill=text_main, font=f_sup)

    # Line 3: Cycle + Progress Bar
    cx0, cy0 = x0 + 14, y0 + 82
    draw.text((cx0, cy0), cycle_str, fill=text_muted, font=f_tiny)
    cycle_end_x = draw.textbbox((cx0, cy0), cycle_str, font=f_tiny)[2]

    bar_x0, bar_x1 = cycle_end_x + 16, x1 - 14
    bar_y0, bar_y1 = y0 + 87, y0 + 96
    if bar_x1 > bar_x0 + 30:
        track_col = (55, 65, 81, 255) if is_dark else (220, 226, 234, 255)
        draw.rounded_rectangle([bar_x0, bar_y0, bar_x1, bar_y1], radius=3, fill=track_col)
        prog = (step_idx + 1) / max(1, total_steps)
        fill_x1 = max(bar_x0 + 6, int(round(bar_x0 + prog * (bar_x1 - bar_x0))))
        draw.rounded_rectangle([bar_x0, bar_y0, fill_x1, bar_y1], radius=3, fill=badge_bg)

    # Bottom-left scale bar
    target_px = 110.0
    target_m = target_px * ground_res_m
    nice_steps_m = [50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000]
    bar_m = min(nice_steps_m, key=lambda m: abs(m - target_m))
    bar_px = int(round(bar_m / ground_res_m))
    scale_label = f"{bar_m // 1000} km" if bar_m >= 1000 else f"{bar_m} m"

    sx0, sy1 = pad, h - pad
    sy0 = sy1 - 30
    draw.rounded_rectangle(
        [sx0, sy0, sx0 + bar_px + 22, sy1], radius=5, fill=panel_fill, outline=panel_border, width=1
    )
    line_y = sy1 - 7
    draw.line([(sx0 + 11, line_y), (sx0 + 11 + bar_px, line_y)], fill=text_main, width=2)
    draw.line([(sx0 + 11, line_y - 4), (sx0 + 11, line_y)], fill=text_main, width=2)
    draw.line([(sx0 + 11 + bar_px, line_y - 4), (sx0 + 11 + bar_px, line_y)], fill=text_main, width=2)
    draw.text((sx0 + 12, sy0 + 3), scale_label, fill=text_main, font=f_tiny)

    return Image.alpha_composite(img, overlay).convert("RGB")


def build_shared_gif_palette(sample_frame: Image.Image) -> Image.Image:
    """Build a shared 256-color master palette seeded with basemap, water, and HUD colors."""
    strip = sample_frame.copy()
    draw = ImageDraw.Draw(strip)
    swatches = [(18, 118, 245), (56, 189, 248), (14, 116, 144), (29, 78, 216), (255, 255, 255), (18, 22, 28)]
    for i, col in enumerate(swatches):
        draw.rectangle([i * 4, 0, i * 4 + 3, 3], fill=col)
    return strip.quantize(colors=256, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE)


# ------------------------------------------------------------------------------
# Main Animation Pipeline
# ------------------------------------------------------------------------------
def generate_inundation_gif(
    zarr_path: Path,
    parquet_path: Path,
    output_gif_path: Path,
    lat: float,
    lon: float,
    zoom: float = 13.0,
    width_px: int = 800,
    height_px: int = 800,
    frame_duration_s: float = 0.5,
    total_duration_s: Optional[float] = None,
    end_pause_s: float = 1.5,
    theme: str = "light",
    tile_provider: str = "esri",
    carto_key: Optional[str] = None,
    flood_opacity: float = 0.72,
    roads_gpkg: Optional[Path] = None,
    workers: int = 4,
) -> None:
    t0 = time.perf_counter()

    bounds_3857, dst_transform, ground_res_m = compute_viewport_3857(lat, lon, zoom, width_px, height_px)
    print(
        f"Viewport center: ({lat:.5f}, {lon:.5f}) | Zoom: {zoom} "
        f"({ground_res_m:.1f} m/px) | Canvas: {width_px}x{height_px} px | "
        f"Theme: {theme} | Provider: {tile_provider}"
    )

    basemap_rgb = fetch_xyz_basemap(
        bounds_3857=bounds_3857,
        zoom=zoom,
        width_px=width_px,
        height_px=height_px,
        theme=theme,
        provider=tile_provider,
        carto_key=carto_key,
        workers=workers,
    )
    if roads_gpkg is not None:
        basemap_rgb = burn_local_roads_gpkg(basemap_rgb, roads_gpkg, bounds_3857, dst_transform, theme)
    basemap_np = np.array(basemap_rgb, dtype=np.float32)

    q_win, idx_win, lut_fids, win_transform, zarr_crs, pixel_area_m2 = load_zarr_viewport_window(
        zarr_path, bounds_3857
    )
    window_local_fidxs = np.unique(idx_win[idx_win > 0])

    steps_meta, lut_matrix = load_window_forecast_timeseries(parquet_path, lut_fids, window_local_fidxs)
    if not steps_meta:
        raise RuntimeError(f"No timesteps found in Parquet file: {parquet_path}")

    n_steps = len(steps_meta)
    if total_duration_s is not None and total_duration_s > 0:
        per_frame_ms = max(40, int(round((total_duration_s * 1000.0) / n_steps)))
    else:
        per_frame_ms = max(40, int(round(frame_duration_s * 1000.0)))
    final_frame_ms = max(per_frame_ms, int(round(end_pause_s * 1000.0)))

    water_rgb = (
        np.array([18.0, 118.0, 245.0], dtype=np.float32)
        if theme == "light"
        else np.array([56.0, 189.0, 248.0], dtype=np.float32)
    )
    edge_rgb = (
        np.array([8.0, 72.0, 175.0], dtype=np.float32)
        if theme == "light"
        else np.array([186.0, 230.0, 253.0], dtype=np.float32)
    )

    has_active_floodplain = window_local_fidxs.size > 0
    prev_local_flows: Optional[np.ndarray] = None
    cached_alpha = np.zeros((height_px, width_px), dtype=np.float32)
    cached_area_km2 = 0.0

    rgb_frames: List[Image.Image] = []
    peak_frame_idx = 0
    peak_area = -1.0

    for step_i, meta in enumerate(steps_meta):
        forecast_lut = lut_matrix[step_i]

        if has_active_floodplain:
            cur_local_flows = forecast_lut[window_local_fidxs]
            if prev_local_flows is None or not np.array_equal(cur_local_flows, prev_local_flows):
                wet_native = np.any(forecast_lut[idx_win] >= q_win, axis=0).astype(np.float32)
                cached_area_km2 = float(np.count_nonzero(wet_native)) * pixel_area_m2 * 1e-6

                warped_frac = np.zeros((height_px, width_px), dtype=np.float32)
                if cached_area_km2 > 0.0:
                    reproject(
                        source=wet_native,
                        destination=warped_frac,
                        src_transform=win_transform,
                        src_crs=zarr_crs,
                        dst_transform=dst_transform,
                        dst_crs="EPSG:3857",
                        resampling=Resampling.bilinear,
                        src_nodata=0.0,
                        dst_nodata=0.0,
                    )
                cached_alpha = np.clip(warped_frac, 0.0, 1.0)
                prev_local_flows = cur_local_flows.copy()

        if cached_area_km2 > peak_area:
            peak_area = cached_area_km2
            peak_frame_idx = step_i

        if cached_area_km2 > 0.0:
            a = (cached_alpha * flood_opacity)[..., np.newaxis]
            blended = basemap_np * (1.0 - a) + water_rgb * a

            rim = (cached_alpha > 0.12) & (cached_alpha < 0.75)
            if np.any(rim):
                blended[rim] = blended[rim] * 0.55 + edge_rgb * 0.45

            frame_img = Image.fromarray(np.clip(blended, 0, 255).astype(np.uint8), mode="RGB")
        else:
            frame_img = basemap_rgb.copy()

        annotated = draw_frame_hud(
            frame_rgb=frame_img,
            meta=meta,
            step_idx=step_i,
            total_steps=n_steps,
            wet_area_km2=cached_area_km2,
            ground_res_m=ground_res_m,
            theme=theme,
        )
        rgb_frames.append(annotated)

    master_palette = build_shared_gif_palette(rgb_frames[peak_frame_idx])
    pal_frames = [frm.quantize(palette=master_palette, dither=Image.Dither.NONE) for frm in rgb_frames]

    durations_ms = [per_frame_ms] * (n_steps - 1) + [final_frame_ms]
    output_gif_path = Path(output_gif_path)
    output_gif_path.parent.mkdir(parents=True, exist_ok=True)

    pal_frames[0].save(
        output_gif_path,
        save_all=True,
        append_images=pal_frames[1:],
        duration=durations_ms,
        loop=0,
        optimize=True,
    )

    elapsed = time.perf_counter() - t0
    size_mb = output_gif_path.stat().st_size / (1024.0 * 1024.0)
    print(
        f"Saved {n_steps}-frame GIF ({size_mb:.2f} MB) -> {output_gif_path} "
        f"in {elapsed:.2f}s ({per_frame_ms} ms/frame)"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create an hourly NWM flood inundation GIF animation from a HUC8 Q_thresh Zarr store."
    )
    parser.add_argument("-z", "--zarr", required=True, type=Path, help="Path to HUC8 Q_thresh .zarr store")
    parser.add_argument(
        "-p", "--parquet", required=True, type=Path, help="Path to NWM hourly forecast .parquet file"
    )
    parser.add_argument("-o", "--output-gif", required=True, type=Path, help="Output .gif file path")
    parser.add_argument(
        "--lat", required=True, type=float, help="Map center latitude (decimal degrees, WGS84)"
    )
    parser.add_argument(
        "--lon", required=True, type=float, help="Map center longitude (decimal degrees, WGS84)"
    )
    parser.add_argument(
        "--zoom",
        type=float,
        default=13.0,
        help="Web map zoom level (default: 13; ~12 = valley view, ~14 = town/reach, ~15-17 = bridge/neighborhood)",
    )
    parser.add_argument(
        "--frame-duration", type=float, default=0.5, help="Pause length per frame in seconds (default: 0.5)"
    )
    parser.add_argument(
        "--total-duration",
        type=float,
        default=None,
        help="Optional total GIF duration in seconds (overrides --frame-duration if set)",
    )
    parser.add_argument(
        "--end-pause",
        type=float,
        default=1.5,
        help="Pause length on the final frame before looping in seconds (default: 1.5)",
    )
    parser.add_argument(
        "--basemap",
        choices=["light", "dark"],
        default="light",
        help="Basemap color theme: 'light' (white/light-grey) or 'dark' (dark-grey) (default: light)",
    )
    parser.add_argument(
        "--tile-provider",
        choices=["esri", "osm", "carto", "none"],
        default="esri",
        help="Tile source: 'esri' (keyless Gray Canvas), 'osm' (keyless monochrome OSM), 'carto' (requires --carto-key), or 'none' (offline canvas)",
    )
    parser.add_argument(
        "--carto-key",
        type=str,
        default=os.getenv("CARTO_API_KEY"),
        help="Optional free CARTO Basemaps API key (or set CARTO_API_KEY env var) when using --tile-provider carto",
    )
    parser.add_argument("--width", type=int, default=1400, help="Output GIF width in pixels (default: 1400)")
    parser.add_argument(
        "--height", type=int, default=1000, help="Output GIF height in pixels (default: 1000)"
    )
    parser.add_argument(
        "--opacity",
        type=float,
        default=0.72,
        help="Flood fill opacity 0.0-1.0 so roads remain visible underneath (default: 0.72)",
    )
    parser.add_argument(
        "--roads-gpkg",
        type=Path,
        default=None,
        help="Optional local OSM roads GeoPackage (e.g. conus_osm_roads.gpkg) to burn onto the basemap",
    )
    parser.add_argument(
        "-w", "--workers", type=int, default=4, help="Threads for basemap tile fetch (default: 4)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        generate_inundation_gif(
            zarr_path=args.zarr,
            parquet_path=args.parquet,
            output_gif_path=args.output_gif,
            lat=args.lat,
            lon=args.lon,
            zoom=args.zoom,
            width_px=args.width,
            height_px=args.height,
            frame_duration_s=args.frame_duration,
            total_duration_s=args.total_duration,
            end_pause_s=args.end_pause,
            theme=args.basemap,
            tile_provider=args.tile_provider,
            carto_key=args.carto_key,
            flood_opacity=args.opacity,
            roads_gpkg=args.roads_gpkg,
            workers=args.workers,
        )
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
