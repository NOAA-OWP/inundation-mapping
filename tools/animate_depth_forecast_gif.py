#!/usr/bin/env python3
"""
Generate an animated GIF of hourly flood inundation depths over a target lat/lon
and zoom window using a pre-computed HUC8 REM+SRC Zarr store (build_huc_rem_zarr.py),
an NWM hourly forecast Parquet file (AnA lookback + Short-Range forecast), an
optional semi-transparent FEMA NFHL (100_year / 500_year) flood hazard underlay,
and optional dynamic road-impact highlighting (<0.5 ft dry grey, 0.5-1.5 ft
amber/yellow casing, >=1.5 ft red/coral glow) with anti-sliver safeguards.
"""

import argparse
import io
import math
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple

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
MM_TO_M = np.float32(0.001)
M_TO_FT = np.float32(3.2808399)
M_TO_MI = 0.000621371192
STAGE_DRY_SENTINEL = np.float32(-9999.0)

# Standard FEMA NFHL Web Symbology RGB values
FEMA_100YR_RGB = (0, 230, 255)
FEMA_500YR_RGB = (255, 128, 0)

# Road Impact Symbology RGB values
ROAD_SHALLOW_CORE_RGB = (255, 232, 42)  # Bright highway yellow center (0.5 - 1.5 ft)
ROAD_SHALLOW_CASE_RGB = (245, 145, 0)  # Rich amber casing
ROAD_SHALLOW_RIM_RGB = (92, 45, 0)  # Subtle dark bronze contrast keyline
ROAD_HAZARD_CORE_RGB = (255, 56, 56)  # High-contrast bright red-coral core (>= 1.5 ft)
ROAD_HAZARD_RIM_RGB = (190, 18, 36)  # Crisp crimson edge
ROAD_HAZARD_GLOW1_RGB = (255, 82, 71)  # Inner vibrant coral glow
ROAD_HAZARD_GLOW2_RGB = (255, 107, 94)  # Outer soft coral glow


@dataclass
class RoadImpactSampler:
    """Pre-computed station-point and native-pixel-run structures for fast road impact evaluation."""

    pt_to_run: np.ndarray  # (N_pts,) int32 mapping station point -> native pixel run
    pt_vr: np.ndarray  # (N_pts,) int32 viewport row
    pt_vc: np.ndarray  # (N_pts,) int32 viewport col
    pt_in_vp: np.ndarray  # (N_pts,) bool inside visible canvas
    pt_w_m: np.ndarray  # (N_pts,) float32 physical road meters represented by point
    run_zr: np.ndarray  # (N_runs,) int32 native Zarr window row
    run_zc: np.ndarray  # (N_runs,) int32 native Zarr window col
    run_chain: np.ndarray  # (N_runs,) int32 continuous polyline ID
    run_is_nick: np.ndarray  # (N_runs,) bool True when chord inside 10m pixel < min_pixel_chord_m
    total_road_m: float  # Total non-bridge road length (m) inside viewport


# ------------------------------------------------------------------------------
# Depth Colormaps (256-entry RGB float32 tables)
# ------------------------------------------------------------------------------
COLORMAP_STOPS: Dict[str, List[Tuple[float, Tuple[int, int, int]]]] = {
    "water": [
        (0.00, (125, 226, 255)),
        (0.20, (56, 189, 248)),
        (0.45, (18, 118, 245)),
        (0.72, (29, 58, 186)),
        (1.00, (49, 16, 104)),
    ],
    "hazard": [
        (0.00, (110, 231, 249)),
        (0.25, (37, 150, 243)),
        (0.50, (59, 68, 204)),
        (0.75, (147, 51, 234)),
        (1.00, (225, 29, 116)),
    ],
    "turbo": [
        (0.00, (48, 188, 237)),
        (0.25, (40, 229, 157)),
        (0.50, (214, 232, 53)),
        (0.75, (249, 132, 34)),
        (1.00, (186, 22, 28)),
    ],
}


def build_colormap_lut(name: str = "water", n: int = 256) -> np.ndarray:
    """Build a (256, 3) float32 RGB lookup table from normalized color stops."""
    stops = COLORMAP_STOPS[name]
    positions = np.array([s[0] for s in stops], dtype=np.float32)
    colors = np.array([s[1] for s in stops], dtype=np.float32)
    x = np.linspace(0.0, 1.0, n, dtype=np.float32)
    lut = np.stack([np.interp(x, positions, colors[:, c]) for c in range(3)], axis=-1)
    return lut.astype(np.float32)


def choose_nice_vmax(peak_depth_display: float, units: str) -> float:
    """Pick a clean, readable upper colorbar limit from the animation's peak depth."""
    default_max = 10.0 if units == "feet" else 3.0
    if not np.isfinite(peak_depth_display) or peak_depth_display <= 0.05:
        return default_max

    nice_candidates = (
        [1.0, 2.0, 3.0, 5.0, 8.0, 10.0, 15.0, 20.0, 25.0, 30.0, 40.0, 50.0, 75.0]
        if units == "feet"
        else [0.5, 1.0, 1.5, 2.0, 3.0, 4.0, 5.0, 7.5, 10.0, 15.0, 20.0, 25.0]
    )
    for cand in nice_candidates:
        if cand >= peak_depth_display * 0.98:
            return cand
    return float(math.ceil(peak_depth_display))


# ------------------------------------------------------------------------------
# Web Mercator Viewport, Basemap Tile, FEMA NFHL & Road Impact Helpers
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
    """Convert colorful OpenStreetMap RGB tiles into a neutral light or dark road basemap."""
    arr = np.asarray(img_rgb, dtype=np.float32)
    lum = 0.299 * arr[..., 0] + 0.587 * arr[..., 1] + 0.114 * arr[..., 2]

    if theme == "light":
        g = np.clip(252.0 - (255.0 - lum) * 0.62, 70.0, 252.0)
        out = np.stack([g * 0.99, g * 0.995, g], axis=-1)
    else:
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
    """Fetch and stitch a light or dark Web Mercator road basemap covering `bounds_3857`."""
    bg_rgb = (244, 246, 248) if theme == "light" else (26, 30, 36)
    if provider == "none":
        return Image.new("RGB", (width_px, height_px), bg_rgb)

    to_4326 = Transformer.from_crs("EPSG:3857", "EPSG:4326", always_xy=True)
    west, south = to_4326.transform(bounds_3857[0], bounds_3857[1])
    east, north = to_4326.transform(bounds_3857[2], bounds_3857[3])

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

    z_o = max(1, min(19, int(round(zoom))))
    chain.append(("osm", z_o, [f"https://tile.openstreetmap.org/{z_o}/{{x}}/{{y}}.png"]))

    headers = {"User-Agent": "NOAA-OWP-FIM-Depth-Animator/1.2 (Python/requests)"}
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


def _list_gpkg_layers(gpkg_path: Path) -> List[str]:
    """List layer names in a GeoPackage using pyogrio, geopandas, or fiona."""
    try:
        import pyogrio

        info = pyogrio.list_layers(gpkg_path)
        return [str(row[0]) for row in info]
    except Exception:
        pass

    try:
        import geopandas as gpd

        if hasattr(gpd, "list_layers"):
            ldf = gpd.list_layers(gpkg_path)
            return [str(n) for n in ldf["name"].tolist()]
    except Exception:
        pass

    import fiona

    return [str(n) for n in fiona.listlayers(str(gpkg_path))]


def _mask_perimeter_1px(mask: np.ndarray) -> np.ndarray:
    """Compute a 1-pixel inner boundary boolean mask using pure NumPy slicing."""
    eroded = np.zeros_like(mask, dtype=bool)
    eroded[1:-1, 1:-1] = (
        mask[1:-1, 1:-1] & mask[:-2, 1:-1] & mask[2:, 1:-1] & mask[1:-1, :-2] & mask[1:-1, 2:]
    )
    return mask & ~eroded


def _dilate_disk(mask: np.ndarray, radius: int) -> np.ndarray:
    """Fast 2D boolean disk dilation of `radius` pixels using pure NumPy slice shifts."""
    if radius <= 0 or not np.any(mask):
        return mask.copy()
    h, w = mask.shape
    out = np.zeros((h, w), dtype=bool)
    r2 = radius * radius
    for dy in range(-radius, radius + 1):
        y_src0 = max(0, -dy)
        y_src1 = h - max(0, dy)
        y_dst0 = max(0, dy)
        y_dst1 = h - max(0, -dy)
        if y_src1 <= y_src0:
            continue
        for dx in range(-radius, radius + 1):
            if dy * dy + dx * dx > r2:
                continue
            x_src0 = max(0, -dx)
            x_src1 = w - max(0, dx)
            x_dst0 = max(0, dx)
            x_dst1 = w - max(0, -dx)
            if x_src1 <= x_src0:
                continue
            out[y_dst0:y_dst1, x_dst0:x_dst1] |= mask[y_src0:y_src1, x_src0:x_src1]
    return out


def _label_8connected_bool(mask: np.ndarray) -> Tuple[np.ndarray, int]:
    """Label 8-connected True pixels in a 2D boolean mask (uses scipy if available, fast BFS fallback)."""
    if not np.any(mask):
        return np.zeros(mask.shape, dtype=np.int32), 0
    try:
        from scipy.ndimage import label as ndi_label

        return ndi_label(mask, structure=np.ones((3, 3), dtype=np.int8))
    except ImportError:
        pass

    h, w = mask.shape
    labels = np.zeros((h, w), dtype=np.int32)
    ys, xs = np.nonzero(mask)
    cur_label = 0
    for y0, x0 in zip(ys.tolist(), xs.tolist()):
        if labels[y0, x0] != 0:
            continue
        cur_label += 1
        labels[y0, x0] = cur_label
        stack = [(y0, x0)]
        while stack:
            cy, cx = stack.pop()
            y_min = 0 if cy == 0 else cy - 1
            y_max = h - 1 if cy == h - 1 else cy + 1
            x_min = 0 if cx == 0 else cx - 1
            x_max = w - 1 if cx == w - 1 else cx + 1
            for ny in range(y_min, y_max + 1):
                for nx in range(x_min, x_max + 1):
                    if mask[ny, nx] and labels[ny, nx] == 0:
                        labels[ny, nx] = cur_label
                        stack.append((ny, nx))
    return labels, cur_label


def _iter_linestring_parts(geom) -> Iterator:
    """Yield 2D-compatible LineString parts from LineString, MultiLineString, or GeometryCollection."""
    if geom is None or geom.is_empty:
        return
    gtype = geom.geom_type
    if gtype == "LineString":
        if len(geom.coords) >= 2:
            yield geom
    elif gtype in ("MultiLineString", "GeometryCollection"):
        for sub in geom.geoms:
            yield from _iter_linestring_parts(sub)


def _is_truthy_osm_structure_tag(series: pd.Series) -> pd.Series:
    """Identify rows tagged as OSM bridges or tunnels (e.g., bridge='yes', 'viaduct', '1')."""
    negatives = {"", "no", "false", "0", "none", "nan", "null"}
    norm = series.fillna("").astype(str).str.strip().str.lower()
    return ~norm.isin(negatives)


def prepare_roads_basemap_and_sampler(
    basemap_rgb: Image.Image,
    roads_parquet: Path,
    bounds_3857: Tuple[float, float, float, float],
    dst_transform: Affine,
    win_transform: Affine,
    zarr_crs: CRS,
    win_shape: Tuple[int, int],
    ground_res_m: float,
    theme: str,
    min_pixel_chord_m: float = 4.0,
) -> Tuple[Image.Image, Optional[RoadImpactSampler]]:
    import json

    import geopandas as gpd
    import pyarrow.parquet as pq
    from shapely.geometry import LineString
    from shapely.ops import linemerge, unary_union

    roads_parquet = Path(roads_parquet)
    if not roads_parquet.exists():
        print(f"Warning: Roads Parquet file not found at '{roads_parquet}'; skipping roads layer.")
        return basemap_rgb, None

    pad_3857 = (bounds_3857[0] - 60.0, bounds_3857[1] - 60.0, bounds_3857[2] + 60.0, bounds_3857[3] + 60.0)

    try:
        schema = pq.read_schema(roads_parquet)
        raw_meta = schema.metadata or {}
        geo_meta = json.loads(raw_meta[b"geo"].decode("utf-8")) if b"geo" in raw_meta else None

        if geo_meta is not None:
            geom_col = geo_meta.get("primary_column", "geometry")
            col_meta = geo_meta.get("columns", {}).get(geom_col, {})
            crs_info = col_meta.get("crs")
            src_crs = CRS.from_user_input(crs_info) if crs_info else CRS.from_epsg(4326)
            has_covering_bbox = "covering" in col_meta
        else:
            geom_col = "geometry" if "geometry" in schema.names else "geom"
            src_crs = CRS.from_epsg(4326)
            has_covering_bbox = False

        # Project only geometry + road class/structure columns needed for styling & bridge exclusion
        wanted_attrs = {"highway", "fclass", "bridge", "tunnel"}
        use_cols = [geom_col] + [c for c in schema.names if c != geom_col and c.lower() in wanted_attrs]
        bbox_src = transform_bounds("EPSG:3857", src_crs, *pad_3857, densify_pts=21)

        if geo_meta is not None:
            roads_gdf = None
            if has_covering_bbox:
                try:
                    roads_gdf = gpd.read_parquet(roads_parquet, columns=use_cols, bbox=bbox_src)
                except ValueError:
                    roads_gdf = None
            if roads_gdf is None:
                roads_gdf = gpd.read_parquet(roads_parquet, columns=use_cols)
                if roads_gdf.crs and roads_gdf.crs != src_crs:
                    bbox_src = transform_bounds("EPSG:3857", roads_gdf.crs, *pad_3857, densify_pts=21)
                roads_gdf = roads_gdf.cx[bbox_src[0] : bbox_src[2], bbox_src[1] : bbox_src[3]]
        else:
            # Fallback for plain Parquet files storing WKB bytes or WKT strings
            df = pd.read_parquet(roads_parquet, columns=use_cols)
            non_null = df[geom_col].dropna()
            if df.empty or non_null.empty:
                roads_gdf = gpd.GeoDataFrame(df, geometry=[], crs=src_crs)
            else:
                sample_val = non_null.iloc[0]
                if isinstance(sample_val, (bytes, bytearray, memoryview)):
                    geoms = gpd.GeoSeries.from_wkb(df[geom_col], crs=src_crs)
                else:
                    geoms = gpd.GeoSeries.from_wkt(df[geom_col].astype(str), crs=src_crs)
                roads_gdf = gpd.GeoDataFrame(df.drop(columns=[geom_col]), geometry=geoms, crs=src_crs)
                roads_gdf = roads_gdf.cx[bbox_src[0] : bbox_src[2], bbox_src[1] : bbox_src[3]]
    except Exception as exc:
        print(f"Warning: Failed reading roads Parquet '{roads_parquet}': {exc}")
        return basemap_rgb, None

    if roads_gdf.empty:
        print(f"Roads Parquet '{roads_parquet.name}' loaded, but 0 road segments intersect viewport.")
        return basemap_rgb, None

    if roads_gdf.crs is None:
        roads_gdf = roads_gdf.set_crs("EPSG:4326")

    # 1. Render muted grey dry roads onto basemap (including bridges so road network looks complete)
    roads_3857 = roads_gdf.to_crs("EPSG:3857") if roads_gdf.crs != CRS.from_epsg(3857) else roads_gdf
    vp_w, vp_h = basemap_rgb.size
    arr = np.array(basemap_rgb, dtype=np.uint8)

    col_lookup = {c.lower(): c for c in roads_3857.columns}
    hw_col = col_lookup.get("highway") or col_lookup.get("fclass")
    major_types = {"motorway", "trunk", "primary", "secondary", "motorway_link", "trunk_link", "primary_link"}

    if hw_col is not None:
        is_major = roads_3857[hw_col].astype(str).str.lower().isin(major_types)
        minor_geoms = [g for g in roads_3857.loc[~is_major].geometry if g is not None and not g.is_empty]
        major_geoms = [g for g in roads_3857.loc[is_major].geometry if g is not None and not g.is_empty]
    else:
        minor_geoms = [g for g in roads_3857.geometry if g is not None and not g.is_empty]
        major_geoms = []

    minor_col = np.array([175, 182, 192] if theme == "light" else [76, 84, 96], dtype=np.uint8)
    major_col = np.array([136, 144, 156] if theme == "light" else [114, 124, 140], dtype=np.uint8)

    if minor_geoms:
        m_mask = rasterize(
            ((g, 1) for g in minor_geoms),
            out_shape=(vp_h, vp_w),
            transform=dst_transform,
            fill=0,
            all_touched=False,
            dtype="uint8",
        )
        arr[m_mask > 0] = minor_col

    if major_geoms:
        maj_center = rasterize(
            ((g, 1) for g in major_geoms),
            out_shape=(vp_h, vp_w),
            transform=dst_transform,
            fill=0,
            all_touched=False,
            dtype="uint8",
        )
        maj_mask = _dilate_disk(maj_center > 0, radius=1 if ground_res_m < 12.0 else 0)
        arr[maj_mask] = major_col

    basemap_with_roads = Image.fromarray(arr, mode="RGB")

    # 2. Exclude bridge & tunnel features from flood-impact highlighting
    impact_df = roads_gdf
    excluded_structures = 0
    for struct_key in ("bridge", "tunnel"):
        actual_col = col_lookup.get(struct_key)
        if actual_col is not None:
            is_struct = _is_truthy_osm_structure_tag(impact_df[actual_col])
            n_drop = int(np.count_nonzero(is_struct))
            if n_drop > 0:
                impact_df = impact_df.loc[~is_struct]
                excluded_structures += n_drop

    if impact_df.empty:
        print(
            f"All {excluded_structures} road features in view were bridges/tunnels; 0 surface roads to evaluate."
        )
        return basemap_with_roads, None

    # Project impact roads to native metric CRS (use zarr_crs if projected, else EPSG:5070)
    sample_crs = zarr_crs if zarr_crs.is_projected else CRS.from_epsg(5070)
    unit_to_m = float(sample_crs.axis_info[0].unit_conversion_factor) if sample_crs.is_projected else 1.0
    impact_proj = impact_df.to_crs(sample_crs) if impact_df.crs != sample_crs else impact_df

    # Force 2D LineStrings and stitch catchment-split segments back into continuous polylines
    raw_lines_2d: List[LineString] = []
    for geom in impact_proj.geometry:
        for part in _iter_linestring_parts(geom):
            xy = np.asarray(part.coords, dtype=np.float64)[:, :2]
            if len(xy) >= 2:
                raw_lines_2d.append(LineString(xy))

    if not raw_lines_2d:
        return basemap_with_roads, None

    try:
        try:
            import shapely

            merged_geom = shapely.line_merge(shapely.union_all(raw_lines_2d))
        except Exception:
            merged_geom = linemerge(unary_union(raw_lines_2d))
        merged_lines = list(_iter_linestring_parts(merged_geom))
    except Exception:
        merged_lines = raw_lines_2d

    # 3. Sample dense station points along every merged polyline (guaranteed <= 0.45 viewport px & <= 2.0 m)
    sample_step_m = min(2.0, max(0.5, 0.45 * ground_res_m))
    xs_list: List[np.ndarray] = []
    ys_list: List[np.ndarray] = []
    wm_list: List[np.ndarray] = []
    lid_list: List[np.ndarray] = []

    for line_idx, line in enumerate(merged_lines):
        coords = np.asarray(line.coords, dtype=np.float64)[:, :2]
        diffs = np.diff(coords, axis=0)
        seg_m = np.hypot(diffs[:, 0], diffs[:, 1]) * unit_to_m
        keep_seg = seg_m > 1e-6
        if not np.any(keep_seg):
            continue
        if not np.all(keep_seg):
            # Re-filter degenerate duplicate vertices
            pts_keep = np.concatenate(([True], keep_seg))
            coords = coords[pts_keep]
            diffs = np.diff(coords, axis=0)
            seg_m = np.hypot(diffs[:, 0], diffs[:, 1]) * unit_to_m

        total_m = float(np.sum(seg_m))
        if total_m < 1.0:
            continue

        n_pts = max(1, int(math.ceil(total_m / sample_step_m)))
        w_each = np.float32(total_m / n_pts)
        d_targets = (np.arange(n_pts, dtype=np.float64) + 0.5) * float(w_each)

        cum_m = np.empty(len(seg_m) + 1, dtype=np.float64)
        cum_m[0] = 0.0
        np.cumsum(seg_m, out=cum_m[1:])

        s_idx = np.clip(np.searchsorted(cum_m, d_targets, side="right") - 1, 0, len(seg_m) - 1)
        frac = (d_targets - cum_m[s_idx]) / seg_m[s_idx]

        xs_list.append(coords[s_idx, 0] + frac * diffs[s_idx, 0])
        ys_list.append(coords[s_idx, 1] + frac * diffs[s_idx, 1])
        wm_list.append(np.full(n_pts, w_each, dtype=np.float32))
        lid_list.append(np.full(n_pts, line_idx, dtype=np.int32))

    if not xs_list:
        return basemap_with_roads, None

    px_proj = np.concatenate(xs_list)
    py_proj = np.concatenate(ys_list)
    pw_m = np.concatenate(wm_list)
    plid = np.concatenate(lid_list)
    orig_seq = np.arange(len(px_proj), dtype=np.int32)

    # Map station points -> native Zarr window (zr, zc)
    if sample_crs != zarr_crs:
        to_zarr = Transformer.from_crs(sample_crs, zarr_crs, always_xy=True)
        zx, zy = to_zarr.transform(px_proj, py_proj)
    else:
        zx, zy = px_proj, py_proj

    inv_win = ~win_transform
    z_col_f, z_row_f = inv_win * (zx, zy)
    zr = np.floor(z_row_f).astype(np.int32)
    zc = np.floor(z_col_f).astype(np.int32)

    # Map station points -> Web Mercator viewport (vr, vc)
    to_3857 = Transformer.from_crs(sample_crs, "EPSG:3857", always_xy=True)
    mx, my = to_3857.transform(px_proj, py_proj)
    inv_vp = ~dst_transform
    v_col_f, v_row_f = inv_vp * (mx, my)
    vr = np.floor(v_row_f).astype(np.int32)
    vc = np.floor(v_col_f).astype(np.int32)

    win_h, win_w = win_shape
    in_zarr = (zr >= 0) & (zr < win_h) & (zc >= 0) & (zc < win_w)
    in_vp_pad = (vr >= -8) & (vr < vp_h + 8) & (vc >= -8) & (vc < vp_w + 8)
    keep = in_zarr & in_vp_pad
    if not np.any(keep):
        return basemap_with_roads, None

    zr = zr[keep]
    zc = zc[keep]
    vr = vr[keep]
    vc = vc[keep]
    pw_m = pw_m[keep]
    plid = plid[keep]
    orig_seq = orig_seq[keep]

    in_vp = (vr >= 0) & (vr < vp_h) & (vc >= 0) & (vc < vp_w)
    total_vp_road_m = float(np.sum(pw_m[in_vp]))

    # Break polyline chains wherever polyline ID changes or filtered sequence has a gap
    n_kept = len(zr)
    new_chain = np.ones(n_kept, dtype=bool)
    if n_kept > 1:
        new_chain[1:] = (plid[1:] != plid[:-1]) | ((orig_seq[1:] - orig_seq[:-1]) != 1)
    chain_id = np.cumsum(new_chain).astype(np.int32)

    # Group contiguous points along each chain that fall inside the SAME native 10 m Zarr pixel
    new_run = np.ones(n_kept, dtype=bool)
    if n_kept > 1:
        new_run[1:] = (chain_id[1:] != chain_id[:-1]) | (zr[1:] != zr[:-1]) | (zc[1:] != zc[:-1])

    run_starts = np.nonzero(new_run)[0]
    pt_to_run = (np.cumsum(new_run) - 1).astype(np.int32)

    run_zr = zr[run_starts]
    run_zc = zc[run_starts]
    run_chain = chain_id[run_starts]
    run_chord_m = np.bincount(pt_to_run, weights=pw_m).astype(np.float32)
    run_is_nick = run_chord_m < float(min_pixel_chord_m)

    sampler = RoadImpactSampler(
        pt_to_run=pt_to_run,
        pt_vr=vr,
        pt_vc=vc,
        pt_in_vp=in_vp,
        pt_w_m=pw_m,
        run_zr=run_zr,
        run_zc=run_zc,
        run_chain=run_chain,
        run_is_nick=run_is_nick,
        total_road_m=total_vp_road_m,
    )
    print(
        f"Prepared roads overlay: {len(merged_lines):,} merged polylines ({total_vp_road_m * 0.001:.1f} km in view, "
        f"excluded {excluded_structures} bridge/tunnel segments, {len(run_zr):,} native pixel runs)."
    )
    return basemap_with_roads, sampler


def evaluate_frame_road_impacts(
    sampler: RoadImpactSampler,
    native_max_depth_m: np.ndarray,
    vp_shape: Tuple[int, int],
    ground_res_m: float,
    shallow_thresh_ft: float = 0.5,
    hazard_thresh_ft: float = 1.5,
    min_impact_m: float = 15.0,
) -> Tuple[np.ndarray, np.ndarray, float, float]:
    """
    Evaluate flooded road stretches on native Zarr depths with anti-sliver filtering:
      1. Sample native Zarr depth (in feet) per road-pixel run (`>= shallow_thresh_ft`).
      2. Reject corner-grazing pixel clips (`run_is_nick`) unless sandwiched on both
         sides along the same road polyline by flooded runs (at least one interior-wet).
      3. Project surviving flooded road points onto the viewport `(H, W)` grid and
         drop any 8-connected road cluster shorter than `min_impact_m` or `< 2` pixels.
      4. Split confirmed road pixels into `shallow_mask` (0.5-1.5 ft) and `hazard_mask` (>=1.5 ft),
         and return exact physical road meters in each tier.
    """
    vp_h, vp_w = vp_shape
    empty = np.zeros((vp_h, vp_w), dtype=bool)

    run_depth_ft = native_max_depth_m[sampler.run_zr, sampler.run_zc] * M_TO_FT
    raw_wet = run_depth_ft >= np.float32(shallow_thresh_ft)
    if not np.any(raw_wet):
        return empty, empty, 0.0, 0.0

    # Safeguard A: Reject corner-nick runs unless bridged on BOTH sides along the same polyline
    interior_wet = raw_wet & (~sampler.run_is_nick)
    n_runs = len(raw_wet)
    bridged_nick = np.zeros(n_runs, dtype=bool)
    if n_runs >= 3:
        same_prev = sampler.run_chain[1:-1] == sampler.run_chain[:-2]
        same_next = sampler.run_chain[1:-1] == sampler.run_chain[2:]
        both_wet = raw_wet[:-2] & raw_wet[2:]
        has_interior_neighbor = interior_wet[:-2] | interior_wet[2:]
        bridged_nick[1:-1] = same_prev & same_next & both_wet & has_interior_neighbor

    valid_run_wet = interior_wet | (raw_wet & sampler.run_is_nick & bridged_nick)
    if not np.any(valid_run_wet):
        return empty, empty, 0.0, 0.0

    # Map confirmed wet runs back to visible station points
    pt_wet = valid_run_wet[sampler.pt_to_run] & sampler.pt_in_vp
    if not np.any(pt_wet):
        return empty, empty, 0.0, 0.0

    idx_pts = np.nonzero(pt_wet)[0]
    vr = sampler.pt_vr[idx_pts]
    vc = sampler.pt_vc[idx_pts]
    pw = sampler.pt_w_m[idx_pts]
    p_depth_ft = run_depth_ft[sampler.pt_to_run[idx_pts]]

    vp_depth_ft = np.zeros((vp_h, vp_w), dtype=np.float32)
    vp_len_raw_m = np.zeros((vp_h, vp_w), dtype=np.float32)
    np.maximum.at(vp_depth_ft, (vr, vc), p_depth_ft)
    np.add.at(vp_len_raw_m, (vr, vc), pw)

    wet_road_px = vp_depth_ft >= np.float32(shallow_thresh_ft)

    # Safeguard B: Connected flooded road cluster gate (physical length >= min_impact_m AND >= 2 canvas px)
    labels, n_comp = _label_8connected_bool(wet_road_px)
    if n_comp == 0:
        return empty, empty, 0.0, 0.0

    # Cap per-pixel weight for the anti-sliver threshold so duplicate overlapping OSM ways cannot bypass min_impact_m
    capped_px_m = np.minimum(vp_len_raw_m, np.float32(1.45 * ground_res_m))
    comp_len_m = np.bincount(labels.ravel(), weights=capped_px_m.ravel())
    comp_px_cnt = np.bincount(labels.ravel())

    keep_comp = (comp_len_m >= float(min_impact_m)) & (comp_px_cnt >= 2)
    keep_comp[0] = False
    confirmed_px = keep_comp[labels]
    if not np.any(confirmed_px):
        return empty, empty, 0.0, 0.0

    hazard_mask = confirmed_px & (vp_depth_ft >= np.float32(hazard_thresh_ft))
    shallow_mask = confirmed_px & (~hazard_mask)

    # Sum exact physical road meters on confirmed viewport pixels
    shallow_m = float(np.sum(vp_len_raw_m[shallow_mask]))
    hazard_m = float(np.sum(vp_len_raw_m[hazard_mask]))
    return shallow_mask, hazard_mask, shallow_m, hazard_m


def composite_road_impacts_onto_frame(
    blended_rgb_f32: np.ndarray, shallow_mask: np.ndarray, hazard_mask: np.ndarray, zoom: float
) -> np.ndarray:
    """
    Overlay cased amber/yellow shallow roads (0.5-1.5 ft) and high-contrast
    red/coral glowing hazardous roads (>= 1.5 ft) on top of the flood depth frame.
    """
    out = blended_rgb_f32
    core_r = 1 if zoom >= 14.2 else 0

    # 1. Shallow Water on Roadway (0.5 - 1.5 ft): Bright Amber / Yellow Casing
    if np.any(shallow_mask):
        sh_core = _dilate_disk(shallow_mask, core_r)
        sh_case_full = _dilate_disk(shallow_mask, core_r + 1)
        sh_rim_full = _dilate_disk(shallow_mask, core_r + 2)

        sh_case = sh_case_full & (~sh_core)
        sh_rim = sh_rim_full & (~sh_case_full)

        if np.any(sh_rim):
            c_rim = np.array(ROAD_SHALLOW_RIM_RGB, dtype=np.float32)
            out[sh_rim] = out[sh_rim] * 0.45 + c_rim * 0.55
        if np.any(sh_case):
            c_case = np.array(ROAD_SHALLOW_CASE_RGB, dtype=np.float32)
            out[sh_case] = out[sh_case] * 0.08 + c_case * 0.92
        out[sh_core] = np.array(ROAD_SHALLOW_CORE_RGB, dtype=np.float32)

    # 2. Hazardous / Likely Impassable (>= 1.5 ft): High-Contrast Red / Coral Glow (drawn on top)
    if np.any(hazard_mask):
        hz_core = _dilate_disk(hazard_mask, core_r)
        hz_rim_full = _dilate_disk(hazard_mask, core_r + 1)
        hz_glow1_full = _dilate_disk(hazard_mask, core_r + 2)
        hz_glow2_full = _dilate_disk(hazard_mask, core_r + 4)

        hz_rim = hz_rim_full & (~hz_core)
        hz_glow1 = hz_glow1_full & (~hz_rim_full)
        hz_glow2 = hz_glow2_full & (~hz_glow1_full)

        if np.any(hz_glow2):
            c_g2 = np.array(ROAD_HAZARD_GLOW2_RGB, dtype=np.float32)
            out[hz_glow2] = out[hz_glow2] * 0.68 + c_g2 * 0.32
        if np.any(hz_glow1):
            c_g1 = np.array(ROAD_HAZARD_GLOW1_RGB, dtype=np.float32)
            out[hz_glow1] = out[hz_glow1] * 0.38 + c_g1 * 0.62
        if np.any(hz_rim):
            c_hr = np.array(ROAD_HAZARD_RIM_RGB, dtype=np.float32)
            out[hz_rim] = out[hz_rim] * 0.06 + c_hr * 0.94
        out[hz_core] = np.array(ROAD_HAZARD_CORE_RGB, dtype=np.float32)

    return out


def burn_nfhl_flood_zones(
    basemap_rgb: Image.Image,
    nfhl_gpkg: Path,
    bounds_3857: Tuple[float, float, float, float],
    dst_transform: Affine,
    fill_opacity: float = 0.22,
) -> Tuple[Image.Image, Dict[str, bool]]:
    """
    Composite FEMA NFHL `500_year` (0.2% orange) and `100_year` (1% cyan) polygons
    as a semi-transparent static layer directly onto the basemap underneath the
    dynamic time-series flood depths.
    """
    import geopandas as gpd

    present = {"100_year": False, "500_year": False}
    nfhl_gpkg = Path(nfhl_gpkg)

    if not nfhl_gpkg.exists():
        print(f"Warning: FEMA NFHL GeoPackage not found at '{nfhl_gpkg}'; skipping NFHL overlay.")
        return basemap_rgb, present

    try:
        available_layers = _list_gpkg_layers(nfhl_gpkg)
    except Exception as exc:
        print(f"Warning: Could not inspect layers in NFHL GeoPackage '{nfhl_gpkg}': {exc}")
        return basemap_rgb, present

    avail_map = {lyr.lower(): lyr for lyr in available_layers}
    w, h = basemap_rgb.size
    zone_masks: Dict[str, np.ndarray] = {}

    for target_key in ("500_year", "100_year"):
        actual_layer = avail_map.get(target_key.lower())
        if actual_layer is None:
            print(
                f"Warning: Layer '{target_key}' not found in '{nfhl_gpkg.name}' "
                f"(available layers: {available_layers}); skipping '{target_key}'."
            )
            continue

        try:
            try:
                sample = gpd.read_file(nfhl_gpkg, layer=actual_layer, rows=1, engine="pyogrio")
                src_crs = sample.crs or CRS.from_epsg(4326)
                bbox_src = transform_bounds("EPSG:3857", src_crs, *bounds_3857, densify_pts=21)
                gdf = gpd.read_file(nfhl_gpkg, layer=actual_layer, bbox=bbox_src, engine="pyogrio")
            except Exception:
                sample = gpd.read_file(nfhl_gpkg, layer=actual_layer, rows=1, engine="fiona")
                src_crs = sample.crs or CRS.from_epsg(4326)
                bbox_src = transform_bounds("EPSG:3857", src_crs, *bounds_3857, densify_pts=21)
                gdf = gpd.read_file(nfhl_gpkg, layer=actual_layer, bbox=bbox_src, engine="fiona")
        except Exception as exc:
            print(f"Warning: Failed reading layer '{actual_layer}' from '{nfhl_gpkg.name}': {exc}")
            continue

        present[target_key] = True
        if gdf.empty:
            print(
                f"NFHL layer '{actual_layer}' found in '{nfhl_gpkg.name}', but 0 polygons intersect viewport."
            )
            continue

        if gdf.crs and gdf.crs != CRS.from_epsg(3857):
            gdf = gdf.to_crs("EPSG:3857")

        geoms = [g for g in gdf.geometry if g is not None and not g.is_empty]
        if not geoms:
            continue

        mask_u8 = rasterize(
            ((g, 1) for g in geoms),
            out_shape=(h, w),
            transform=dst_transform,
            fill=0,
            all_touched=True,
            dtype="uint8",
        )
        mask_bool = mask_u8 > 0
        if np.any(mask_bool):
            zone_masks[target_key] = mask_bool

    if not zone_masks:
        return basemap_rgb, present

    base_arr = np.asarray(basemap_rgb, dtype=np.float32).copy()
    fill_a = float(np.clip(fill_opacity, 0.02, 0.85))
    edge_a = float(min(0.65, fill_a * 1.9 + 0.08))

    mask_100 = zone_masks.get("100_year")
    mask_500 = zone_masks.get("500_year")

    if mask_500 is not None:
        only_500 = mask_500 & (~mask_100) if mask_100 is not None else mask_500
        if np.any(only_500):
            col_500 = np.array(FEMA_500YR_RGB, dtype=np.float32)
            edge_500 = _mask_perimeter_1px(mask_500) & only_500
            interior_500 = only_500 & (~edge_500)
            base_arr[interior_500] = base_arr[interior_500] * (1.0 - fill_a) + col_500 * fill_a
            base_arr[edge_500] = base_arr[edge_500] * (1.0 - edge_a) + col_500 * edge_a

    if mask_100 is not None and np.any(mask_100):
        col_100 = np.array(FEMA_100YR_RGB, dtype=np.float32)
        edge_100 = _mask_perimeter_1px(mask_100)
        interior_100 = mask_100 & (~edge_100)
        base_arr[interior_100] = base_arr[interior_100] * (1.0 - fill_a) + col_100 * fill_a
        base_arr[edge_100] = base_arr[edge_100] * (1.0 - edge_a) + col_100 * edge_a

    loaded_names = [k for k in ("100_year", "500_year") if k in zone_masks]
    print(
        f"Composited FEMA NFHL layer(s) {loaded_names} onto basemap "
        f"(fill opacity: {fill_a:.2f}, outline opacity: {edge_a:.2f})."
    )
    return Image.fromarray(np.clip(base_arr, 0, 255).astype(np.uint8), mode="RGB"), present


# ------------------------------------------------------------------------------
# Windowed REM+SRC Zarr & Filtered Parquet Loaders
# ------------------------------------------------------------------------------
def load_rem_zarr_viewport_window(
    zarr_path: Path, bounds_3857: Tuple[float, float, float, float]
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, bool, Affine, CRS, float]:
    """
    Clip a HUC8 REM+SRC Zarr store (`build_huc_rem_zarr.py`) strictly to the
    visualization viewport and load ONLY occupied slot depth `[:k_win]` plus
    the compact rating-curve and crosswalk arrays.
    """
    root = zarr.open_group(str(zarr_path), mode="r")
    if "rem_mm" not in root or "hydroid_idx" not in root:
        raise ValueError(
            f"Zarr store '{zarr_path}' does not contain 'rem_mm' and 'hydroid_idx'. "
            "Make sure it was built with build_huc_rem_zarr.py (not build_huc_qthresh_zarr.py)."
        )

    attrs = dict(root.attrs)
    height = int(attrs["height"])
    width = int(attrs["width"])
    chunk_size = int(attrs["chunk_size"])
    uniform_stage_grid = bool(attrs.get("uniform_stage_grid", True))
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

    c0 = max(0, int(math.floor(min(col_a, col_b))) - 4)
    c1 = min(width, int(math.ceil(max(col_a, col_b))) + 4)
    r0 = max(0, int(math.floor(min(row_a, row_b))) - 4)
    r1 = min(height, int(math.ceil(max(row_a, row_b))) + 4)

    win_transform = zarr_transform * Affine.translation(c0, r0)
    pixel_area_m2 = abs(zarr_transform.a * zarr_transform.e)

    lut_fids = root["feature_ids"][:]
    hydroid_to_fidx = root["hydroid_to_feature_idx"][:]
    src_stages_m = root["src_stages_m"][:]
    src_discharge_cms = root["src_discharge_cms"][:]

    ty0, ty1 = r0 // chunk_size, (r1 - 1) // chunk_size
    tx0, tx1 = c0 // chunk_size, (c1 - 1) // chunk_size

    tile_has_data = root["tile_has_data"][ty0 : ty1 + 1, tx0 : tx1 + 1]
    if not np.any(tile_has_data):
        empty_hidx = np.zeros((1, r1 - r0, c1 - c0), dtype=np.uint16)
        empty_rem_m = np.full((1, r1 - r0, c1 - c0), 65.535, dtype=np.float32)
        return (
            empty_rem_m,
            empty_hidx,
            lut_fids,
            hydroid_to_fidx,
            src_stages_m,
            src_discharge_cms,
            uniform_stage_grid,
            win_transform,
            zarr_crs,
            pixel_area_m2,
        )

    if "tile_max_slots" in root:
        k_win = int(np.max(root["tile_max_slots"][ty0 : ty1 + 1, tx0 : tx1 + 1]))
    else:
        k_win = int(root["hydroid_idx"].shape[0])

    k_win = max(1, k_win)
    rem_mm_win = root["rem_mm"][:k_win, r0:r1, c0:c1]
    hidx_win = root["hydroid_idx"][:k_win, r0:r1, c0:c1]
    rem_m_win = rem_mm_win.astype(np.float32) * MM_TO_M

    n_chunks_win = (ty1 - ty0 + 1) * (tx1 - tx0 + 1)
    n_active_win = int(np.count_nonzero(tile_has_data))
    print(
        f"REM Zarr window: {r1 - r0}x{c1 - c0} px | "
        f"Active chunks in view: {n_active_win}/{n_chunks_win} | Max slots in view: {k_win}"
    )
    return (
        rem_m_win,
        hidx_win,
        lut_fids,
        hydroid_to_fidx,
        src_stages_m,
        src_discharge_cms,
        uniform_stage_grid,
        win_transform,
        zarr_crs,
        pixel_area_m2,
    )


def parse_product_badge(product_str: str) -> Tuple[str, str, str]:
    """Parse NWM Parquet `Product` category into `(mode_tag, step_code, rel_hours)`."""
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
    """Read ONLY `feature_id`s driving catchments inside the viewport window via PyArrow pushdown."""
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
        lut_matrix = np.full((len(steps_meta), len(lut_fids)), np.nan, dtype=np.float32)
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
    lut_matrix = np.full((n_steps, len(lut_fids)), np.nan, dtype=np.float32)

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
    valid_rows = (local_idx > 0) & np.isfinite(q_np) & (q_np > 0.0)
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


def precompute_window_stage_timeseries(
    feature_q_matrix: np.ndarray,
    window_hidxs: np.ndarray,
    hydroid_to_fidx: np.ndarray,
    src_stages_m: np.ndarray,
    src_discharge_cms: np.ndarray,
    uniform_stage_grid: bool,
) -> np.ndarray:
    """Vectorized rating-curve interpolation across all timesteps for catchments visible in view."""
    n_steps = feature_q_matrix.shape[0]
    n_hydroids = len(hydroid_to_fidx)
    stage_matrix = np.full((n_steps, n_hydroids), STAGE_DRY_SENTINEL, dtype=np.float32)

    if window_hidxs.size == 0:
        return stage_matrix

    stages_1d = src_stages_m.astype(np.float64) if uniform_stage_grid else None

    for h in window_hidxs:
        fidx = int(hydroid_to_fidx[h])
        if fidx == 0:
            continue
        q_series = feature_q_matrix[:, fidx]
        active = np.isfinite(q_series) & (q_series > 0.0)
        if not np.any(active):
            continue

        fp_stages = stages_1d if uniform_stage_grid else src_stages_m[h].astype(np.float64)
        interp_stages = np.interp(
            q_series[active].astype(np.float64), src_discharge_cms[h].astype(np.float64), fp_stages
        ).astype(np.float32)
        stage_matrix[active, h] = interp_stages

    return stage_matrix


# ------------------------------------------------------------------------------
# Frame Rendering, HUD Overlay, Colorbar Legend & GIF Encoding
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


def draw_frame_hud_and_colorbar(
    frame_rgb: Image.Image,
    meta: dict,
    step_idx: int,
    total_steps: int,
    wet_area_km2: float,
    max_depth_disp: float,
    vmax_disp: float,
    units: str,
    cmap_lut: np.ndarray,
    ground_res_m: float,
    theme: str,
    nfhl_present: Optional[Dict[str, bool]] = None,
    nfhl_opacity: float = 0.22,
    roads_active: bool = False,
    road_shallow_m: float = 0.0,
    road_hazard_m: float = 0.0,
    road_shallow_ft: float = 0.5,
    road_hazard_ft: float = 1.5,
) -> Image.Image:
    """Draw timestamp, AnA/Forecast badge, wet area, max depth, impacted roads, scale bar, and legend."""
    img = frame_rgb.convert("RGBA")
    overlay = Image.new("RGBA", img.size, (0, 0, 0, 0))
    draw = ImageDraw.Draw(overlay)
    w, h = img.size

    f_title = _load_font(21, bold=True)
    f_badge = _load_font(16, bold=True)
    f_sub = _load_font(15, bold=False)
    f_tiny = _load_font(13, bold=False)
    f_sup = _load_font(11, bold=False)

    is_dark = theme == "dark"
    panel_fill = (18, 22, 28, 226) if is_dark else (255, 255, 255, 236)
    panel_border = (70, 80, 96, 255) if is_dark else (195, 204, 214, 255)
    text_main = (245, 247, 250, 255) if is_dark else (20, 26, 34, 255)
    text_muted = (172, 182, 196, 255) if is_dark else (90, 102, 118, 255)

    unit_abbr = "ft" if units == "feet" else "m"
    vt_str = meta["valid_time"].strftime("%Y-%m-%d  %H:%M UTC")
    title_text = f"Valid: {vt_str}"

    is_ana = meta["mode_tag"] == "AnA"
    badge_bg = (14, 116, 144, 255) if is_ana else (29, 78, 216, 255)
    rel_part = f" ({meta['rel_hours']})" if meta["rel_hours"] else ""
    badge_text = f"{meta['mode_tag']}  |  {meta['step_code']}{rel_part}"

    area_str = f"Wet: {wet_area_km2:,.2f} km"
    depth_str = f"   |   Max Depth: {max_depth_disp:,.2f} {unit_abbr}"
    cycle_str = f"Cycle: {meta['cycle']}   [{step_idx + 1}/{total_steps}]"

    road_line_str = ""
    if roads_active:
        sh_lbl = f"{road_shallow_ft:g}-{road_hazard_ft:g} ft"
        hz_lbl = f">={road_hazard_ft:g} ft"
        if units == "feet":
            tot_mi = (road_shallow_m + road_hazard_m) * M_TO_MI
            sh_mi = road_shallow_m * M_TO_MI
            hz_mi = road_hazard_m * M_TO_MI
            road_line_str = (
                f"Impacted Roads: {tot_mi:,.2f} mi   "
                f"({sh_lbl}: {sh_mi:,.2f} mi  |  {hz_lbl}: {hz_mi:,.2f} mi)"
            )
        else:
            tot_km = (road_shallow_m + road_hazard_m) * 1e-3
            sh_km = road_shallow_m * 1e-3
            hz_km = road_hazard_m * 1e-3
            road_line_str = (
                f"Impacted Roads: {tot_km:,.2f} km   "
                f"({sh_lbl}: {sh_km:,.2f} km  |  {hz_lbl}: {hz_km:,.2f} km)"
            )

    title_b = draw.textbbox((0, 0), title_text, font=f_title)
    tb = draw.textbbox((0, 0), badge_text, font=f_badge)
    area_b = draw.textbbox((0, 0), area_str, font=f_sub)
    sup_b = draw.textbbox((0, 0), "2", font=f_sup)
    depth_b = draw.textbbox((0, 0), depth_str, font=f_sub)
    cycle_b = draw.textbbox((0, 0), cycle_str, font=f_tiny)
    road_w = (draw.textbbox((0, 0), road_line_str, font=f_tiny)[2]) if roads_active else 0

    bw = (tb[2] - tb[0]) + 20
    bh = 28
    line1_w = title_b[2] - title_b[0]
    line2_w = bw + 14 + (area_b[2] - area_b[0]) + (sup_b[2] - sup_b[0]) + (depth_b[2] - depth_b[0]) + 4
    line3_w = (cycle_b[2] - cycle_b[0]) + 140

    pad = 14
    card_w = min(w - 2 * pad, max(520, max(line1_w, line2_w, line3_w, road_w) + 28))
    card_h = 136 if roads_active else 112
    x0, y0 = pad, pad
    x1, y1 = x0 + card_w, y0 + card_h

    draw.rounded_rectangle([x0, y0, x1, y1], radius=8, fill=panel_fill, outline=panel_border, width=1)

    # Line 1: Valid Timestamp
    draw.text((x0 + 14, y0 + 10), title_text, fill=text_main, font=f_title)

    # Line 2: Mode Pill + Wet Area (km^2) + Max Depth
    bx0, by0 = x0 + 14, y0 + 44
    draw.rounded_rectangle([bx0, by0, bx0 + bw, by0 + bh], radius=5, fill=badge_bg)
    draw.text((bx0 + 10, by0 + 5), badge_text, fill=(255, 255, 255, 255), font=f_badge)

    ax0, ay0 = bx0 + bw + 14, by0 + 5
    draw.text((ax0, ay0), area_str, fill=text_main, font=f_sub)
    area_end_x = draw.textbbox((ax0, ay0), area_str, font=f_sub)[2]
    draw.text((area_end_x + 1, ay0), "2", fill=text_main, font=f_sup)
    sup_end_x = draw.textbbox((area_end_x + 1, ay0), "2", font=f_sup)[2]
    draw.text((sup_end_x, ay0), depth_str, fill=text_main, font=f_sub)

    # Optional Line 3: Live Impacted Road Mileage / Kilometers
    if roads_active:
        draw.text((x0 + 14, y0 + 80), road_line_str, fill=text_main, font=f_tiny)

    # Final HUD Line: Cycle + Timeline Progress Bar
    cy_row = y0 + 106 if roads_active else y0 + 82
    cx0 = x0 + 14
    draw.text((cx0, cy_row), cycle_str, fill=text_muted, font=f_tiny)
    cycle_end_x = draw.textbbox((cx0, cy_row), cycle_str, font=f_tiny)[2]

    bar_x0, bar_x1 = cycle_end_x + 16, x1 - 14
    bar_y0, bar_y1 = cy_row + 5, cy_row + 14
    if bar_x1 > bar_x0 + 30:
        track_col = (55, 65, 81, 255) if is_dark else (220, 226, 234, 255)
        draw.rounded_rectangle([bar_x0, bar_y0, bar_x1, bar_y1], radius=3, fill=track_col)
        prog = (step_idx + 1) / max(1, total_steps)
        fill_x1 = max(bar_x0 + 6, int(round(bar_x0 + prog * (bar_x1 - bar_x0))))
        draw.rounded_rectangle([bar_x0, bar_y0, fill_x1, bar_y1], radius=3, fill=badge_bg)

    # Bottom-left Scale Bar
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

    # Bottom-right Continuous Flood Depth Colorbar (+ Optional Road Tiers & FEMA NFHL Swatches)
    has_100 = bool(nfhl_present and nfhl_present.get("100_year"))
    has_500 = bool(nfhl_present and nfhl_present.get("500_year"))
    show_nfhl_row = has_100 or has_500

    cb_bar_w = min(310 if roads_active else 240, max(260 if roads_active else 170, w // 5))
    cb_bar_h = 12
    extra_rows_h = (23 if roads_active else 0) + (23 if show_nfhl_row else 0)
    cb_card_w = cb_bar_w + 28
    cb_card_h = 56 + extra_rows_h
    cb_x1, cb_y1 = w - pad, h - pad
    cb_x0, cb_y0 = cb_x1 - cb_card_w, cb_y1 - cb_card_h

    if cb_x0 > sx0 + bar_px + 34:
        draw.rounded_rectangle(
            [cb_x0, cb_y0, cb_x1, cb_y1], radius=6, fill=panel_fill, outline=panel_border, width=1
        )
        cb_title = f"Flood Depth ({unit_abbr})"
        draw.text((cb_x0 + 14, cb_y0 + 5), cb_title, fill=text_main, font=f_tiny)

        gx0, gy0 = cb_x0 + 14, cb_y0 + 23
        lut_idx = np.linspace(0, len(cmap_lut) - 1, cb_bar_w).round().astype(np.int32)
        grad_rgb = np.repeat(cmap_lut[lut_idx][np.newaxis, :, :], cb_bar_h, axis=0).astype(np.uint8)
        grad_rgba = np.dstack([grad_rgb, np.full((cb_bar_h, cb_bar_w), 255, dtype=np.uint8)])
        grad_img = Image.fromarray(grad_rgba, mode="RGBA")
        overlay.alpha_composite(grad_img, (gx0, gy0))
        draw.rectangle([gx0, gy0, gx0 + cb_bar_w - 1, gy0 + cb_bar_h - 1], outline=panel_border, width=1)

        fmt = "{:.1f}" if vmax_disp < 10.0 else "{:.0f}"
        lbl_min = "0"
        lbl_mid = fmt.format(0.5 * vmax_disp)
        lbl_max = f"{fmt.format(vmax_disp)}+"

        draw.text((gx0, gy0 + cb_bar_h + 2), lbl_min, fill=text_muted, font=f_tiny)
        mid_b = draw.textbbox((0, 0), lbl_mid, font=f_tiny)
        mid_w = mid_b[2] - mid_b[0]
        draw.text((gx0 + (cb_bar_w - mid_w) // 2, gy0 + cb_bar_h + 2), lbl_mid, fill=text_muted, font=f_tiny)

        max_b = draw.textbbox((0, 0), lbl_max, font=f_tiny)
        max_w = max_b[2] - max_b[0]
        draw.text((gx0 + cb_bar_w - max_w, gy0 + cb_bar_h + 2), lbl_max, fill=text_muted, font=f_tiny)

        row_y = cb_y0 + 56

        if roads_active:
            rx = gx0
            mid_ly = row_y + 8
            dry_col = (150, 158, 170, 255) if not is_dark else (105, 115, 130, 255)

            # Dry swatch (<0.5 ft)
            draw.line([(rx, mid_ly), (rx + 14, mid_ly)], fill=dry_col, width=3)
            lbl_dry = f"<{road_shallow_ft:g}ft"
            draw.text((rx + 18, row_y), lbl_dry, fill=text_muted, font=f_tiny)
            rx = draw.textbbox((rx + 18, row_y), lbl_dry, font=f_tiny)[2] + 12

            # Shallow cased amber/yellow swatch (0.5 - 1.5 ft)
            draw.line([(rx, mid_ly), (rx + 16, mid_ly)], fill=(*ROAD_SHALLOW_CASE_RGB, 255), width=5)
            draw.line([(rx, mid_ly), (rx + 16, mid_ly)], fill=(*ROAD_SHALLOW_CORE_RGB, 255), width=2)
            lbl_sh = f"{road_shallow_ft:g}-{road_hazard_ft:g}ft"
            draw.text((rx + 20, row_y), lbl_sh, fill=text_muted, font=f_tiny)
            rx = draw.textbbox((rx + 20, row_y), lbl_sh, font=f_tiny)[2] + 12

            # Hazardous coral-glow red swatch (>=1.5 ft)
            draw.line([(rx, mid_ly), (rx + 16, mid_ly)], fill=(*ROAD_HAZARD_GLOW1_RGB, 165), width=7)
            draw.line([(rx, mid_ly), (rx + 16, mid_ly)], fill=(*ROAD_HAZARD_RIM_RGB, 255), width=4)
            draw.line([(rx, mid_ly), (rx + 16, mid_ly)], fill=(*ROAD_HAZARD_CORE_RGB, 255), width=2)
            lbl_hz = f">={road_hazard_ft:g}ft"
            draw.text((rx + 20, row_y), lbl_hz, fill=text_muted, font=f_tiny)

            row_y += 23

        if show_nfhl_row:
            nx = gx0
            sw_alpha = int(round(np.clip(nfhl_opacity * 2.0, 0.25, 0.70) * 255))
            ed_alpha = int(round(min(0.90, nfhl_opacity * 2.5 + 0.20) * 255))

            if has_100:
                draw.rectangle(
                    [nx, row_y + 2, nx + 13, row_y + 13],
                    fill=(*FEMA_100YR_RGB, sw_alpha),
                    outline=(*FEMA_100YR_RGB, ed_alpha),
                    width=1,
                )
                lbl_100 = "NFHL 100-yr"
                draw.text((nx + 17, row_y), lbl_100, fill=text_muted, font=f_tiny)
                nx = draw.textbbox((nx + 17, row_y), lbl_100, font=f_tiny)[2] + 12

            if has_500:
                draw.rectangle(
                    [nx, row_y + 2, nx + 13, row_y + 13],
                    fill=(*FEMA_500YR_RGB, sw_alpha),
                    outline=(*FEMA_500YR_RGB, ed_alpha),
                    width=1,
                )
                draw.text(
                    (nx + 17, row_y), "NFHL 500-yr" if not has_100 else "500-yr", fill=text_muted, font=f_tiny
                )

    return Image.alpha_composite(img, overlay).convert("RGB")


def build_shared_gif_palette(
    sample_frame: Image.Image,
    cmap_lut: np.ndarray,
    basemap_rgb: Image.Image,
    flood_opacity: float,
    nfhl_opacity: float = 0.22,
) -> Image.Image:
    """
    Build a shared 256-color GIF palette seeded with the peak frame, HUD swatches,
    vivid road-warning blocks (yellow, amber, crimson, coral glow), FEMA NFHL tints,
    and basemap-blended depth ramp shades so colors stay sharp after quantization.
    """
    w, h = sample_frame.size
    extra_h = 60
    canvas = Image.new("RGB", (w, h + extra_h), (255, 255, 255))
    canvas.paste(sample_frame, (0, 0))

    bg_med = np.median(np.asarray(basemap_rgb, dtype=np.float32).reshape(-1, 3), axis=0)
    idx = np.linspace(0, len(cmap_lut) - 1, w).round().astype(np.int32)
    pure_ramp = cmap_lut[idx]
    blended_ramp = bg_med[np.newaxis, :] * (1.0 - flood_opacity) + pure_ramp * flood_opacity

    band_pure = np.repeat(pure_ramp[np.newaxis, :, :], 12, axis=0).clip(0, 255).astype(np.uint8)
    band_blend = np.repeat(blended_ramp[np.newaxis, :, :], 12, axis=0).clip(0, 255).astype(np.uint8)
    canvas.paste(Image.fromarray(band_pure, mode="RGB"), (0, h))
    canvas.paste(Image.fromarray(band_blend, mode="RGB"), (0, h + 12))

    a_fill = float(np.clip(nfhl_opacity, 0.05, 0.85))
    nfhl_100_blend = tuple(
        np.clip(bg_med * (1.0 - a_fill) + np.array(FEMA_100YR_RGB) * a_fill, 0, 255).astype(int)
    )
    nfhl_500_blend = tuple(
        np.clip(bg_med * (1.0 - a_fill) + np.array(FEMA_500YR_RGB) * a_fill, 0, 255).astype(int)
    )
    mid_water = cmap_lut[128]
    coral_over_water = tuple(
        np.clip(mid_water * 0.45 + np.array(ROAD_HAZARD_GLOW1_RGB) * 0.55, 0, 255).astype(int)
    )

    # Large 36px-tall swatch blocks ensure MEDIANCUT dedicates exact palette slots to road warning colors
    swatches = [
        ROAD_SHALLOW_CORE_RGB,
        ROAD_SHALLOW_CASE_RGB,
        ROAD_SHALLOW_RIM_RGB,
        ROAD_HAZARD_CORE_RGB,
        ROAD_HAZARD_RIM_RGB,
        ROAD_HAZARD_GLOW1_RGB,
        coral_over_water,
        (14, 116, 144),
        (29, 78, 216),
        (255, 255, 255),
        (18, 22, 28),
        (90, 102, 118),
        FEMA_100YR_RGB,
        FEMA_500YR_RGB,
        nfhl_100_blend,
        nfhl_500_blend,
    ]
    draw = ImageDraw.Draw(canvas)
    block_w = max(16, w // len(swatches))
    for i, col in enumerate(swatches):
        x0 = i * block_w
        x1 = w - 1 if i == len(swatches) - 1 else min(w - 1, (i + 1) * block_w - 1)
        draw.rectangle([x0, h + 24, x1, h + extra_h - 1], fill=col)

    return canvas.quantize(colors=256, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE)


# ------------------------------------------------------------------------------
# Main Animation Pipeline
# ------------------------------------------------------------------------------
def generate_depth_gif(
    zarr_path: Path,
    parquet_path: Path,
    output_gif_path: Path,
    lat: float,
    lon: float,
    zoom: float = 13.0,
    width_px: int = 1400,
    height_px: int = 1000,
    frame_duration_s: float = 0.5,
    total_duration_s: Optional[float] = None,
    end_pause_s: float = 1.5,
    theme: str = "light",
    tile_provider: str = "esri",
    carto_key: Optional[str] = None,
    flood_opacity: float = 0.76,
    min_depth_m: float = 0.0,
    units: str = "meters",
    vmax_user: Optional[float] = None,
    colormap_name: str = "water",
    roads_parquet: Optional[Path] = None,
    roads_layer: Optional[str] = None,
    road_shallow_ft: float = 0.5,
    road_hazard_ft: float = 1.5,
    road_min_impact_m: float = 15.0,
    road_min_pixel_chord_m: float = 4.0,
    nfhl_gpkg: Optional[Path] = None,
    nfhl_opacity: float = 0.22,
    workers: int = 4,
) -> None:
    t0 = time.perf_counter()

    bounds_3857, dst_transform, ground_res_m = compute_viewport_3857(lat, lon, zoom, width_px, height_px)
    print(
        f"Viewport center: ({lat:.5f}, {lon:.5f}) | Zoom: {zoom} "
        f"({ground_res_m:.1f} m/px) | Canvas: {width_px}x{height_px} px | "
        f"Units: {units} | Colormap: {colormap_name}"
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

    (
        rem_m_win,
        hidx_win,
        lut_fids,
        hydroid_to_fidx,
        src_stages_m,
        src_discharge_cms,
        uniform_stage_grid,
        win_transform,
        zarr_crs,
        pixel_area_m2,
    ) = load_rem_zarr_viewport_window(zarr_path, bounds_3857)

    # Burn dry muted-grey roads onto basemap and build anti-sliver native Zarr road sampler
    road_sampler: Optional[RoadImpactSampler] = None
    if roads_parquet is not None:
        basemap_rgb, road_sampler = prepare_roads_basemap_and_sampler(
            basemap_rgb=basemap_rgb,
            roads_parquet=roads_parquet,
            bounds_3857=bounds_3857,
            dst_transform=dst_transform,
            win_transform=win_transform,
            zarr_crs=zarr_crs,
            win_shape=(rem_m_win.shape[1], rem_m_win.shape[2]),
            ground_res_m=ground_res_m,
            theme=theme,
            min_pixel_chord_m=road_min_pixel_chord_m,
        )

    # Composite static FEMA NFHL 500-yr / 100-yr polygons onto basemap underneath dynamic flood pixels
    nfhl_present = {"100_year": False, "500_year": False}
    if nfhl_gpkg is not None:
        basemap_rgb, nfhl_present = burn_nfhl_flood_zones(
            basemap_rgb=basemap_rgb,
            nfhl_gpkg=nfhl_gpkg,
            bounds_3857=bounds_3857,
            dst_transform=dst_transform,
            fill_opacity=nfhl_opacity,
        )

    basemap_np = np.array(basemap_rgb, dtype=np.float32)

    window_hidxs = np.unique(hidx_win[hidx_win > 0])
    window_local_fidxs = (
        np.unique(hydroid_to_fidx[window_hidxs]) if window_hidxs.size > 0 else np.empty(0, dtype=np.uint16)
    )
    window_local_fidxs = window_local_fidxs[window_local_fidxs > 0]

    steps_meta, feature_q_matrix = load_window_forecast_timeseries(parquet_path, lut_fids, window_local_fidxs)
    if not steps_meta:
        raise RuntimeError(f"No timesteps found in Parquet file: {parquet_path}")

    n_steps = len(steps_meta)
    if total_duration_s is not None and total_duration_s > 0:
        per_frame_ms = max(40, int(round((total_duration_s * 1000.0) / n_steps)))
    else:
        per_frame_ms = max(40, int(round(frame_duration_s * 1000.0)))
    final_frame_ms = max(per_frame_ms, int(round(end_pause_s * 1000.0)))

    stage_m_matrix = precompute_window_stage_timeseries(
        feature_q_matrix=feature_q_matrix,
        window_hidxs=window_hidxs,
        hydroid_to_fidx=hydroid_to_fidx,
        src_stages_m=src_stages_m,
        src_discharge_cms=src_discharge_cms,
        uniform_stage_grid=uniform_stage_grid,
    )

    unit_scale = float(M_TO_FT) if units == "feet" else 1.0
    min_d_f32 = np.float32(min_depth_m)
    cmap_lut = build_colormap_lut(colormap_name, n=256)

    # Pass 1: Evaluate & warp depth fields + native road impacts (cached across identical stage steps)
    has_active_floodplain = window_hidxs.size > 0
    prev_local_stages: Optional[np.ndarray] = None
    cached_alpha = np.zeros((height_px, width_px), dtype=np.float32)
    cached_depth_disp = np.zeros((height_px, width_px), dtype=np.float32)
    cached_area_km2 = 0.0
    cached_max_disp = 0.0
    cached_sh_mask = np.zeros((height_px, width_px), dtype=bool)
    cached_hz_mask = np.zeros((height_px, width_px), dtype=bool)
    cached_sh_m = 0.0
    cached_hz_m = 0.0

    warped_frames_data: List[
        Tuple[np.ndarray, np.ndarray, float, float, np.ndarray, np.ndarray, float, float]
    ] = []
    global_peak_depth_disp = 0.0
    peak_frame_idx = 0
    peak_area = -1.0

    for step_i in range(n_steps):
        if has_active_floodplain:
            stage_lut = stage_m_matrix[step_i]
            cur_local_stages = stage_lut[window_hidxs]

            if prev_local_stages is None or not np.array_equal(cur_local_stages, prev_local_stages):
                depth_slots_m = stage_lut[hidx_win] - rem_m_win
                max_depth_m = np.max(depth_slots_m, axis=0)

                if min_depth_m > 0.0:
                    wet_mask = max_depth_m >= min_d_f32
                else:
                    wet_mask = max_depth_m > np.float32(0.0)

                wet_count = int(np.count_nonzero(wet_mask))
                cached_area_km2 = float(wet_count) * pixel_area_m2 * 1e-6

                if wet_count > 0:
                    wet_f32 = wet_mask.astype(np.float32)
                    depth_pos_m = np.where(wet_mask, max_depth_m, np.float32(0.0))
                    cached_max_disp = float(np.max(depth_pos_m)) * unit_scale

                    warped_cov = np.zeros((height_px, width_px), dtype=np.float32)
                    warped_num = np.zeros((height_px, width_px), dtype=np.float32)

                    reproject(
                        source=wet_f32,
                        destination=warped_cov,
                        src_transform=win_transform,
                        src_crs=zarr_crs,
                        dst_transform=dst_transform,
                        dst_crs="EPSG:3857",
                        resampling=Resampling.bilinear,
                        src_nodata=0.0,
                        dst_nodata=0.0,
                    )
                    reproject(
                        source=depth_pos_m,
                        destination=warped_num,
                        src_transform=win_transform,
                        src_crs=zarr_crs,
                        dst_transform=dst_transform,
                        dst_crs="EPSG:3857",
                        resampling=Resampling.bilinear,
                        src_nodata=0.0,
                        dst_nodata=0.0,
                    )

                    cached_alpha = np.clip(warped_cov, 0.0, 1.0)
                    valid_cov = cached_alpha > 1e-3
                    cached_depth_disp = np.zeros((height_px, width_px), dtype=np.float32)
                    cached_depth_disp[valid_cov] = (
                        warped_num[valid_cov] / cached_alpha[valid_cov]
                    ) * unit_scale

                    if road_sampler is not None:
                        (cached_sh_mask, cached_hz_mask, cached_sh_m, cached_hz_m) = (
                            evaluate_frame_road_impacts(
                                sampler=road_sampler,
                                native_max_depth_m=depth_pos_m,
                                vp_shape=(height_px, width_px),
                                ground_res_m=ground_res_m,
                                shallow_thresh_ft=road_shallow_ft,
                                hazard_thresh_ft=road_hazard_ft,
                                min_impact_m=road_min_impact_m,
                            )
                        )
                else:
                    cached_alpha = np.zeros((height_px, width_px), dtype=np.float32)
                    cached_depth_disp = np.zeros((height_px, width_px), dtype=np.float32)
                    cached_max_disp = 0.0
                    cached_sh_mask = np.zeros((height_px, width_px), dtype=bool)
                    cached_hz_mask = np.zeros((height_px, width_px), dtype=bool)
                    cached_sh_m = 0.0
                    cached_hz_m = 0.0

                prev_local_stages = cur_local_stages.copy()

        if cached_max_disp > global_peak_depth_disp:
            global_peak_depth_disp = cached_max_disp
        if cached_area_km2 > peak_area:
            peak_area = cached_area_km2
            peak_frame_idx = step_i

        warped_frames_data.append(
            (
                cached_alpha,
                cached_depth_disp,
                cached_area_km2,
                cached_max_disp,
                cached_sh_mask,
                cached_hz_mask,
                cached_sh_m,
                cached_hz_m,
            )
        )

    vmax_disp = (
        float(vmax_user)
        if (vmax_user is not None and vmax_user > 0.0)
        else choose_nice_vmax(global_peak_depth_disp, units)
    )
    unit_abbr = "ft" if units == "feet" else "m"
    print(
        f"Peak viewport depth: {global_peak_depth_disp:.2f} {unit_abbr} | "
        f"Colorbar scale: 0 - {vmax_disp:.1f}+ {unit_abbr}"
    )

    # Pass 2: Composite depth colormap, dynamic cased/glowing road impacts, HUD, and legend
    edge_rgb = (
        np.array([12.0, 58.0, 148.0], dtype=np.float32)
        if theme == "light"
        else np.array([186.0, 230.0, 253.0], dtype=np.float32)
    )
    inv_vmax = 255.0 / max(vmax_disp, 1e-4)
    roads_active = road_sampler is not None
    rgb_frames: List[Image.Image] = []

    for step_i, meta in enumerate(steps_meta):
        (alpha_grid, depth_disp_grid, area_km2, max_d_disp, sh_mask, hz_mask, sh_m, hz_m) = (
            warped_frames_data[step_i]
        )

        if area_km2 > 0.0:
            norm_idx = np.clip(depth_disp_grid * inv_vmax, 0.0, 255.0).astype(np.int32)
            depth_rgb = cmap_lut[norm_idx]

            a = (alpha_grid * flood_opacity)[..., np.newaxis]
            blended = basemap_np * (1.0 - a) + depth_rgb * a

            rim = (alpha_grid > 0.12) & (alpha_grid < 0.72)
            if np.any(rim):
                blended[rim] = blended[rim] * 0.62 + edge_rgb * 0.38

            if roads_active and (sh_m > 0.0 or hz_m > 0.0):
                blended = composite_road_impacts_onto_frame(
                    blended_rgb_f32=blended, shallow_mask=sh_mask, hazard_mask=hz_mask, zoom=zoom
                )

            frame_img = Image.fromarray(np.clip(blended, 0, 255).astype(np.uint8), mode="RGB")
        else:
            frame_img = basemap_rgb.copy()

        annotated = draw_frame_hud_and_colorbar(
            frame_rgb=frame_img,
            meta=meta,
            step_idx=step_i,
            total_steps=n_steps,
            wet_area_km2=area_km2,
            max_depth_disp=max_d_disp,
            vmax_disp=vmax_disp,
            units=units,
            cmap_lut=cmap_lut,
            ground_res_m=ground_res_m,
            theme=theme,
            nfhl_present=nfhl_present,
            nfhl_opacity=nfhl_opacity,
            roads_active=roads_active,
            road_shallow_m=sh_m,
            road_hazard_m=hz_m,
            road_shallow_ft=road_shallow_ft,
            road_hazard_ft=road_hazard_ft,
        )
        rgb_frames.append(annotated)

    master_palette = build_shared_gif_palette(
        rgb_frames[peak_frame_idx], cmap_lut, basemap_rgb, flood_opacity, nfhl_opacity=nfhl_opacity
    )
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
        f"Saved {n_steps}-frame depth GIF ({size_mb:.2f} MB) -> {output_gif_path} "
        f"in {elapsed:.2f}s ({per_frame_ms} ms/frame)"
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Create an hourly NWM flood depth GIF animation from a HUC8 REM+SRC Zarr store."
    )
    parser.add_argument(
        "-z",
        "--zarr",
        required=True,
        type=Path,
        help="Path to HUC8 REM .zarr store (from build_huc_rem_zarr.py)",
    )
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
        "--units",
        choices=["meters", "feet"],
        default="meters",
        help="Display units for flood depth HUD and colorbar (default: meters)",
    )
    parser.add_argument(
        "--min-depth-m",
        type=float,
        default=0.0,
        help="Minimum depth floor in meters (use 0.030 to match inundation.py 30mm floor; default: 0.0)",
    )
    parser.add_argument(
        "--vmax",
        type=float,
        default=None,
        help="Optional fixed upper depth limit (in --units) for the color scale (auto-scales to event peak if omitted)",
    )
    parser.add_argument(
        "--colormap",
        choices=["water", "hazard", "turbo"],
        default="water",
        help="Depth color ramp: 'water' (cyan->navy), 'hazard' (cyan->blue->magenta), or 'turbo' (default: water)",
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
        help="Basemap color theme: 'light' or 'dark' (default: light)",
    )
    parser.add_argument(
        "--tile-provider",
        choices=["esri", "osm", "carto", "none"],
        default="esri",
        help="Tile source: 'esri' (keyless Gray Canvas), 'osm' (keyless monochrome OSM), 'carto', or 'none'",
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
        default=0.76,
        help="Flood depth overlay opacity 0.0-1.0 so roads and NFHL zones remain visible underneath (default: 0.76)",
    )
    parser.add_argument(
        "--roads-parquet",
        type=Path,
        default=None,
        help="Optional HUC8 OSM roads GeoParquet/Parquet file for dry roads (<0.5 ft) and flood impact highlights",
    )
    parser.add_argument(
        "--road-shallow-ft",
        type=float,
        default=0.5,
        help="Minimum roadway depth in feet for shallow amber/yellow casing highlight (default: 0.5)",
    )
    parser.add_argument(
        "--road-hazard-ft",
        type=float,
        default=1.5,
        help="Minimum roadway depth in feet for hazardous red/coral glow highlight (default: 1.5)",
    )
    parser.add_argument(
        "--road-min-impact-m",
        type=float,
        default=15.0,
        help="Minimum contiguous flooded road stretch in meters required to highlight (suppresses micro-slivers; default: 15.0)",
    )
    parser.add_argument(
        "--road-min-pixel-chord-m",
        type=float,
        default=4.0,
        help="Minimum road chord length in meters inside an isolated 10m HAND pixel to reject corner-grazing slivers (default: 4.0)",
    )
    parser.add_argument(
        "--nfhl-gpkg",
        type=Path,
        default=None,
        help="Optional HUC8 FEMA NFHL GeoPackage (e.g. nfhl_05080002.gpkg) with '100_year' and/or '500_year' layers",
    )
    parser.add_argument(
        "--nfhl-opacity",
        type=float,
        default=0.22,
        help="Fill opacity 0.02-0.85 for the semi-transparent FEMA NFHL flood hazard underlay (default: 0.22)",
    )
    parser.add_argument(
        "-w", "--workers", type=int, default=4, help="Threads for basemap tile fetch (default: 4)"
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    try:
        generate_depth_gif(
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
            min_depth_m=args.min_depth_m,
            units=args.units,
            vmax_user=args.vmax,
            colormap_name=args.colormap,
            roads_parquet=args.roads_parquet,
            road_shallow_ft=args.road_shallow_ft,
            road_hazard_ft=args.road_hazard_ft,
            road_min_impact_m=args.road_min_impact_m,
            road_min_pixel_chord_m=args.road_min_pixel_chord_m,
            nfhl_gpkg=args.nfhl_gpkg,
            nfhl_opacity=args.nfhl_opacity,
            workers=args.workers,
        )
    except ValueError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        sys.exit(1)
