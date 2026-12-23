#!/usr/bin/env python3
"""
Complete Hybrid In-Memory delineate_hydros_and_produce_HAND.py
---------------------------------------------------------------
Executes all HAND/REM production steps in RAM. Intermediate datasets are
flushed to disk strictly at TauDEM C++ process boundaries, and memory objects
are aggressively deleted with `del` and `gc.collect()`.
"""

import argparse
import ctypes
import gc
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio as rio
import rioxarray as rxr
import shapely
import xarray as xr
from convert_to_int16 import convert_raster_file_to_int16_in_memory
from evaluate_crosswalk import evaluate_crosswalk_in_memory
from osgeo import gdal

# Direct In-Memory Module Imports (NQA comments suppress E402 where sys.path modification is required)
from accumulate_headwaters import accumulate_headwaters_in_memory
from add_crosswalk import add_crosswalk_in_memory
from adjust_thalweg_lateral import adjust_thalweg_lateral_in_memory
from filter_catchments_and_add_attributes import filter_catchments_and_add_attributes_in_memory
from heal_bridges_osm import heal_bridges_osm_in_memory
from make_rem import create_rem_in_memory
from make_stages_and_catchlist import (
    make_stages_and_catchlist_in_memory,
    write_catchlist_file,
    write_stages_file,
)
from mask_dem import mask_dem_in_memory
from mitigate_branch_outlet_backpool import mitigate_branch_outlet_backpool_in_memory
from process_buildings_fimpact import process_buildings_fimpact_in_memory
from process_roads_fimpact import process_roads_fimpact_in_memory
from reachID_grid_to_vector_points import reachID_grid_to_vector_points_in_memory
from split_flows import split_flows_in_memory
from unique_pixel_and_allocation import unique_pixel_allocation_in_memory


# --- Setup Python Path for Local Imports (Pre-Import Resolution) ---
SRC_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SRC_DIR.parent

if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

TOOLS_DIR = (PROJECT_ROOT / "tools").resolve()
if str(TOOLS_DIR) not in sys.path:
    sys.path.insert(0, str(TOOLS_DIR))

# Local imports with inline noqa where sys.path dependency exists
from utils.io import write_geodataframe  # noqa: E402
from utils.polygonize_raster import polygonize_in_memory  # noqa: E402
from utils.rasterize_vector import rasterize_vector  # noqa: E402


if hasattr(shapely, "geos_version"):
    print(f"--> GEOS C-library active: {shapely.geos_version_string}")

gdal.UseExceptions()


# --- OPTIMIZATION: Give Freed Memory Back ---
# The GDAL Docker image loads the tcmalloc memory allocator, which by default holds on to freed
# memory. This script runs for a long time, so tell tcmalloc to hand it back right away.
try:
    ctypes.CDLL(None).MallocExtension_SetNumericProperty(
        b"tcmalloc.aggressive_memory_decommit", ctypes.c_size_t(1)
    )
except AttributeError:
    pass  # not running with tcmalloc


# --- OPTIMIZATION: Global GDAL Threading & RAM Caching ---
gdal.SetCacheMax(4096 * 1024 * 1024)  # Use 4GB GDAL Block Cache
os.environ["GDAL_NUM_THREADS"] = "ALL_CPUS"
os.environ["VSI_CACHE"] = "TRUE"

# Multi-threaded compression flags for flushing rasters to disk
TIFF_WRITE_OPTIONS = [
    "COMPRESS=LZW",
    "TILED=YES",
    "BLOCKXSIZE=512",
    "BLOCKYSIZE=512",
    "NUM_THREADS=ALL_CPUS",
    "BIGTIFF=IF_NEEDED",
]

_last_step_time = None


def log_step(message: str) -> None:
    """Logs pipeline step messages with a timestamp and elapsed time."""
    global _last_step_time
    now = time.perf_counter()
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    if _last_step_time is not None:
        elapsed = now - _last_step_time
        mins, secs = divmod(elapsed, 60)
        time_str = f" [Took: {int(mins)}m {secs:.2f}s]" if mins > 0 else f" [Took: {secs:.2f}s]"
    else:
        time_str = ""

    _last_step_time = now
    print(f"[{timestamp}]{time_str} {message}", flush=True)


def load_config_from_env_files() -> dict:
    """Loads all parameters strictly from params_template.env and bash_variables.env.

    Ensures nested variables (like ${inputsDir}) are fully expanded.
    """
    config = {}

    # 1. First, seed base system environment paths so ${inputsDir}, ${srcDir}, etc. can resolve
    config.update(dict(os.environ))
    config.setdefault("projectDir", str(PROJECT_ROOT))
    config.setdefault("srcDir", str(SRC_DIR))
    config.setdefault("toolsDir", str(PROJECT_ROOT / "tools"))

    # Define env files
    env_files = [PROJECT_ROOT / "config" / "params_template.env", SRC_DIR / "bash_variables.env"]

    # 2. Parse key-value pairs from .env files (os.environ takes precedence)
    for env_file in env_files:
        if env_file.is_file():
            with open(env_file, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith("#"):
                        continue
                    m = re.match(r"^(?:export\s+)?([A-Za-z0-9_]+)\s*=\s*(.*)$", line)
                    if m:
                        key = m.group(1).strip()
                        val = m.group(2).rsplit("#", 1)[0].strip().strip('"').strip("'")
                        if key not in os.environ:
                            config[key] = val

    # 3. Resolve nested variable interpolations (e.g. ${inputsDir}/path)
    pattern = re.compile(r"\$\{?([A-Za-z0-9_]+)\}?")
    for _ in range(10):  # Increase depth iterations to handle deeply nested variables
        updated = False
        for k, v in list(config.items()):
            matches = pattern.findall(str(v))
            for var_name in matches:
                if var_name in config:
                    new_v = (
                        str(v)
                        .replace(f"${{{var_name}}}", config[var_name])
                        .replace(f"${var_name}", config[var_name])
                    )
                    if new_v != v:
                        config[k] = new_v
                        v = new_v
                        updated = True
        if not updated:
            break

    return config


# Map GDAL data types to NumPy dtypes
GDAL_TO_NUMPY_DTYPES = {
    gdal.GDT_Byte: np.uint8,
    gdal.GDT_UInt16: np.uint16,
    gdal.GDT_Int16: np.int16,
    gdal.GDT_UInt32: np.uint32,
    gdal.GDT_Int32: np.int32,
    gdal.GDT_Float32: np.float32,
    gdal.GDT_Float64: np.float64,
}


def persist_dataset(
    src_ds,
    dst_path: str,
    srs_wkt: str = None,
    force: bool = True,
    nodata_val: float = None,
    dtype: int = None,
):
    """Flushes rasters to disk, supporting both GDAL Datasets and rioxarray DataArrays."""
    if not force and os.path.exists(dst_path):
        return

    # Handle rioxarray / Xarray DataArray
    if isinstance(src_ds, xr.DataArray):
        out_da = src_ds
        if nodata_val is not None:
            out_da.rio.write_nodata(float(nodata_val), inplace=True)

        out_da.rio.to_raster(
            str(dst_path),
            driver="GTiff",
            compress="LZW",
            tiled=True,
            blockxsize=512,
            blockysize=512,
            num_threads="all_cpus",
            BIGTIFF="IF_NEEDED",
        )
        return

    # Legacy osgeo.gdal Dataset handling
    band = src_ds.GetRasterBand(1)
    if nodata_val is not None:
        band.SetNoDataValue(float(nodata_val))

    driver = gdal.GetDriverByName("GTiff")
    target_dtype = dtype if dtype is not None else band.DataType

    if target_dtype != band.DataType:
        target_np_dtype = GDAL_TO_NUMPY_DTYPES.get(target_dtype, np.int32)
        mem_driver = gdal.GetDriverByName("MEM")

        converted_ds = mem_driver.Create("", src_ds.RasterXSize, src_ds.RasterYSize, 1, target_dtype)
        converted_ds.SetGeoTransform(src_ds.GetGeoTransform())

        if srs_wkt:
            converted_ds.SetProjection(srs_wkt)
        else:
            converted_ds.SetProjection(src_ds.GetProjectionRef())

        converted_band = converted_ds.GetRasterBand(1)
        if nodata_val is not None:
            converted_band.SetNoDataValue(float(nodata_val))

        arr = band.ReadAsArray().astype(target_np_dtype)
        converted_band.WriteArray(arr)

        dst_ds = driver.CreateCopy(str(dst_path), converted_ds, options=TIFF_WRITE_OPTIONS)
        converted_ds = None
    else:
        dst_ds = driver.CreateCopy(str(dst_path), src_ds, options=TIFF_WRITE_OPTIONS)
        if srs_wkt:
            dst_ds.SetProjection(srs_wkt)

    dst_ds.FlushCache()
    dst_ds = None


def run_python_script(script_path: Path, args: list):
    """Executes subprocess scripts with verbose error output."""
    if not script_path.is_file():
        raise FileNotFoundError(f"Required script missing: {script_path}")
    cmd = [sys.executable, str(script_path)] + [str(a) for a in args]
    print(f"--> [Subprocess Exec] {' '.join(str(c) for c in cmd)}")
    import subprocess

    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        print(f"\n==================== SUBPROCESS ERROR ({p.returncode}) ====================")
        print(f"Command: {' '.join(str(c) for c in cmd)}")
        if p.stdout:
            print(f"\n--- STDOUT ---\n{p.stdout.strip()}")
        if p.stderr:
            print(f"\n--- STDERR ---\n{p.stderr.strip()}")
        print("===================================================================\n")
        raise RuntimeError(f"Script error ({p.returncode}) in {script_path.name}")


def gdal_multiply_in_memory(ds_a: gdal.Dataset, ds_b: gdal.Dataset, nodata_val: float = 0) -> gdal.Dataset:
    """
    Multiplies two rasters cell by cell. Replaces gdal_calc.py --calc="A*B".

    Parameters
    ----------
    ds_a : gdal.Dataset
        First raster. The output uses its size, geotransform, and projection.
    ds_b : gdal.Dataset
        Second raster, on the same grid.
    nodata_val : float
        NoData value to set on the output.

    Returns
    -------
    gdal.Dataset
        In-memory Int32 raster.
    """
    arr_a = ds_a.GetRasterBand(1).ReadAsArray().astype(np.int32, copy=False)
    arr_b = ds_b.GetRasterBand(1).ReadAsArray().astype(np.int32, copy=False)

    calc_res = np.multiply(arr_a, arr_b)

    driver = gdal.GetDriverByName("MEM")
    out_ds = driver.Create("", ds_a.RasterXSize, ds_a.RasterYSize, 1, gdal.GDT_Int32)
    out_ds.SetGeoTransform(ds_a.GetGeoTransform())
    out_ds.SetProjection(ds_a.GetProjectionRef())

    band = out_ds.GetRasterBand(1)
    band.SetNoDataValue(int(nodata_val))
    band.WriteArray(calc_res)
    out_ds.FlushCache()

    return out_ds


def rem_zero_mask_rioxarray(
    rem_input, gw_catchments_reaches_input, nodata_val: float = -9999.0
) -> xr.DataArray:
    """
    Replicates dev gdal_calc.py --calc='(A*(A>=0)*(B>0))' --NoDataValue="${ndv}".
    Accepts file paths (str/Path) or existing rioxarray DataArrays.
    """
    # Open rasters with masked=True so NoData pixels become np.nan automatically
    da_rem = (
        rxr.open_rasterio(rem_input, masked=True).squeeze(drop=True)
        if isinstance(rem_input, (str, Path))
        else rem_input
    )
    da_reach = (
        rxr.open_rasterio(gw_catchments_reaches_input).squeeze(drop=True)
        if isinstance(gw_catchments_reaches_input, (str, Path))
        else gw_catchments_reaches_input
    )

    # Mask logic: Inside active catchments (B > 0) & valid REM data
    valid_reach = da_reach > 0
    valid_rem = da_rem.notnull() & (da_rem > -999900.0)

    active_mask = valid_reach & valid_rem

    # Clamp negative values to 0.0 inside active mask, fill background with NoData
    out_da = xr.where(active_mask, np.maximum(da_rem, 0.0), nodata_val)

    # Preserve and register spatial metadata
    out_da = out_da.astype(np.float32)
    out_da.rio.write_crs(da_rem.rio.crs, inplace=True)
    out_da.rio.write_transform(da_rem.rio.transform(), inplace=True)
    out_da.rio.write_nodata(float(nodata_val), inplace=True)

    return out_da


def _to_dataarray(val, masked: bool = True) -> xr.DataArray:
    """Helper to convert paths, GDAL datasets, or Xarray Datasets into a 2D DataArray."""
    if isinstance(val, gdal.Dataset):
        val = val.GetDescription()

    if isinstance(val, (str, Path)):
        da = rxr.open_rasterio(val, masked=masked).squeeze(drop=True)
    else:
        da = val

    # If open_rasterio produced a Dataset container, extract its DataArray
    if isinstance(da, xr.Dataset):
        da = da.to_dataarray().squeeze(drop=True)

    return da


def heal_hand_rioxarray(
    rem_input, dem_input, thalweg_cond_input, nodata_val: float = -9999.0
) -> xr.DataArray:
    """
    Replicates gdal_heal_hand_in_memory: calc_res = arr_r + (arr_d - arr_t).
    Safely accepts file paths, GDAL Datasets, Xarray Datasets, or DataArrays.
    """
    da_rem = _to_dataarray(rem_input, masked=True)
    da_dem = _to_dataarray(dem_input, masked=True)
    da_thalweg = _to_dataarray(thalweg_cond_input, masked=True)

    # Vectorized computation where REM is valid
    valid = da_rem.notnull() & (da_rem != float(nodata_val))
    calc_res = xr.where(valid, da_rem + (da_dem - da_thalweg), nodata_val)

    # Preserve spatial metadata
    calc_res = calc_res.astype(np.float32)
    calc_res.rio.write_crs(da_rem.rio.crs, inplace=True)
    calc_res.rio.write_transform(da_rem.rio.transform(), inplace=True)
    calc_res.rio.write_nodata(float(nodata_val), inplace=True)

    return calc_res


def delineate_and_produce_hand(
    level: str,
    huc_number: str,
    temp_huc_dir: str,
    temp_branch_dir: str,
    current_branch_id: str,
    branch_zero_id: str,
    ndv: float,
):
    """
    Delineates the streams and catchments of one branch and produces its HAND, rating curves, hydroTable,
    and bridge, road, and building impacts. Replaces delineate_hydros_and_produce_HAND.sh.

    Parameters
    ----------
    level : str
        Processing level: "unit" for branch zero or "branch" for a level path branch.
    huc_number : str
        HUC8 number.
    temp_huc_dir : str
        Path to the HUC's temp directory, with the HUC-level inputs.
    temp_branch_dir : str
        Path to the branch's temp directory, with the branch-level inputs. All outputs are written here.
    current_branch_id : str
        Branch ID.
    branch_zero_id : str
        Branch zero ID.
    ndv : float
        NoData value of the DEM.
    """

    cfg = load_config_from_env_files()

    srcDir = Path(cfg.get("srcDir", str(SRC_DIR)))
    tempHucDataDir = Path(temp_huc_dir)
    tempCurrentBranchDataDir = Path(temp_branch_dir)
    tempCurrentBranchDataDir.mkdir(parents=True, exist_ok=True)

    taudemDir = Path(os.environ["taudemDir"])
    taudemDir2 = Path(os.environ["taudemDir2"])
    evaluate_crosswalk = os.environ["evaluateCrosswalk"]

    def get_req(key: str, cast_type=str):
        """Strict parameter lookup from env config."""
        if key not in cfg:
            raise KeyError(
                f"CRITICAL ERROR: Parameter '{key}' was not found in params_template.env or bash_variables.env!"
            )
        val = cfg[key]
        if cast_type == bool:
            return val.lower() == "true"
        return cast_type(val)

    # Core Parameters (Extracted strictly from env files)
    ncores_fd = get_req("ncores_fd", str)
    ncores_gw = get_req("ncores_gw", str)
    mask_leveed_area_toggle = get_req("mask_leveed_area_toggle", str)
    branch_id_attribute = get_req("branch_id_attribute", str)
    levee_id_attribute = get_req("levee_id_attribute", str)
    thalweg_lateral_elev_threshold = get_req("thalweg_lateral_elev_threshold", float)

    # Step 9 Splitting & Spatial Parameters
    max_split_distance_meters = get_req("max_split_distance_meters", float)
    slope_min = get_req("slope_min", float)
    lakes_buffer_dist_meters = get_req("lakes_buffer_dist_meters", float)

    # Rating Curve Parameters
    stage_min_meters = get_req("stage_min_meters", float)
    stage_interval_meters = get_req("stage_interval_meters", float)
    stage_max_meters = get_req("stage_max_meters", float)
    is_healed_hand = get_req("healed_hand_hydrocondition", bool)
    manning_n = get_req("manning_n", float)
    min_catchment_area = get_req("min_catchment_area", float)
    min_stream_length = get_req("min_stream_length", float)

    # Model/Crosswalk Paths & Slopes
    iris_sword_slope = get_req("iris_sword_slope", str)
    hfab_ransac_slope = get_req("hfab_ransac_slope", str)

    huc2Identifier = int(huc_number[:2]) if huc_number and len(huc_number) >= 2 else 0

    if level == "branch":
        b_arg = tempCurrentBranchDataDir / f"nwm_subset_streams_levelPaths_{current_branch_id}.parquet"
        z_arg = (
            tempCurrentBranchDataDir / f"nwm_catchments_proj_subset_levelPaths_{current_branch_id}.parquet"
        )
    else:
        b_arg = tempHucDataDir / "nwm_subset_streams.gpkg"
        z_arg = tempHucDataDir / "nwm_catchments_proj_subset.gpkg"

    wbd8_clp_file = tempHucDataDir / "wbd8_clp.gpkg"

    # Load vector datasets
    # These HUC-level geopackages are being read using the fiona engine because
    # the pyogrio + arrow engine was giving random segmentation faults that
    # we think may be due to many branches trying to read the same GPKG.
    # See issue #1376 for details.
    wbd8_gdf = gpd.read_file(wbd8_clp_file, engine="fiona")

    if os.path.splitext(b_arg)[-1].lower() == '.parquet':
        nwm_streams_gdf = gpd.read_parquet(b_arg)
    else:
        nwm_streams_gdf = gpd.read_file(b_arg, engine="fiona")

    osm_bridges_path = tempHucDataDir / "osm_bridges_subset.gpkg"

    buildings_subset_path = tempHucDataDir / "buildings_subset.parquet"
    process_buildings = get_req("process_buildings_fimpact", bool)
    buildings_gdf = (
        gpd.read_parquet(buildings_subset_path)
        if process_buildings and buildings_subset_path.is_file()
        else None
    )

    # --- 1. MASK LEVEE-PROTECTED AREAS FROM DEM (In-Memory Python) ---
    dem_meters_tif = tempCurrentBranchDataDir / f"dem_meters_{current_branch_id}.tif"
    ds_dem = gdal.Open(str(dem_meters_tif))
    srs_wkt = ds_dem.GetProjectionRef()

    levee_subset = tempHucDataDir / "LeveeProtectedAreas_subset.gpkg"
    levee_levelpaths_csv = tempHucDataDir / "levee_levelpaths.csv"

    if mask_leveed_area_toggle == "True" and levee_subset.is_file():
        log_step(f"--> [Step 1] Mask levee-protected areas (In-Memory) {huc_number} {current_branch_id}")

        masked_dem_array, dem_profile = mask_dem_in_memory(
            dem_filename=str(dem_meters_tif),
            nld_filename=str(levee_subset),
            catchments_filename=str(z_arg),
            levee_id_attribute=levee_id_attribute,
            branch_id_attribute=branch_id_attribute,
            branch_id=current_branch_id,
            branch_zero_id=branch_zero_id,
            levee_levelpaths=str(levee_levelpaths_csv) if levee_levelpaths_csv.is_file() else None,
        )

        dem_profile.update(BIGTIFF="YES", compress="LZW", tiled=True)
        with rio.open(dem_meters_tif, "w", **dem_profile) as dst:
            dst.write(masked_dem_array, 1)
        del masked_dem_array

        # Re-open modified dataset for downstream GDAL operations
        ds_dem = None
        ds_dem = gdal.Open(str(dem_meters_tif))

    # --- 2. D8 FLOW ACCUMULATIONS (In-Memory pyflwdir) ---
    log_step(f"--> [Step 2] D8 Flow Accumulations (In-Memory pyflwdir) {huc_number} {current_branch_id}")
    ds_flowdir = gdal.Open(
        str(tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_{current_branch_id}.tif")
    )

    hw_file = tempCurrentBranchDataDir / f"headwaters_{current_branch_id}.tif"
    ds_headwaters = gdal.Open(str(hw_file)) if hw_file.is_file() else None

    ds_flowaccum, ds_streams = accumulate_headwaters_in_memory(
        flow_dir_ds=ds_flowdir, headwaters_ds=ds_headwaters, threshold=1
    )
    if ds_headwaters:
        ds_headwaters = None

    # Only TauDEM needs flow accumulation, so write it now and free the memory
    # Flow Accumulation: NoData = -32768.0, Int32 (Matches Base)
    persist_dataset(
        ds_flowaccum,
        tempCurrentBranchDataDir / f"flowaccum_d8_burned_filled_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=-32768.0,
        dtype=gdal.GDT_Int32,
    )
    ds_flowaccum = None

    # --- 3. PREPROCESSING FOR LATERAL THALWEG (In-Memory Python) ---
    log_step(
        f"--> [Step 3] Preprocessing for lateral thalweg adjustment (In-Memory) {huc_number} {current_branch_id}"
    )
    ds_stream_ids, ds_allo, ds_dist = unique_pixel_allocation_in_memory(
        stream_pixels_ds=ds_streams, temp_dir=str(tempCurrentBranchDataDir)
    )

    # Stream Pixel IDs & Allocation: NoData = -32768.0, Float64 (Matches Base)
    persist_dataset(
        ds_stream_ids,
        tempCurrentBranchDataDir / f"demDerived_streamPixels_ids_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=-32768.0,
        dtype=gdal.GDT_Float64,
    )
    ds_stream_ids = None

    # --- 4. ADJUST THALWEG LATERAL MINIMUM (In-Memory Python) ---
    log_step(
        f"--> [Step 4] Performing lateral thalweg adjustment (In-Memory) {huc_number} {current_branch_id}"
    )
    ds_dem_adj = adjust_thalweg_lateral_in_memory(
        dem_ds=ds_dem,
        stream_pixels_ds=ds_streams,
        allocation_ds=ds_allo,
        distance_ds=ds_dist,
        distance_threshold=50.0,
        elev_threshold=float(thalweg_lateral_elev_threshold),
    )

    # Allocation and distance aren't used after this step, so write them now and free the memory
    persist_dataset(
        ds_allo,
        tempCurrentBranchDataDir / f"demDerived_streamPixels_ids_{current_branch_id}_allo.tif",
        srs_wkt,
        nodata_val=-32768.0,
        dtype=gdal.GDT_Float64,
    )
    persist_dataset(
        ds_dist,
        tempCurrentBranchDataDir / f"demDerived_streamPixels_ids_{current_branch_id}_dist.tif",
        srs_wkt,
        nodata_val=-32768.0,
        dtype=gdal.GDT_Float32,
    )
    ds_allo = None
    ds_dist = None
    gc.collect()

    # --- 5. MASK BURNED DEM FOR STREAMS ONLY (In-Memory GDAL) ---
    log_step(f"--> [Step 5] Mask Burned DEM for Thalweg Only (In-Memory) {huc_number} {current_branch_id}")
    ds_flows = gdal_multiply_in_memory(ds_flowdir, ds_streams, nodata_val=0)

    # TAUDEM C++ BOUNDARY FLUSH
    # Elevation grids: NoData = -999999.0, Float32
    persist_dataset(
        ds_dem,
        tempCurrentBranchDataDir / f"dem_meters_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=-999999.0,
        dtype=gdal.GDT_Float32,
    )
    persist_dataset(
        ds_dem_adj,
        tempCurrentBranchDataDir / f"dem_lateral_thalweg_adj_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=-999999.0,
        dtype=gdal.GDT_Float32,
    )
    persist_dataset(
        ds_flows,
        tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_flows_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=0,
        dtype=gdal.GDT_Int32,
    )
    # Stream Pixels: Background is 0, NoData = -32768.0, Int32
    persist_dataset(
        ds_streams,
        tempCurrentBranchDataDir / f"demDerived_streamPixels_{current_branch_id}.tif",
        srs_wkt,
        nodata_val=-32768.0,
        dtype=gdal.GDT_Int32,
    )

    # FREE STEP 1-5 RASTER MEMORY
    ds_flowdir = None
    ds_dem = None
    ds_dem_adj = None
    ds_flows = None
    ds_streams = None  # step 14 reads it back from disk
    gc.collect()

    # --- 6. FLOW CONDITION STREAMS (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 6] Flow Condition Thalweg {huc_number} {current_branch_id}")

    dem_cond_tif = tempCurrentBranchDataDir / f"dem_thalwegCond_{current_branch_id}.tif"

    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "flowdircond",
            "-t",
            taudemDir,
            "-p",
            tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_flows_{current_branch_id}.tif",
            "-z",
            tempCurrentBranchDataDir / f"dem_lateral_thalweg_adj_{current_branch_id}.tif",
            "-zfdc",
            dem_cond_tif,
        ],
    )
    ds_dem_cond = gdal.Open(str(dem_cond_tif))

    # --- 7. D8 SLOPES (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 7] D8 Slopes from DEM {huc_number} {current_branch_id}")
    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "d8flowdir",
            "-n",
            ncores_fd,
            "-t",
            taudemDir2,
            "-fel",
            tempCurrentBranchDataDir / f"dem_lateral_thalweg_adj_{current_branch_id}.tif",
            "-sd8",
            tempCurrentBranchDataDir / f"slopes_d8_dem_meters_{current_branch_id}.tif",
        ],
    )

    # --- 8. STREAMNET FOR REACHES (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 8] Stream Net for Reaches {huc_number} {current_branch_id}")
    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "streamnet",
            "-t",
            taudemDir,
            "-p",
            tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_{current_branch_id}.tif",
            "-fel",
            tempCurrentBranchDataDir / f"dem_thalwegCond_{current_branch_id}.tif",
            "-ad8",
            tempCurrentBranchDataDir / f"flowaccum_d8_burned_filled_{current_branch_id}.tif",
            "-src",
            tempCurrentBranchDataDir / f"demDerived_streamPixels_{current_branch_id}.tif",
            "-ord",
            tempCurrentBranchDataDir / f"streamOrder_{current_branch_id}.tif",
            "-tree",
            tempCurrentBranchDataDir / f"treeFile_{current_branch_id}.txt",
            "-coord",
            tempCurrentBranchDataDir / f"coordFile_{current_branch_id}.txt",
            "-w",
            tempCurrentBranchDataDir / f"sn_catchments_reaches_{current_branch_id}.tif",
            "-net",
            tempCurrentBranchDataDir / f"demDerived_reaches_{current_branch_id}.shp",
        ],
    )

    # --- Step 9: In-Memory Stream Splitting ---
    log_step(f"--> [Step 9] Splitting flows in-memory for branch {current_branch_id}")

    flows_path = tempCurrentBranchDataDir / f"demDerived_reaches_{current_branch_id}.shp"
    dem_path = tempCurrentBranchDataDir / f"dem_thalwegCond_{current_branch_id}.tif"
    split_flows_path = tempCurrentBranchDataDir / f"demDerived_reaches_split_{current_branch_id}.gpkg"
    split_points_path = tempCurrentBranchDataDir / f"demDerived_reaches_split_points_{current_branch_id}.gpkg"
    lakes_file = tempHucDataDir / "nwm_lakes_proj_subset.gpkg"

    flows_gdf = gpd.read_file(flows_path, engine="pyogrio")
    # HUC-level geopackage, so it is read using the fiona engine (see issue #1376)
    lakes_gdf = gpd.read_file(lakes_file, engine="fiona") if lakes_file.is_file() else None

    with rio.open(dem_path) as dem_dataset:
        split_flows_gdf, split_points_gdf = split_flows_in_memory(
            flows_gdf=flows_gdf,
            dem_dataset=dem_dataset,
            wbd8_gdf=wbd8_gdf,
            nwm_streams_gdf=nwm_streams_gdf,
            lakes_gdf=lakes_gdf,
            max_length=float(max_split_distance_meters),
            slope_min=float(slope_min),
            lakes_buffer_input=float(lakes_buffer_dist_meters),
        )

    split_flows_gdf.to_file(split_flows_path, driver="GPKG", engine="pyogrio", index=False)
    split_points_gdf.to_file(split_points_path, driver="GPKG", engine="pyogrio", index=False)

    del flows_gdf, lakes_gdf
    gc.collect()

    # --- 10. GAGE WATERSHED FOR REACHES (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 10] Gage Watershed for Reaches {huc_number} {current_branch_id}")
    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "gagewatershed",
            "-n",
            ncores_gw,
            "-t",
            taudemDir,
            "-p",
            tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_{current_branch_id}.tif",
            "-gw",
            tempCurrentBranchDataDir / f"gw_catchments_reaches_{current_branch_id}.tif",
            "-o",
            tempCurrentBranchDataDir / f"demDerived_reaches_split_points_{current_branch_id}.gpkg",
            "-id",
            tempCurrentBranchDataDir / f"idFile_{current_branch_id}.txt",
        ],
    )

    # --- Step 11: VECTORIZE FEATURE ID CENTROIDS (In-Memory) ---
    log_step(f"--> [Step 11] Vectorize Pixel Centroids in-memory {huc_number} {current_branch_id}")

    stream_pixels_tif = tempCurrentBranchDataDir / f"demDerived_streamPixels_{current_branch_id}.tif"
    flows_points_gpkg = tempCurrentBranchDataDir / f"flows_points_pixels_{current_branch_id}.gpkg"

    with rio.open(stream_pixels_tif) as src_stream_pixels:
        flows_pts_gdf = reachID_grid_to_vector_points_in_memory(
            raster=src_stream_pixels, index_option="featureID", output_points_filename=str(flows_points_gpkg)
        )

    if flows_pts_gdf is None or flows_pts_gdf.empty:
        raise ValueError(
            f"[Step 11 ERROR] flows_points_pixels_{current_branch_id}.gpkg is empty! "
            "Check demDerived_streamPixels.tif generation."
        )

    del flows_pts_gdf
    gc.collect()

    # --- 12. GAGE WATERSHED FOR PIXELS (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 12] Gage Watershed for Pixels {huc_number} {current_branch_id}")
    gw_pixels_tif = tempCurrentBranchDataDir / f"gw_catchments_pixels_{current_branch_id}.tif"
    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "gagewatershed",
            "-n",
            ncores_gw,
            "-t",
            taudemDir,
            "-p",
            tempCurrentBranchDataDir / f"flowdir_d8_burned_filled_{current_branch_id}.tif",
            "-gw",
            gw_pixels_tif,
            "-o",
            tempCurrentBranchDataDir / f"flows_points_pixels_{current_branch_id}.gpkg",
            "-id",
            tempCurrentBranchDataDir / f"idFile_{current_branch_id}.txt",
        ],
    )
    ds_gw_catchments_pixels = gdal.Open(str(gw_pixels_tif))

    # --- Step 13: CATCH AND MITIGATE BRANCH OUTLET BACKPOOL ERROR ---
    log_step(
        f"--> [Step 13] Catching and mitigating branch outlet backpool issue {huc_number} {current_branch_id}"
    )

    cp_tif_path = tempCurrentBranchDataDir / f"gw_catchments_pixels_{current_branch_id}.tif"
    cr_tif_path = tempCurrentBranchDataDir / f"gw_catchments_reaches_{current_branch_id}.tif"
    dem_tif_path = tempCurrentBranchDataDir / f"dem_thalwegCond_{current_branch_id}.tif"

    with rio.open(cp_tif_path) as cp_ds, rio.open(cr_tif_path) as cr_ds, rio.open(dem_tif_path) as dem_ds:
        split_flows_gdf, split_points_gdf, masked_cr_arr, masked_cp_arr = (
            mitigate_branch_outlet_backpool_in_memory(
                catchment_pixels_ds=cp_ds,
                catchment_reaches_ds=cr_ds,
                split_flows_gdf=split_flows_gdf,
                split_points_gdf=split_points_gdf,
                nwm_streams_gdf=nwm_streams_gdf,
                dem_dataset=dem_ds,
                branch_dir=str(tempCurrentBranchDataDir),
                slope_min=float(slope_min),
                calculate_stats=True,
                dry_run=False,
            )
        )

        for path, arr, ds in [(cr_tif_path, masked_cr_arr, cr_ds), (cp_tif_path, masked_cp_arr, cp_ds)]:
            profile = ds.profile.copy()
            profile.update(BIGTIFF="YES")
            with rio.open(path, "w", **profile) as dst:
                dst.write(arr, 1)

    split_flows_gdf.to_file(split_flows_path, driver="GPKG", engine="pyogrio", index=False)
    split_points_gdf.to_file(split_points_path, driver="GPKG", engine="pyogrio", index=False)

    del split_points_gdf, masked_cr_arr, masked_cp_arr, arr
    gc.collect()

    # Re-open modified GDAL handle after Step 13 mitigation
    ds_gw_catchments_pixels = None
    ds_gw_catchments_pixels = gdal.Open(str(cp_tif_path))

    # --- STEP 14: CREATE REM IN MEMORY ---
    log_step(f"--> [Step 14] D8 REM (In-Memory) {huc_number} {current_branch_id}")

    ds_gw_catchments_pixels = gdal.Open(
        str(tempCurrentBranchDataDir / f"gw_catchments_pixels_{current_branch_id}.tif")
    )
    ds_streams = gdal.Open(str(tempCurrentBranchDataDir / f"demDerived_streamPixels_{current_branch_id}.tif"))

    dem_ndv = ds_dem_cond.GetRasterBand(1).GetNoDataValue()
    if dem_ndv is None or dem_ndv == 0.0:
        dem_ndv = -999999.0

    ds_rem = create_rem_in_memory(
        dem_ds=ds_dem_cond,
        pixel_watersheds_ds=ds_gw_catchments_pixels,
        thalweg_ds=ds_streams,
        nodata_val=dem_ndv,
    )

    # FIX: Ensure output in-memory GDAL band has explicit NoData set
    if isinstance(ds_rem, gdal.Dataset):
        ds_rem.GetRasterBand(1).SetNoDataValue(float(dem_ndv))

    rem_tif_path = tempCurrentBranchDataDir / f"rem_{current_branch_id}.tif"
    persist_dataset(ds_rem, rem_tif_path, srs_wkt, force=True, nodata_val=dem_ndv)

    # --- 15. ZERO & MASK REM TO CATCHMENTS (In-Memory GDAL) ---
    log_step(
        f"--> [Step 15] Bring negative values in REM to zero and mask (In-Memory) {huc_number} {current_branch_id}"
    )
    ds_gw_reach = tempCurrentBranchDataDir / f"gw_catchments_reaches_{current_branch_id}.tif"

    # Matches dev gdal_calc.py with Float32 output and NoData = ndv (-9999.0)
    ds_rem_zero = rem_zero_mask_rioxarray(rem_tif_path, ds_gw_reach, nodata_val=ndv)
    ds_rem_zero.rio.to_raster(
        tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif",
        compress="LZW",
        tiled=True,
        num_threads="all_cpus",
    )

    ds_rem = None
    ds_gw_reach = None
    ds_gw_catchments_pixels = None
    ds_streams = None
    gc.collect()

    # --- 16. RASTERIZE LANDSEA POLYGON ---
    landsea_subset = tempHucDataDir / "LandSea_subset.gpkg"
    landsea_tif = tempCurrentBranchDataDir / f"LandSea_subset_{current_branch_id}.tif"
    if landsea_subset.is_file():
        log_step(f"--> [Step 16] Rasterize ocean/Glake polygon {huc_number} {current_branch_id}")
        rasterize_vector(
            vector_path_or_gdf=str(landsea_subset),
            template_raster_path=str(rem_tif_path),
            output_raster_path=str(landsea_tif),
            burn_value=ndv,
            init_value=1,
        )

    # --- 17. POLYGONIZE REACH WATERSHEDS (In-Memory) ---
    log_step(f"--> [Step 17] Polygonize Reach Watersheds in-memory {huc_number} {current_branch_id}")

    cr_tif_path = tempCurrentBranchDataDir / f"gw_catchments_reaches_{current_branch_id}.tif"
    catchments_gpkg = tempCurrentBranchDataDir / f"gw_catchments_reaches_{current_branch_id}.gpkg"

    catch_gdf = polygonize_in_memory(
        input_raster=str(cr_tif_path), field_name="HydroID", connectivity=8, output_file=str(catchments_gpkg)
    )

    # --- Step 18: PROCESS CATCHMENTS AND MODEL STREAMS STEP 1 ---
    log_step(f"--> [Step 18] Filter catchments and add attributes {huc_number} {current_branch_id}")

    out_catchments_parquet = (
        tempCurrentBranchDataDir
        / f"gw_catchments_reaches_filtered_addedAttributes_{current_branch_id}.parquet"
    )
    out_flows_parquet = (
        tempCurrentBranchDataDir / f"demDerived_reaches_split_filtered_{current_branch_id}.parquet"
    )

    filt_catch_gdf, filt_flows_gdf = filter_catchments_and_add_attributes_in_memory(
        catchments_gdf=catch_gdf, flows_gdf=split_flows_gdf, wbd_gdf=wbd8_gdf, huc_code=huc_number
    )

    # Persist to disk for external tools (usgs_gage_crosswalk, etc.)
    write_geodataframe(filt_catch_gdf, out_catchments_parquet, index=False)
    write_geodataframe(filt_flows_gdf, out_flows_parquet, index=False)

    # --- 19. RASTERIZE FILTERED CATCHMENTS ---
    log_step(f"--> [Step 19] Rasterize filtered catchments {huc_number} {current_branch_id}")
    rasterize_vector(
        vector_path_or_gdf=filt_catch_gdf,
        template_raster_path=str(tempCurrentBranchDataDir / f"rem_{current_branch_id}.tif"),
        output_raster_path=str(
            tempCurrentBranchDataDir
            / f"gw_catchments_reaches_filtered_addedAttributes_{current_branch_id}.tif"
        ),
        attribute="HydroID",
        init_value=0,
        nodata=0,  # Explicitly registers NoData metadata tag=0 in GDAL band profile
        dtype=np.int32,  # Ensures 32-bit signed integer space for global HydroIDs
    )

    # --- 20. MASK SLOPE TO CATCHMENTS ---
    log_step(f"--> [Step 20] Mask slopes to catchments {huc_number} {current_branch_id}")

    slopes_path = tempCurrentBranchDataDir / f"slopes_d8_dem_meters_{current_branch_id}.tif"
    catch_path = (
        tempCurrentBranchDataDir / f"gw_catchments_reaches_filtered_addedAttributes_{current_branch_id}.tif"
    )

    ds_slopes = gdal.Open(str(slopes_path))
    ds_catch_filt = gdal.Open(str(catch_path))

    slp_ndv = ds_slopes.GetRasterBand(1).GetNoDataValue()
    slp_arr = ds_slopes.GetRasterBand(1).ReadAsArray().astype(np.float32)
    cat_arr = ds_catch_filt.GetRasterBand(1).ReadAsArray().astype(np.int32)

    # Preserve physical slope where catchment ID > 0, set outside to NoData. Cells where TauDEM has no
    # slope (e.g., next to a masked levee-protected area) also stay NoData, so step 24 skips them.
    masked_slopes = np.where((cat_arr > 0) & (slp_arr != slp_ndv), slp_arr, ndv).astype(np.float32)

    driver = gdal.GetDriverByName("MEM")
    ds_slopes_masked = driver.Create("", ds_slopes.RasterXSize, ds_slopes.RasterYSize, 1, gdal.GDT_Float32)
    ds_slopes_masked.SetGeoTransform(ds_slopes.GetGeoTransform())
    ds_slopes_masked.SetProjection(ds_slopes.GetProjectionRef())

    band = ds_slopes_masked.GetRasterBand(1)
    band.SetNoDataValue(float(ndv))
    band.WriteArray(masked_slopes)
    ds_slopes_masked.FlushCache()

    persist_dataset(
        ds_slopes_masked,
        tempCurrentBranchDataDir / f"slopes_d8_dem_meters_masked_{current_branch_id}.tif",
        srs_wkt,
        force=True,
    )

    ds_slopes = None
    ds_catch_filt = None
    ds_slopes_masked = None
    del slp_arr, cat_arr, masked_slopes, band
    gc.collect()

    # --- Step 21: MAKE CATCHMENT AND STAGE FILES (In-Memory) ---
    log_step(
        f"--> [Step 21] Generate Catchment List and Stage List Files in-memory {huc_number} {current_branch_id}"
    )

    catch_list_txt = tempCurrentBranchDataDir / f"catch_list_{current_branch_id}.txt"
    stage_txt = tempCurrentBranchDataDir / f"stage_{current_branch_id}.txt"

    reach_parquet = (
        tempCurrentBranchDataDir / f"demDerived_reaches_split_filtered_{current_branch_id}.parquet"
    )

    if not reach_parquet.exists():
        raise FileNotFoundError(
            f"CRITICAL PARITY FAILURE: Required driving reach file missing in temp dir: {reach_parquet}"
        )

    filt_flows_gdf = gpd.read_parquet(reach_parquet)

    catchlist_df, stage_list = make_stages_and_catchlist_in_memory(
        catchments=filt_catch_gdf,
        flows=filt_flows_gdf,
        stages_min=float(stage_min_meters),
        stages_interval=float(stage_interval_meters),
        stages_max=float(stage_max_meters),
    )

    write_catchlist_file(catchlist_df, str(catch_list_txt))
    write_stages_file(stage_list, str(stage_txt))
    del stage_list
    gc.collect()

    # --- 22. MASK REM RASTER TO REMOVE OCEAN AREAS ---
    if landsea_tif.is_file():
        log_step(
            f"--> [Step 22] Additional masking to REM raster to remove ocean/Glake areas {huc_number} {current_branch_id}"
        )
        da_landsea = rxr.open_rasterio(landsea_tif).squeeze(drop=True)
        da_rem = ds_rem_zero

        # Keep REM where it is valid and not ocean/Glake; everything else becomes ndv
        ds_rem_zero = xr.where((da_landsea != ndv) & (da_rem != ndv), da_rem, ndv).astype(np.float32)
        ds_rem_zero.rio.write_crs(da_rem.rio.crs, inplace=True)
        ds_rem_zero.rio.write_transform(da_rem.rio.transform(), inplace=True)

        persist_dataset(
            ds_rem_zero,
            tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif",
            srs_wkt,
            nodata_val=ndv,
        )
        del da_landsea, da_rem
        gc.collect()

    # --- 23. HEAL HAND (NON-BRANCH ZERO) ---
    if is_healed_hand and current_branch_id != branch_zero_id:
        log_step(
            f"--> [Step 23] Healed HAND to Remove Hydro-conditioning Artifacts {huc_number} {current_branch_id}"
        )
        ds_dem_orig = gdal.Open(str(tempCurrentBranchDataDir / f"dem_meters_{current_branch_id}.tif"))
        ds_rem_zero = heal_hand_rioxarray(ds_rem_zero, ds_dem_orig, ds_dem_cond, nodata_val=ndv)
        persist_dataset(
            ds_rem_zero, tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif", srs_wkt
        )
        ds_dem_orig = None

    ds_dem_cond = None
    ds_rem_zero = None
    gc.collect()

    # --- 24. HYDRAULIC PROPERTIES (TauDEM C++ Subprocess) ---
    log_step(f"--> [Step 24] Sample reach averaged parameters {huc_number} {current_branch_id}")
    run_python_script(
        srcDir / "run_taudem_subprocess.py",
        [
            "catchhydrogeo",
            "-t",
            taudemDir,
            "-hand",
            tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif",
            "-catch",
            tempCurrentBranchDataDir
            / f"gw_catchments_reaches_filtered_addedAttributes_{current_branch_id}.tif",
            "-catchlist",
            tempCurrentBranchDataDir / f"catch_list_{current_branch_id}.txt",
            "-slp",
            tempCurrentBranchDataDir / f"slopes_d8_dem_meters_masked_{current_branch_id}.tif",
            "-H",
            tempCurrentBranchDataDir / f"stage_{current_branch_id}.txt",
            "-table",
            tempCurrentBranchDataDir / f"src_base_{current_branch_id}.csv",
        ],
    )

    # --- Step 25: FINALIZE CATCHMENTS AND MODEL STREAMS (In-Memory) ---
    log_step(
        f"--> [Step 25] Finalize catchments and model streams in-memory {huc_number} {current_branch_id}"
    )

    src_base_csv = tempCurrentBranchDataDir / f"src_base_{current_branch_id}.csv"
    small_segs_csv = tempCurrentBranchDataDir / f"small_segments_{current_branch_id}.csv"

    out_catch_path = (
        tempCurrentBranchDataDir
        / f"gw_catchments_reaches_filtered_addedAttributes_crosswalked_{current_branch_id}.parquet"
    )
    out_flows_path = (
        tempCurrentBranchDataDir
        / f"demDerived_reaches_split_filtered_addedAttributes_crosswalked_{current_branch_id}.parquet"
    )
    out_src_full_path = tempCurrentBranchDataDir / f"src_full_crosswalked_{current_branch_id}.csv"
    out_src_json_path = tempCurrentBranchDataDir / f"src_{current_branch_id}.json"
    out_cross_path = tempCurrentBranchDataDir / f"crosswalk_table_{current_branch_id}.csv"
    out_hydro_path = tempCurrentBranchDataDir / f"hydroTable_{current_branch_id}.csv"

    src_base_df = pd.read_csv(src_base_csv, dtype=object)

    # Enforce float64 precision on slope datasets matching dev calculation precision
    iris_df = pd.read_parquet(iris_sword_slope).rename(
        columns={"slope_iris_sword": "SLOPE_IRIS_SWORD", "id": "feature_id"}
    )
    iris_df["SLOPE_IRIS_SWORD"] = iris_df["SLOPE_IRIS_SWORD"].astype(np.float64)

    hfab_slopes_df = pd.read_parquet(hfab_ransac_slope)[["id", "slope_m_per_m"]].rename(
        columns={"id": "feature_id", "slope_m_per_m": "SLOPE_HFAB"}
    )
    hfab_slopes_df["SLOPE_HFAB"] = hfab_slopes_df["SLOPE_HFAB"].astype(np.float64)

    (
        cross_catch_gdf,
        cross_flows_gdf,
        src_full_df,
        src_crosswalk_df,
        hydro_table_df,
        src_json_dict,
        sml_segs_df,
    ) = add_crosswalk_in_memory(
        input_catchments=filt_catch_gdf,
        input_flows=filt_flows_gdf,
        input_src_base=src_base_df,
        input_huc=wbd8_gdf,
        input_nwmflows=nwm_streams_gdf,
        iris_df=iris_df,
        hfab_slopes_df=hfab_slopes_df,
        mannings_n=float(manning_n),
        min_catchment_area=float(min_catchment_area),
        min_stream_length=float(min_stream_length),
        huc_id=huc_number,
    )
    del iris_df, hfab_slopes_df  # nationwide tables, not used again

    if len(sml_segs_df) > 0:
        sml_segs_df.to_csv(small_segs_csv, index=False)

    write_geodataframe(cross_catch_gdf, out_catch_path, index=False)
    write_geodataframe(cross_flows_gdf, out_flows_path, index=False)

    output_catchments_fileName_gpkg = os.path.splitext(out_catch_path)[0] + '.gpkg'
    write_geodataframe(cross_catch_gdf, output_catchments_fileName_gpkg, layer='catchments', index=False)

    src_full_df.to_csv(out_src_full_path, index=False)
    src_crosswalk_df.to_csv(out_cross_path, index=False)
    hydro_table_df.to_csv(out_hydro_path, index=False)

    with open(out_src_json_path, "w", encoding="utf-8") as f:
        json.dump(src_json_dict, f, sort_keys=True, indent=2)

    # --- 26. HEAL HAND (BRANCH ZERO) ---
    if is_healed_hand and current_branch_id == branch_zero_id:
        log_step(
            f"--> [Step 26] Healed HAND to Remove Hydro-conditioning Artifacts {huc_number} {current_branch_id}"
        )
        ds_dem_orig = tempCurrentBranchDataDir / f"dem_meters_{current_branch_id}.tif"
        ds_dem_cond = tempCurrentBranchDataDir / f"dem_thalwegCond_{current_branch_id}.tif"
        ds_rem_zero = tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif"

        ds_rem_zero_healed = heal_hand_rioxarray(ds_rem_zero, ds_dem_orig, ds_dem_cond, nodata_val=ndv)
        persist_dataset(
            ds_rem_zero_healed,
            tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif",
            srs_wkt,
        )
        ds_dem_orig = None
        ds_dem_cond = None
        ds_rem_zero = None
        ds_rem_zero_healed = None
        gc.collect()

    # --- 27. HEAL HAND BRIDGES (In-Memory) ---
    if osm_bridges_path.is_file():
        log_step(f"--> [Step 27] Burn in bridges in-memory {huc_number} {current_branch_id}")

        rem_tif = tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif"
        diff_tif = tempCurrentBranchDataDir / f"bridge_elev_diff_meters_{current_branch_id}.tif"
        centroids_gpkg = tempCurrentBranchDataDir / f"osm_bridge_centroids_{current_branch_id}.parquet"

        updated_rem_arr, rem_prof = heal_bridges_osm_in_memory(
            source_hand_raster=str(rem_tif),
            bridge_elev_diff_raster=str(diff_tif),
            bridge_vector_file=str(osm_bridges_path),
            non_lidar_buffer=10.0,
            lidar_buffer=1.5,
            catchments_gdf=cross_catch_gdf,
            bridge_centroids_path=str(centroids_gpkg),
        )

        if updated_rem_arr is not None:
            with rio.open(rem_tif, "w", **rem_prof) as dst:
                dst.write(updated_rem_arr, 1)

        del updated_rem_arr
        gc.collect()

    # --- Step 28: PROCESS ROAD FLOOD IMPACTS (In-Memory) ---
    osm_roads_path = tempHucDataDir / "osm_roads_subset.gpkg"
    if osm_roads_path.is_file():
        log_step(
            f"--> [Step 28] Process road flood impact in-memory for HUC {huc_number} {current_branch_id}"
        )

        rem_tif = tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif"
        road_impact_csv = tempCurrentBranchDataDir / f"osm_roads_fimpact_{current_branch_id}.csv"

        process_roads_fimpact_in_memory(
            rem_raster_path=str(rem_tif),
            roads_gdf=gpd.read_file(osm_roads_path, engine="pyogrio"),
            catchments_gdf=cross_catch_gdf,
            hydrotable_df=pd.DataFrame(),  # discharges are added in aggregate_branches_to_huc.py
            buffer_m=1.5,
            output_gpkg_path=str(road_impact_csv),
        )

    # --- 29. PROCESS BUILDINGS FIMpact (In-Memory) ---
    if buildings_gdf is not None and not buildings_gdf.empty:
        log_step(f"--> [Step 29] Process buildings FIMpact in-memory {huc_number} {current_branch_id}")

        rem_tif = tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif"
        buildings_csv = tempCurrentBranchDataDir / f"buildings_fimpact_{current_branch_id}.csv"

        process_buildings_fimpact_in_memory(
            hand_grid_raster=str(rem_tif),
            buildings_gdf=buildings_gdf,
            catchments_gdf=cross_catch_gdf,
            output_path=str(buildings_csv),
        )

    # --- 30. EVALUATE CROSSWALK (In-Memory) ---
    if current_branch_id == branch_zero_id and evaluate_crosswalk == "1":
        log_step(f"--> [Step 30] Evaluate crosswalk in-memory {huc_number} {current_branch_id}")

        eval_csv_path = tempHucDataDir / f"crosswalk_evaluation_{current_branch_id}.csv"
        hw_gpkg_path = tempHucDataDir / "nwm_headwater_points_subset.gpkg"

        hw_gdf = gpd.read_file(hw_gpkg_path, engine="pyogrio") if hw_gpkg_path.is_file() else None

        evaluate_crosswalk_in_memory(
            dem_reaches_gdf=cross_flows_gdf,
            nwm_streams_gdf=nwm_streams_gdf,
            headwaters_gdf=hw_gdf,
            huc_unit=huc_number,
            branch_id=current_branch_id,
            output_csv_path=str(eval_csv_path),
        )

        if hw_gdf is not None:
            del hw_gdf
            gc.collect()

    # --- Step 31: CONVERT REM TO INT16 ---
    if huc2Identifier == 19:
        log_step("--> [Step 31] Skipping Int16 Conversion for Alaska HUC")
    else:
        log_step(f"--> [Step 31] Convert REM to Int16 in-memory {huc_number} {current_branch_id}")

        rem_zero_tif = tempCurrentBranchDataDir / f"rem_zeroed_masked_{current_branch_id}.tif"
        catchments_tif = (
            tempCurrentBranchDataDir
            / f"gw_catchments_reaches_filtered_addedAttributes_{current_branch_id}.tif"
        )

        if rem_zero_tif.is_file():
            convert_raster_file_to_int16_in_memory(
                str(tempCurrentBranchDataDir), str(catchments_tif), str(rem_zero_tif), nodata_out=32767
            )

    print(f"=== [SUCCESS] Completed delineate_hydros_and_produce_HAND for HUC {huc_number} ===")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Full 31-step Hybrid In-Memory Delineate hydros workflow.")
    parser.add_argument("-l", "--level", type=str, required=True, help="Processing level (unit or branch)")
    parser.add_argument("-u", "--huc-number", type=str, required=True, help="HUC number string")
    parser.add_argument("-d", "--temp-huc-dir", type=str, required=True, help="Path to HUC temp directory")
    parser.add_argument(
        "-b", "--temp-branch-dir", type=str, required=True, help="Path to branch temp directory"
    )
    parser.add_argument("-cb", "--current-branch-id", type=str, required=True, help="Current branch ID")
    parser.add_argument("-b0", "--branch-zero-id", type=str, required=True, help="Branch zero ID")
    parser.add_argument("-n", "--ndv", type=float, required=True, help="No data value")

    args = parser.parse_args()
    delineate_and_produce_hand(
        level=args.level,
        huc_number=args.huc_number,
        temp_huc_dir=args.temp_huc_dir,
        temp_branch_dir=args.temp_branch_dir,
        current_branch_id=args.current_branch_id,
        branch_zero_id=args.branch_zero_id,
        ndv=args.ndv,
    )
