import argparse
import gc
import glob
import json
import logging
import math
import multiprocessing
import os
import re
import sys
import time
from datetime import datetime, timezone
from functools import partial

import geopandas as gpd
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import rasterio
import richdem as rd
from pyproj import CRS
from rasterio.features import rasterize, shapes
from rasterio.warp import transform_bounds
from rasterio.windows import Window
from rasterio.windows import transform as get_window_transform
from scipy.ndimage import binary_opening, generate_binary_structure, label
from shapely.geometry import shape as shapely_shape
from shapely.ops import unary_union
from skimage.measure import regionprops

import src.utils.shared_functions as sf


# ==========================================
# Pit Detection Parameters
# ==========================================
# TIER 1: OSM Guided Detection
OSM_MIN_PIXELS = 40
OSM_MIN_MED_DEPTH = 2.0
OSM_MIN_OVERLAP_RATIO = 0.50  # 50% or more of the pit must be inside the OSM polygon

# TIER 2: Restrictive Terrain Fallback
MIN_PIXELS = 50
MAX_PIXELS = 6000
MIN_MED_DEPTH = 8.0
MIN_CIRCULARITY = 0.75
MIN_MEDIAN_RATIO = 0.6  # mean_depth / max_depth
# ==========================================


def _extract_huc_from_filename(filename: str) -> str:
    """Extract an 8-digit HUC code from a DEM filename, or fall back to the stem."""
    match = re.search(r"(\d{8})", filename)
    return match.group(1) if match else os.path.splitext(filename)[0]


def process_single_dem(dem_path, output_dir, osm_path):
    filename = os.path.basename(dem_path)
    huc_id = _extract_huc_from_filename(filename)
    start_time = time.time()
    pits_detected = 0
    pit_logs = []
    pit_records = []
    polygonize_seconds = 0.0

    try:
        # Load Original DEM and get metadata
        with rasterio.open(dem_path) as src:
            orig = src.read(1)
            profile = src.profile
            nodata_val = src.nodata
            bounds = src.bounds
            transform = src.transform
            shape = orig.shape
            dem_crs = src.crs  # Grab the DEM's coordinate system

        # Rasterize OSM Polygons for this DEM's extent
        # Get the CRS from the GeoParquet footer without loading the file into memory
        geo_meta = json.loads(pq.read_metadata(osm_path).metadata[b"geo"])
        primary_col = geo_meta["primary_column"]
        crs_info = geo_meta["columns"][primary_col].get("crs")
        osm_crs = CRS.from_json_dict(crs_info) if crs_info else CRS.from_epsg(4326)

        # Transform the DEM's bounding box to match the OSM file's CRS
        osm_bounds = transform_bounds(dem_crs, osm_crs, *bounds)

        # Read the OSM data using the correctly projected bounding box
        osm_gdf = gpd.read_parquet(osm_path, bbox=osm_bounds)

        if not osm_gdf.empty:
            # Reproject the loaded polygons to match the DEM so they align
            osm_gdf = osm_gdf.to_crs(dem_crs)

            # Create a generator of (geometry, 1) to burn into the raster
            osm_shapes = ((geom, 1) for geom in osm_gdf.geometry)
            # Create as uint8 for Rasterio, then cast to bool for NumPy logic
            osm_mask = rasterize(
                shapes=osm_shapes, out_shape=shape, transform=transform, fill=0, dtype='uint8'
            ).astype(bool)
        else:
            osm_mask = np.zeros(shape, dtype=bool)

        # Perform Depression Filling w/ RichDEM (In-Memory)
        rd_orig = rd.rdarray(orig, no_data=nodata_val)
        rd_filled = rd_orig.copy()
        rd.FillDepressions(rd_filled, epsilon=False, in_place=True)
        filled = np.array(rd_filled)

        # Calculate Difference Mask (needed for pit detection)
        diff = filled - orig
        diff[diff < 0] = 0

        if nodata_val is not None:
            nodata_mask = orig == nodata_val
            diff[nodata_mask] = 0

        # Use morphological opening to trim stream arms included in the depression fill
        struct = generate_binary_structure(2, 2)
        initial_fill_mask = diff > 0
        cleaned_mask = binary_opening(initial_fill_mask, structure=struct, iterations=1)
        diff[~cleaned_mask] = 0

        # Label distinct pit candidate regions
        labeled, num = label(diff > 0, structure=struct)
        props = regionprops(labeled, intensity_image=diff)

        pit_mask = np.zeros_like(diff, dtype=np.uint8)

        for prop in props:
            pixel_count = prop.area
            max_depth = prop.intensity_max
            mean_depth = prop.intensity_mean
            perim = prop.perimeter if prop.perimeter > 0 else 1e-9
            circularity = (4 * math.pi * pixel_count) / (perim**2)

            # Get the rectangular bounding box of the pit from the main diff array
            local_diff = diff[prop.slice]

            # prop.image is a boolean mask of the exact pit shape within that box
            local_region = prop.image

            # Extract only the depth values that belong to this specific pit
            pit_pixels = local_diff[local_region]

            # Calculate the median using NumPy
            median_depth = np.median(pit_pixels)

            # Calculate ratios (handle division by zero)
            # mean_ratio = (mean_depth / max_depth) if max_depth > 0 else 0
            median_ratio = (median_depth / max_depth) if max_depth > 0 else 0

            # --------------------------------------------------
            # TIER 1: OSM Overlap Check
            # --------------------------------------------------
            # slice the OSM mask to the bounding box of the current depression
            local_osm = osm_mask[prop.slice]
            local_region = prop.image  # Boolean mask of the current depression shape

            # Count how many pixels of this specific pit overlap with the OSM mask
            overlap_pixels = np.sum(local_osm & local_region)
            overlap_ratio = overlap_pixels / pixel_count

            # To be an OSM match, it must meet the overlap ratio AND minimum size/depth
            osm_match = (
                (overlap_ratio >= OSM_MIN_OVERLAP_RATIO)
                and (pixel_count >= OSM_MIN_PIXELS)
                and (median_depth >= OSM_MIN_MED_DEPTH)
            )

            # --------------------------------------------------
            # TIER 2: Restrictive Terrain Fallback
            # --------------------------------------------------
            terrain_match = (
                (pixel_count >= MIN_PIXELS)
                and (pixel_count < MAX_PIXELS)
                and (median_depth >= MIN_MED_DEPTH)
                and (circularity >= MIN_CIRCULARITY)
                and (median_ratio >= MIN_MEDIAN_RATIO)
            )

            # Assign Pit and Log
            if osm_match or terrain_match:
                pit_mask[labeled == prop.label] = 1
                pits_detected += 1

                match_type = "OSM" if osm_match else "TERRAIN"

                # Polygonize only this pit's tight bounding-box mask (very fast)
                polygonize_start = time.perf_counter()
                row_slice, col_slice = prop.slice
                win = Window(
                    col_off=col_slice.start,
                    row_off=row_slice.start,
                    width=col_slice.stop - col_slice.start,
                    height=row_slice.stop - row_slice.start,
                )
                win_transform = get_window_transform(win, transform)

                geoms = [
                    shapely_shape(geom)
                    for geom, val in shapes(
                        local_region.astype(np.uint8),
                        mask=local_region,
                        connectivity=8,
                        transform=win_transform,
                    )
                    if val == 1
                ]

                if geoms:
                    pit_geom = geoms[0] if len(geoms) == 1 else unary_union(geoms)
                    pit_records.append(
                        {
                            "huc": huc_id,
                            "pit_type": match_type,
                            "pixels": int(pixel_count),
                            "max_depth": round(float(max_depth), 2),
                            "mean_depth": round(float(mean_depth), 2),
                            "median_depth": round(float(median_depth), 2),
                            "circularity": round(float(circularity), 3),
                            "ratio": round(float(median_ratio), 3),
                            "osm_overlap": round(float(overlap_ratio), 3),
                            "geometry": pit_geom,
                        }
                    )
                polygonize_seconds += time.perf_counter() - polygonize_start

                # write pit metrics to the log file for awareness/ingsights
                pit_logs.append(
                    f"    -> Pit {pits_detected} [{match_type}]: "
                    f"Pixels={pixel_count}, MaxD={max_depth:.1f}, "
                    f"MeanD={mean_depth:.1f}, MedianD={median_depth:.1f}, Circ={circularity:.2f}, "
                    f"Ratio={median_ratio:.2f}, OSM_Overlap={overlap_ratio:.2f}"
                )

        # Create Output DEM for pit fill only pixels
        lean_output = np.full_like(orig, nodata_val)
        is_pit = pit_mask == 1
        lean_output[is_pit] = filled[is_pit]

        # Save new pit-filled DEM
        out_path = os.path.join(output_dir, filename.replace(".tif", "_pit_fills.tif"))
        profile.update(compress='deflate', tiled=True, blockxsize=256, blockysize=256, predictor=2)

        with rasterio.open(out_path, "w", **profile) as dst:
            dst.write(lean_output, 1)

        del orig, filled, diff, labeled, pit_mask, lean_output, osm_mask
        gc.collect()
        duration = time.time() - start_time
        return {
            "filename": filename,
            "status": "SUCCESS",
            "pits_found": pits_detected,
            "duration_sec": duration,
            "error_msg": None,
            "pit_logs": pit_logs,
            "pit_records": pit_records,
            "polygonize_sec": polygonize_seconds,
            "crs_wkt": dem_crs.to_wkt() if dem_crs else None,
        }

    except Exception as e:
        duration = time.time() - start_time
        return {
            "filename": filename,
            "status": "FAILED",
            "pits_found": 0,
            "duration_sec": duration,
            "error_msg": str(e),
            "pit_logs": [],
            "pit_records": [],
            "polygonize_sec": polygonize_seconds,
            "crs_wkt": None,
        }


def main(args=None):
    parser = argparse.ArgumentParser(description="Batch process DEMs for pit detection and filling.")
    parser.add_argument("-i", "--input", required=True, help="Path to input DEM directory.")
    parser.add_argument(
        "-o",
        "--output",
        required=True,
        help="Path to output pit filled DEM directory (suggest subdir of input DEM dir).",
    )

    # NOTE: Nov 2026: There is a tool to generate a new osm polygon file (-p)
    # It is located here: 'data/tools/osm/pull_osm_pits.py'
    # This is a separate step that should be run before this script.
    parser.add_argument(
        "-p", "--polygons", required=True, help="Path to OSM polygons file (must be a GeoParquet file)."
    )
    parser.add_argument("-j", "--jobs", type=int, default=1, help="Number of concurrent processes.")

    parsed_args = parser.parse_args(args)

    if not os.path.exists(parsed_args.output):
        user_input = (
            input(f"Output directory '{parsed_args.output}' does not exist. Create it? (Y/N): ")
            .strip()
            .lower()
        )
        if user_input in ['y', 'yes']:
            os.makedirs(parsed_args.output)
            print(f"Created directory: {parsed_args.output}")
        else:
            print("Operation cancelled. Please provide an existing output directory.")
            sys.exit(1)  # Exits the script safely

    log_file = os.path.join(parsed_args.output, "processing_run.log")
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)],
    )

    dem_files = glob.glob(os.path.join(parsed_args.input, "*.tif"))
    if not dem_files:
        logging.warning(f"No .tif files found in {parsed_args.input}")
        return
    dem_files.sort()

    logging.info(f"Running {len(dem_files)} DEMs with {parsed_args.jobs} jobs.")

    # Pass the OSM path into the worker function
    worker_func = partial(process_single_dem, output_dir=parsed_args.output, osm_path=parsed_args.polygons)

    total_pits = 0
    total_failures = 0
    pit_gdfs = []
    seen_crs = set()
    # start_run_time = time.time()
    overall_start_dt = datetime.now(timezone.utc)

    pool_start = time.perf_counter()
    completed_dems = 0
    with multiprocessing.Pool(processes=parsed_args.jobs, maxtasksperchild=10) as pool:
        for result in pool.imap_unordered(worker_func, dem_files):
            completed_dems += 1
            fname = result["filename"]
            t_sec = result["duration_sec"]
            pits = result["pits_found"]

            if result["status"] == "SUCCESS":
                logging.info(
                    f"Processed {fname} ({completed_dems}/{len(dem_files)}) in {t_sec:.2f}s "
                    f"| Pits: {pits} | Polygonization: {result['polygonize_sec']:.2f}s "
                    f"| Polygon records: {len(result['pit_records'])}"
                )
                for pit_log in result["pit_logs"]:
                    logging.info(pit_log)
                total_pits += pits
                if result["pit_records"]:
                    huc_gdf = gpd.GeoDataFrame(result["pit_records"], crs=result["crs_wkt"])
                    pit_gdfs.append(huc_gdf)
                    seen_crs.add(result["crs_wkt"])
            else:
                logging.error(
                    f"Failed {fname} ({completed_dems}/{len(dem_files)}) after {t_sec:.2f}s "
                    f"| Polygonization: {result['polygonize_sec']:.2f}s "
                    f"| Error: {result['error_msg']}"
                )
                total_failures += 1

    logging.info(
        f"Finished DEM processing: {completed_dems}/{len(dem_files)} DEMs in "
        f"{time.perf_counter() - pool_start:.2f}s; {total_pits} pits, "
        f"{total_failures} failures, {sum(len(gdf) for gdf in pit_gdfs)} polygon records."
    )

    # Write combined pit polygons GeoParquet
    if pit_gdfs:
        finalization_start = time.perf_counter()
        reprojection_start = time.perf_counter()
        if len(seen_crs) > 1:
            logging.info(f"Reprojecting pit polygons from {len(seen_crs)} CRSs to EPSG:4326.")
            pit_gdfs = [g.to_crs("EPSG:4326") for g in pit_gdfs]
            target_crs = "EPSG:4326"
        else:
            target_crs = pit_gdfs[0].crs
            logging.info(f"Using one source CRS; reprojection skipped ({target_crs}).")
        logging.info(f"CRS handling completed in {time.perf_counter() - reprojection_start:.2f}s.")

        concat_start = time.perf_counter()
        logging.info(f"Concatenating pit polygons from {len(pit_gdfs)} DEM results.")
        all_pits_gdf = gpd.GeoDataFrame(pd.concat(pit_gdfs, ignore_index=True), crs=target_crs)
        logging.info(
            f"Concatenated {len(all_pits_gdf)} pit polygons in " f"{time.perf_counter() - concat_start:.2f}s."
        )
        pits_out_path = os.path.join(parsed_args.output, "detected_pits.parquet")
        parquet_start = time.perf_counter()
        logging.info(f"Writing pit polygons to {pits_out_path}.")
        all_pits_gdf.to_parquet(pits_out_path, index=False, write_covering_bbox=True)
        logging.info(
            f"Saved {len(all_pits_gdf)} pit polygons to {pits_out_path} in "
            f"{time.perf_counter() - parquet_start:.2f}s "
            f"(finalization: {time.perf_counter() - finalization_start:.2f}s)."
        )
    else:
        logging.info("No pits detected across all DEMs; skipping pit polygon output.")

    logging.info("-" * 40)
    logging.info(sf.calculate_duration_msg(overall_start_dt))
    logging.info(f"Total pits detected: {total_pits} | Failures: {total_failures}")
    logging.info("-" * 40)


if __name__ == "__main__":
    main()
