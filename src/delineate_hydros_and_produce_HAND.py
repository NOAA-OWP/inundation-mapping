#!/usr/bin/env python3
"""
Makes the streams, catchments, HAND raster, rating curves, and FIMpact tables for one branch.

run_huc.sh (branch zero) and run_by_branch.sh (all of the other branches) run this script. Its settings are the
environment variables that those scripts export. The steps call the functions of the other scripts directly, because
starting Python again for every step takes longer than many of the steps.
"""

import argparse
import ctypes
import os
from datetime import datetime, timezone

from convert_to_int16 import convert_to_int16
from evaluate_crosswalk import evaluate_crosswalk
from osgeo import gdal
from osgeo_utils.gdal_calc import Calc

from accumulate_headwaters import accumulate_flow
from add_crosswalk import add_crosswalk
from adjust_thalweg_lateral import adjust_thalweg_laterally
from filter_catchments_and_add_attributes import filter_catchments_and_add_attributes
from gage_watershed import make_reach_and_pixel_watersheds
from heal_bridges_osm import process_bridges_in_huc
from make_rem import rel_dem
from make_stages_and_catchlist import make_stages_and_catchlist
from mask_dem import mask_dem
from mitigate_branch_outlet_backpool import mitigate_branch_outlet_backpool
from process_buildings_fimpact import process_buildings_fimpact
from process_roads_fimpact import process_roads_fimpact
from run_taudem_subprocess import run_catchhydrogeo, run_d8flowdir, run_flowdircond, run_streamnet
from split_flows import split_flows
from unique_pixel_and_allocation import stream_pixel_zones
from utils.polygonize_raster import polygonize_raster
from utils.rasterize_parquet import rasterize_parquet


gdal.UseExceptions()

TIFF_OPTIONS = ["COMPRESS=LZW", "BIGTIFF=YES", "TILED=YES"]


def give_back_freed_memory():
    """
    Tells the memory allocator to give memory back to the system as soon as it is freed.

    The GDAL Docker image loads tcmalloc, which keeps freed memory by default. This script would then hold on to the
    memory of its largest step while TauDEM runs.
    """
    try:
        ctypes.CDLL(None).MallocExtension_SetNumericProperty(
            b"tcmalloc.aggressive_memory_decommit", ctypes.c_size_t(1)
        )
    except AttributeError:
        pass  # Not running with tcmalloc


def log_step(title):
    """Prints the title of a step, with the HUC, the branch, and the time."""
    huc, branch_id = os.environ["hucNumber"], os.environ["current_branch_id"]
    time = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    print(f"\n{'-' * 65}\n{title} {huc} {branch_id} [{time}]", flush=True)


def raster_calc(formula, output, nodata, data_type="Float32", **rasters):
    """Runs gdal_calc.py. The output is NoData where any of the rasters is NoData."""
    Calc(
        formula,
        outfile=output,
        NoDataValue=nodata,
        type=data_type,
        creation_options=TIFF_OPTIONS,
        overwrite=True,
        quiet=True,
        **rasters,
    )


def delineate_hydros_and_produce_hand(level):
    """
    Runs all of the steps for one branch.

    Parameters
    ----------
    level : str
        "unit" for branch zero, or "branch" for any other branch.
    """
    env = os.environ
    huc = env["hucNumber"]
    branch_id = env["current_branch_id"]
    branch_zero_id = env["branch_zero_id"]
    huc_dir = env["tempHucDataDir"]
    branch_dir = env["tempCurrentBranchDataDir"]
    ndv = float(env["ndv"])
    extent = [float(env[name]) for name in ("xmin", "ymin", "xmax", "ymax")]
    ncols, nrows = int(env["ncols"]), int(env["nrows"])

    def branch_file(name):
        """Adds the folder and the ID of the branch, e.g. dem_meters.tif becomes <folder>/dem_meters_<ID>.tif"""
        name, extension = os.path.splitext(name)
        return f"{branch_dir}/{name}_{branch_id}{extension}"

    # Inputs
    if level == "branch":
        nwm_streams = branch_file("nwm_subset_streams_levelPaths.parquet")
        nwm_catchments = branch_file("nwm_catchments_proj_subset_levelPaths.parquet")
    else:
        nwm_streams = f"{huc_dir}/nwm_subset_streams.gpkg"
        nwm_catchments = f"{huc_dir}/nwm_catchments_proj_subset.gpkg"

    huc_boundary = f"{huc_dir}/wbd8_clp.gpkg"
    levee_protected_areas = f"{huc_dir}/LeveeProtectedAreas_subset.gpkg"
    ocean = f"{huc_dir}/LandSea_subset.gpkg"
    bridges = f"{huc_dir}/osm_bridges_subset.gpkg"
    roads = f"{huc_dir}/osm_roads_subset.gpkg"
    buildings = f"{huc_dir}/buildings_subset.parquet"
    dem = branch_file("dem_meters.tif")
    flow_direction = branch_file("flowdir_d8_burned_filled.tif")

    # Files that are used by more than one step
    flow_accumulation = branch_file("flowaccum_d8_burned_filled.tif")
    stream_pixels = branch_file("demDerived_streamPixels.tif")
    stream_flow_direction = branch_file("flowdir_d8_burned_filled_flows.tif")
    adjusted_dem = branch_file("dem_lateral_thalweg_adj.tif")
    conditioned_dem = branch_file("dem_thalwegCond.tif")
    slopes = branch_file("slopes_d8_dem_meters.tif")
    masked_slopes = branch_file("slopes_d8_dem_meters_masked.tif")
    reaches = branch_file("demDerived_reaches.shp")
    split_reaches = branch_file("demDerived_reaches_split.parquet")
    split_points = branch_file("demDerived_reaches_split_points.shp")
    filtered_reaches = branch_file("demDerived_reaches_split_filtered.parquet")
    final_reaches = branch_file("demDerived_reaches_split_filtered_addedAttributes_crosswalked.parquet")
    pixel_watersheds = branch_file("gw_catchments_pixels.tif")
    reach_watersheds = branch_file("gw_catchments_reaches.tif")
    catchments = branch_file("gw_catchments_reaches.parquet")
    filtered_catchments = branch_file("gw_catchments_reaches_filtered_addedAttributes.parquet")
    filtered_catchments_raster = branch_file("gw_catchments_reaches_filtered_addedAttributes.tif")
    final_catchments = branch_file("gw_catchments_reaches_filtered_addedAttributes_crosswalked.parquet")
    rem = branch_file("rem.tif")
    hand = branch_file("rem_zeroed_masked.tif")
    ocean_raster = branch_file("LandSea_subset.tif")
    stages = branch_file("stage.txt")
    catchment_list = branch_file("catch_list.txt")
    rating_curves = branch_file("src_base.csv")

    def heal_hand():
        log_step("Healed HAND to Remove Hydro-conditioning Artifacts")
        raster_calc("R+(D-T)", hand, ndv, R=hand, D=dem, T=conditioned_dem)

    if env.get("mask_leveed_area_toggle") == "True" and os.path.isfile(levee_protected_areas):
        log_step("Mask levee-protected areas from DEM (*Overwrite dem_meters.tif output)")
        mask_dem(
            dem_filename=dem,
            nld_filename=levee_protected_areas,
            levee_id_attribute=env["levee_id_attribute"],
            catchments_filename=nwm_catchments,
            out_dem_filename=dem,
            branch_id_attribute=env["branch_id_attribute"],
            branch_id=int(branch_id),
            branch_zero_id=int(branch_zero_id),
            levee_levelpaths=f"{huc_dir}/levee_levelpaths.csv",
        )

    log_step("D8 Flow Accumulations")
    accumulate_flow(
        flow_direction_filename=flow_direction,
        headwaters_filename=branch_file("headwaters.tif"),
        flow_accumulation_filename=flow_accumulation,
        stream_pixel_filename=stream_pixels,
        flow_accumulation_threshold=1,
    )

    log_step("Preprocessing for lateral thalweg adjustment")
    stream_pixel_zones(stream_pixels, branch_file("demDerived_streamPixels_ids.tif"))

    log_step("Performing lateral thalweg adjustment")
    adjust_thalweg_laterally(
        elevation_raster=dem,
        stream_raster=stream_pixels,
        allocation_raster=f"{branch_dir}/demDerived_streamPixels_ids_{branch_id}_allo.tif",
        cost_distance_raster=f"{branch_dir}/demDerived_streamPixels_ids_{branch_id}_dist.tif",
        cost_distance_tolerance=50,
        dem_lateral_thalweg_adj=adjusted_dem,
        lateral_elevation_threshold=int(env["thalweg_lateral_elev_threshold"]),
    )

    log_step("Mask Burned DEM for Thalweg Only")
    raster_calc("A*B", stream_flow_direction, 0, "Int32", A=flow_direction, B=stream_pixels)

    log_step("Flow Condition Thalweg")
    run_flowdircond(
        env["taudemDir"], p_path=stream_flow_direction, z_path=adjusted_dem, zfdc_path=conditioned_dem
    )

    log_step("D8 Slopes from DEM")
    run_d8flowdir(env["ncores_fd"], env["taudemDir2"], fel_path=adjusted_dem, sd8_path=slopes)

    log_step("Stream Net for Reaches")
    run_streamnet(
        env["taudemDir"],
        p_path=flow_direction,
        fel_path=conditioned_dem,
        ad8_path=flow_accumulation,
        src_path=stream_pixels,
        ord_path=branch_file("streamOrder.tif"),
        tree_path=branch_file("treeFile.txt"),
        coord_path=branch_file("coordFile.txt"),
        w_path=branch_file("sn_catchments_reaches.tif"),
        net_path=reaches,
    )

    log_step("Split Derived Reaches")
    split_flows(
        flows_filename=reaches,
        dem_filename=conditioned_dem,
        split_flows_filename=split_reaches,
        split_points_filename=split_points,
        wbd8_clp_filename=huc_boundary,
        lakes_filename=f"{huc_dir}/nwm_lakes_proj_subset.gpkg",
        nwm_streams_filename=nwm_streams,
        max_length=float(env["max_split_distance_meters"]),
        slope_min=float(env["slope_min"]),
        lakes_buffer_input=float(env["lakes_buffer_dist_meters"]),
    )

    log_step("Gage Watershed for Reaches and Pixels")
    make_reach_and_pixel_watersheds(
        flow_direction_filename=flow_direction,
        split_points_filename=split_points,
        stream_pixels_filename=stream_pixels,
        reach_watersheds_filename=reach_watersheds,
        pixel_watersheds_filename=pixel_watersheds,
    )

    log_step("Catching and mitigating branch outlet backpool issue")
    mitigate_branch_outlet_backpool(
        branch_dir=branch_dir,
        catchment_pixels_filename=pixel_watersheds,
        catchment_pixels_polygonized_filename=branch_file("gw_catchments_pixels.parquet"),
        catchment_reaches_filename=reach_watersheds,
        split_flows_filename=split_reaches,
        split_points_filename=split_points,
        nwm_streams_filename=nwm_streams,
        dem_filename=conditioned_dem,
        slope_min=float(env["slope_min"]),
        calculate_stats=True,
        dry_run=False,
    )

    log_step("D8 REM")
    rel_dem(conditioned_dem, pixel_watersheds, rem, stream_pixels)

    log_step("Bring negative values in REM to zero and mask to catchments")
    raster_calc("A*(A>=0)*(B>0)", hand, ndv, A=rem, B=reach_watersheds)

    log_step("Polygonize Reach Watersheds")
    polygonize_raster(reach_watersheds, catchments, field_name="HydroID", connectivity=8, quiet=True)

    log_step("Process catchments and model streams")
    filter_catchments_and_add_attributes(
        input_catchments_filename=catchments,
        input_flows_filename=split_reaches,
        output_catchments_filename=filtered_catchments,
        output_flows_filename=filtered_reaches,
        wbd_filename=huc_boundary,
        huc_code=huc,
    )

    log_step("Rasterize filtered catchments")
    rasterize_parquet(
        filtered_catchments,
        filtered_catchments_raster,
        te=extent,
        ts=[ncols, nrows],
        attribute="HydroID",
        a_nodata=0,
        co=TIFF_OPTIONS,
        quiet=True,
    )

    log_step("Mask slopes to catchments")
    raster_calc("A*(B>0)", masked_slopes, ndv, A=slopes, B=filtered_catchments_raster)

    log_step("Generate Catchment List and Stage List Files")
    make_stages_and_catchlist(
        flows_filename=filtered_reaches,
        catchments_filename=filtered_catchments,
        stages_filename=stages,
        catchlist_filename=catchment_list,
        stages_min=float(env["stage_min_meters"]),
        stages_interval=float(env["stage_interval_meters"]),
        stages_max=float(env["stage_max_meters"]),
    )

    if os.path.isfile(ocean):
        log_step("Additional masking to REM raster to remove ocean/Glake areas")
        gdal.Rasterize(
            ocean_raster,
            ocean,
            outputType=gdal.GDT_Int32,
            burnValues=ndv,
            initValues=1,
            noData=ndv,
            creationOptions=TIFF_OPTIONS,
            outputBounds=extent,
            width=ncols,
            height=nrows,
        )
        raster_calc("A*B", hand, ndv, A=hand, B=ocean_raster)

    # Branch zero is healed after the crosswalk
    if env.get("healed_hand_hydrocondition") == "true" and branch_id != branch_zero_id:
        heal_hand()

    log_step("Sample reach averaged parameters")
    run_catchhydrogeo(
        env["taudemDir"],
        hand_path=hand,
        catch_path=filtered_catchments_raster,
        catchlist_path=catchment_list,
        slp_path=masked_slopes,
        h_path=stages,
        table_path=rating_curves,
    )

    log_step("Finalize catchments and model streams")
    add_crosswalk(
        input_catchments_fileName=filtered_catchments,
        input_flows_fileName=filtered_reaches,
        input_srcbase_fileName=rating_curves,
        output_catchments_fileName=final_catchments,
        output_flows_fileName=final_reaches,
        output_src_fileName=branch_file("src_full_crosswalked.csv"),
        output_src_json_fileName=branch_file("src.json"),
        output_crosswalk_fileName=branch_file("crosswalk_table.csv"),
        output_hydro_table_fileName=branch_file("hydroTable.csv"),
        input_huc_fileName=huc_boundary,
        input_nwmflows_fileName=nwm_streams,
        mannings_n=env["manning_n"],
        small_segments_filename=branch_file("small_segments.csv"),
        min_catchment_area=env["min_catchment_area"],
        min_stream_length=env["min_stream_length"],
        huc_id=huc,
        iris_sword_slope=env["iris_sword_slope"],
        hfab_slope_fileName=env["hfab_ransac_slope"],
    )

    if env.get("healed_hand_hydrocondition") == "true" and branch_id == branch_zero_id:
        heal_hand()

    if os.path.isfile(bridges):
        log_step("Burn in bridges")
        process_bridges_in_huc(
            source_hand_raster=hand,
            bridge_elev_diff_raster=branch_file("bridge_elev_diff_meters.tif"),
            bridge_vector_file=bridges,
            non_lidar_buffer=10,
            lidar_buffer=1.5,
            catchments=final_catchments,
            bridge_centroids=branch_file("osm_bridge_centroids.parquet"),
        )
    else:
        log_step("No applicable bridge data for")

    if os.path.isfile(roads):
        log_step("Process roads FIMpact")
        process_roads_fimpact(hand, roads, final_catchments, branch_file("osm_roads_fimpact.csv"))
    else:
        log_step("No osm roads data for")

    if env.get("process_buildings_fimpact") != "True":
        log_step("Skipping buildings FIMpact processing (toggle off) for")
    elif os.path.isfile(buildings):
        log_step("Process buildings FIMpact")
        process_buildings_fimpact(hand, buildings, final_catchments, branch_file("buildings_fimpact.csv"))
    else:
        log_step("No buildings data for")

    if branch_id == branch_zero_id and env.get("evaluateCrosswalk") == "1":
        log_step("Evaluate crosswalk")
        evaluate_crosswalk(
            input_flows_fileName=final_reaches,
            input_nwmflows_fileName=nwm_streams,
            input_nwm_headwaters_fileName=f"{huc_dir}/nwm_headwater_points_subset.gpkg",
            output_table_fileName=f"{huc_dir}/crosswalk_evaluation_{branch_id}.csv",
            huc=huc,
            branch=branch_id,
        )

    if huc.startswith("19"):
        log_step("Skipping Int16 Conversion for Alaska HUC")
    else:
        log_step("Convert GW Catchments and REM to Int16")
        convert_to_int16(branch_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Makes the HAND raster and rating curves for one branch")
    parser.add_argument("level", choices=["unit", "branch"], help="unit for branch zero, or branch")
    args = parser.parse_args()

    give_back_freed_memory()
    delineate_hydros_and_produce_hand(args.level)
