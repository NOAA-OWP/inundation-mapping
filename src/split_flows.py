#!/usr/bin/env python3

import argparse
import os
import sys
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import shapely
from shapely import ops, wkt
from shapely.geometry import LineString, Point
from shapely.ops import split as shapely_ops_split

import build_stream_traversal
from utils.fim_enums import FIM_exit_codes
from utils.io import write_geodataframe
from utils.shared_variables import FIM_ID
from utils.spatial import sjoin


def snap_and_trim_flow(snapped_point, flows):
    """Snaps flowline to DEM flows and trims segment in-memory."""
    if len(flows) > 1:
        sjoin_nearest = gpd.sjoin_nearest(snapped_point, flows, max_distance=100)
        if sjoin_nearest.empty:
            return flows

        if len(sjoin_nearest) > 1:
            sjoin_nearest = sjoin_nearest[sjoin_nearest["LINKNO"].isin(sjoin_nearest["DSLINKNO"])]

        nearest_index = int(sjoin_nearest["LINKNO"].iloc[0])
        flow = flows[flows["LINKNO"] == nearest_index].copy()
        flow.index = [0]
    else:
        flow = flows.copy()
        nearest_index = None

    snapped_point["geometry"] = flow.interpolate(flow.project(snapped_point.geometry))[0]

    trimmed_line = shapely_ops_split(flow.iloc[0]["geometry"], snapped_point.iloc[0]["geometry"].buffer(1))

    last_line_segment = pd.DataFrame(
        {"id": ["first"], "geometry": [trimmed_line.geoms[len(trimmed_line.geoms) - 1].wkt]}
    )
    last_line_segment["geometry"] = last_line_segment["geometry"].apply(wkt.loads)
    last_line_segment_geodataframe = gpd.GeoDataFrame(last_line_segment, crs=flow.crs)

    flow_geometry = last_line_segment_geodataframe.iloc[0]["geometry"]

    if nearest_index is not None:
        flows.loc[flows["LINKNO"] == nearest_index, "geometry"] = flow_geometry
    else:
        flows["geometry"] = flow_geometry

    return flows


def split_lines_at_polygons(lines: gpd.GeoDataFrame, polygons: gpd.GeoDataFrame) -> gpd.GeoDataFrame:
    """
    Splits lines where they cross the edge of a polygon, and keeps the parts inside and outside.

    Same result as gpd.overlay(lines, polygons, how="identity", keep_geom_type=True), but only the lines that touch
    a polygon's edge go through the overlay. The overlay compares every line with the whole polygon, which takes
    minutes for a large HUC, and most streams are nowhere near the HUC boundary or a lake.

    Parameters
    ----------
    lines : gpd.GeoDataFrame
        Lines to split.
    polygons : gpd.GeoDataFrame
        Polygons to split the lines with, in the same CRS as the lines.

    Returns
    -------
    gpd.GeoDataFrame
        The parts inside the polygons, followed by the parts outside, each in the order of the input lines.
    """
    lines = lines.reset_index(drop=True).assign(line_order=range(len(lines)))
    polygons = polygons[["geometry"]].reset_index(drop=True).assign(polygon_order=range(len(polygons)))

    # Lines that touch the edge of a polygon, or cross themselves (the overlay also splits those)
    on_edge = lines.index.isin(lines.sindex.query(polygons.boundary, predicate="intersects")[1])
    on_edge |= ~lines.is_simple
    if not (polygons.is_valid & polygons.geom_type.isin(["Polygon", "MultiPolygon"])).all():
        on_edge[:] = True  # The overlay repairs unusual polygons first, so leave all of the lines to it

    # The rest are completely inside or completely outside, so they stay as they are
    polygon_index, line_index = lines[~on_edge].sindex.query(polygons.geometry, predicate="contains")
    inside = lines[~on_edge].iloc[line_index].assign(polygon_order=polygon_index)
    outside = lines[~on_edge & ~lines["line_order"].isin(inside["line_order"])]

    parts = [inside, outside]
    if on_edge.any():
        parts.append(gpd.overlay(lines[on_edge], polygons, how="identity", keep_geom_type=True))
    parts = pd.concat(parts, ignore_index=True)
    parts["is_outside"] = parts["polygon_order"].isna()
    parts = parts.sort_values(["is_outside", "line_order", "polygon_order"], ignore_index=True)

    return parts.drop(columns=["is_outside", "line_order", "polygon_order"])


def split_line_by_length(coords: np.ndarray, max_length: float) -> list[np.ndarray]:
    """
    Splits a line into pieces of about the same length. The line is only split at its own vertices.

    Parameters
    ----------
    coords : np.ndarray
        Coordinates of the line, one row per vertex.
    max_length : float
        Lines shorter than this stay in one piece.

    Returns
    -------
    list[np.ndarray]
        Coordinates of each piece. A piece starts at the vertex where the one before it ends.
    """
    vertex_spacing = np.sqrt((np.diff(coords, axis=0) ** 2).sum(axis=1))
    length = vertex_spacing.cumsum()[-1]
    if length < max_length:
        return [coords]

    split_length = length / np.ceil(length / max_length)
    pieces = []
    start = 0
    while start < len(coords) - 1:
        # The first vertex that is at least split_length away from the start of the piece
        distance = vertex_spacing[start:].cumsum()
        end = min(start + 1 + np.searchsorted(distance, split_length), len(coords) - 1)
        pieces.append(coords[start : end + 1])
        start = end

    return pieces


def split_flows_in_memory(
    flows_gdf: gpd.GeoDataFrame,
    dem_dataset: rasterio.DatasetReader,
    wbd8_gdf: gpd.GeoDataFrame,
    nwm_streams_gdf: gpd.GeoDataFrame,
    lakes_gdf: gpd.GeoDataFrame = None,
    max_length: float = 2000.0,
    slope_min: float = 0.001,
    lakes_buffer_input: float = 20.0,
) -> tuple[gpd.GeoDataFrame, gpd.GeoDataFrame]:
    """Executes full stream splitting logic entirely in-memory.

    Returns (split_flows_gdf, split_points_gdf)
    """
    toMetersConversion = 1e-3
    flows_crs = flows_gdf.crs

    if len(flows_gdf) == 0:
        print("No relevant streams within HUC boundaries.")
        sys.exit(FIM_exit_codes.NO_FLOWLINES_EXIST.value)

    wbd8 = wbd8_gdf.filter(items=[FIM_ID, "geometry"]).set_index(FIM_ID)

    flows = flows_gdf.explode(index_parts=False).to_crs(wbd8.crs)

    # 1. Trim DEM streams to NWM branch terminus
    nwm_streams = nwm_streams_gdf.explode(index_parts=True)

    if "levpa_id" in nwm_streams.columns:
        if len(nwm_streams) > 1:
            # Dissolve the linestring TODO: How much faith should I hold that these are digitized with flow? (JC)
            linestring_geo = ops.linemerge(nwm_streams.dissolve(by="levpa_id").iloc[0]["geometry"])
        else:
            linestring_geo = nwm_streams.iloc[0]["geometry"]

        if linestring_geo.geom_type == "MultiLineString":
            linestring_geo = linestring_geo.geoms[-1]

        last = Point(linestring_geo.coords[-1])
        snapped_point = gpd.GeoDataFrame([{"ID": "terminal", "geometry": last}], crs=nwm_streams.crs)
        flows = snap_and_trim_flow(snapped_point, flows)
    else:
        nwm_streams_terminal = nwm_streams[nwm_streams["to"] == 0]
        if not nwm_streams_terminal.empty:
            for _, row in nwm_streams_terminal.iterrows():
                last = Point(row["geometry"].coords[-1])
                snapped_point = gpd.GeoDataFrame([{"ID": "terminal", "geometry": last}], crs=nwm_streams.crs)
                flows = snap_and_trim_flow(snapped_point, flows)

    # 2. Split stream segments at HUC8 boundaries
    flows = split_lines_at_polygons(flows, wbd8).explode(index_parts=True).reset_index(drop=True)

    flows = flows[~flows.is_empty]

    if len(flows) == 0:
        print("No relevant streams within HUC boundaries.")
        sys.exit(FIM_exit_codes.NO_FLOWLINES_EXIST.value)

    # 3. Split at waterbodies (lakes)
    lake_id_column = None
    lakes_buffer = None
    if lakes_gdf is not None and len(lakes_gdf) > 0 and len(flows) > 0:
        if "newID" in lakes_gdf.columns:
            lake_id_column = "newID"
        elif "wb_id" in lakes_gdf.columns:
            lake_id_column = "wb_id"
        elif "LakeID" in lakes_gdf.columns:
            lake_id_column = "LakeID"
        else:
            print("No 'newID' or 'wb_id' column found in lake file")
            sys.exit(1)

        lakes = lakes_gdf.filter(items=[lake_id_column, "geometry"]).set_index(lake_id_column)
        flows = split_lines_at_polygons(flows, lakes).explode(index_parts=True).reset_index(drop=True)
        lakes_buffer = lakes.copy()
        lakes_buffer["geometry"] = lakes.buffer(lakes_buffer_input)

    flows = flows.loc[~flows.is_empty, :]
    if len(flows) == 0:
        print("No relevant streams within HUC boundaries.")
        sys.exit(FIM_exit_codes.NO_FLOWLINES_EXIST.value)

    # 4. Length-splitting and DEM Slope calculation (in-memory)
    pieces = []
    for lineString in flows.geometry.remove_repeated_points():
        # Reverse geometry order (necessary for BurnLines) and skip lines of zero length
        if lineString.length > 0:
            pieces.extend(split_line_by_length(shapely.get_coordinates(lineString)[::-1], max_length))

    split_flows_gdf = gpd.GeoDataFrame(geometry=[LineString(piece) for piece in pieces], crs=flows_crs)

    # Slope between the two ends of each piece
    ends = [tuple(xy) for piece in pieces for xy in (piece[0], piece[-1])]
    elev = np.array([value[0] for value in rasterio.sample.sample_gen(dem_dataset, ends)]).reshape(-1, 2)
    slopes = np.abs(elev[:, 0] - elev[:, 1]) / split_flows_gdf.length.to_numpy()
    split_flows_gdf.insert(0, "S0", np.maximum(slopes, slope_min))

    split_flows_gdf["LengthKm"] = split_flows_gdf.geometry.length * toMetersConversion

    if lakes_buffer is not None:
        split_flows_gdf = sjoin(split_flows_gdf, lakes_buffer, how="left", predicate="within")
        split_flows_gdf = split_flows_gdf.rename(columns={lake_id_column: "LakeID"}).fillna(-999)
    else:
        split_flows_gdf["LakeID"] = -999

    # Drop duplicate stream segments
    # TODO: Need to figure out why so many duplicate stream segments for 04010101 FR (JC)
    split_flows_gdf = split_flows_gdf.drop_duplicates()

    # 5. Build Traversal Network Attributes
    addattributes = build_stream_traversal.build_stream_traversal_columns()
    tResults = addattributes.execute(split_flows_gdf, wbd8, "HydroID")

    if tResults[0] == "OK":
        split_flows_gdf = tResults[1]
    else:
        print("Error: Could not add network attributes to stream segments")

    split_flows_gdf = split_flows_gdf.query("From_Node != To_Node").copy()

    if len(split_flows_gdf) == 0:
        print("There are no flowlines after stream order filtering.")
        sys.exit(FIM_exit_codes.NO_FLOWLINES_EXIST.value)

    # 6. Generate Split Points Layer in-memory
    split_points = {}
    for lineString, hydro_id, next_down_id in zip(
        split_flows_gdf.geometry, split_flows_gdf["HydroID"], split_flows_gdf["NextDownID"]
    ):
        for point in map(tuple, shapely.get_coordinates(lineString).tolist()):
            # A point shared by two segments belongs to the downstream segment
            if point not in split_points or split_points[point] != next_down_id:
                split_points[point] = hydro_id

    split_points_gdf = gpd.GeoDataFrame(
        {"id": list(split_points.values())},
        geometry=gpd.points_from_xy(*zip(*split_points.keys())),
        crs=flows_crs,
    )

    return split_flows_gdf, split_points_gdf


def split_flows(
    flows_filename,
    dem_filename,
    split_flows_filename,
    split_points_filename,
    wbd8_clp_filename,
    lakes_filename,
    nwm_streams_filename,
    max_length,
    slope_min,
    lakes_buffer_input,
):
    """
    Description
        File I/O wrapper calling the in-memory splitting engine with support for Parquet/Fiona inputs.

        ARGUMENTS
            flows_filename:
                Filename of existing DEM-derived reaches input file. i.e. <current_branch_folder>/demDerived_reaches_<current_branch_id>.shp
            dem_filename:
                Filename of existing DEM input file. i.e. <current_branch_folder>/dem_thalwegCond_<current_branch_id>.tif
            split_flows_filename:
                Save location for output flowlines. i.e. <current_branch_folder>/demDerived_reaches_split_<current_branch_id>.gpkg
            split_points_filename:
                Save location for output flowpoints. i.e. <current_branch_folder>/demDerived_reaches_split_points_<current_branch_id>.gpkg
            wbd8_clp_filename:
                Filename of existing HUC8 geometry file. i.e. <HUC_data_folder>/wbd8_clp.gpkg
            lakes_filename:
                Filename of existing Lakes geometry file. i.e. <HUC_data_folder>/nwm_lakes_proj_subset.gpkg
            nwm_streams_filename:
                Filename of existing NWM streams input layer.
            max_length:
                Maximum acceptable length of stream segments (in meters).
            slope_min:
                Channel slope minimum value.
            lakes_buffer_input:
                Buffer size to use with lakes (in meters).

        PROCESSING STEPS

            1) Split stream segments based on lake boundaries and input threshold distance
            2) Calculate channel slope, manning's n, and LengthKm for each segment
            3) Create unique ids using HUC8 boundaries (and unique FIM_ID column)
            4) Create network traversal attribute columns (To_Node, From_Node, NextDownID)
            5) Create points layer with segment verticies encoded with HydroID's (used for catchment delineation in next step)
    """
    print("Loading data into RAM...")
    flows_gdf = gpd.read_file(flows_filename, engine="fiona")
    wbd8_gdf = gpd.read_file(wbd8_clp_filename, engine="fiona")

    if str(nwm_streams_filename).endswith(".parquet"):
        nwm_streams_gdf = gpd.read_parquet(nwm_streams_filename)
    else:
        nwm_streams_gdf = gpd.read_file(nwm_streams_filename, engine="fiona")

    lakes_gdf = None
    if Path(lakes_filename).exists():
        lakes_gdf = gpd.read_file(lakes_filename, engine="fiona")

    with rasterio.open(dem_filename, "r") as dem_dataset:
        split_flows_gdf, split_points_gdf = split_flows_in_memory(
            flows_gdf=flows_gdf,
            dem_dataset=dem_dataset,
            wbd8_gdf=wbd8_gdf,
            nwm_streams_gdf=nwm_streams_gdf,
            lakes_gdf=lakes_gdf,
            max_length=max_length,
            slope_min=slope_min,
            lakes_buffer_input=lakes_buffer_input,
        )

    print("Writing output files...")
    if len(split_flows_gdf) == 0:
        print("There are no flowlines after stream order filtering.")
        sys.exit(FIM_exit_codes.NO_FLOWLINES_EXIST.value)

    write_geodataframe(split_flows_gdf, split_flows_filename, index=False)

    if len(split_points_gdf) == 0:
        raise Exception("No points exist.")
    write_geodataframe(split_points_gdf, split_points_filename, index=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="split_flows.py")
    parser.add_argument("-f", "--flows-filename", help="flows-filename", required=True)
    parser.add_argument("-d", "--dem-filename", help="dem-filename", required=True)
    parser.add_argument("-s", "--split-flows-filename", help="split-flows-filename", required=True)
    parser.add_argument("-p", "--split-points-filename", help="split-points-filename", required=True)
    parser.add_argument("-w", "--wbd8-clp-filename", help="wbd8-clp-filename", required=True)
    parser.add_argument("-l", "--lakes-filename", help="lakes-filename", required=True)
    parser.add_argument("-n", "--nwm-streams-filename", help="nwm-streams-filename", required=True)
    parser.add_argument("-m", "--max-length", help="Maximum split distance (meters)", required=True)
    parser.add_argument("-t", "--slope-min", help="Minimum slope", required=True)
    parser.add_argument("-b", "--lakes-buffer-input", help="Lakes buffer distance (meters)", required=True)

    args = vars(parser.parse_args())
    args["max_length"] = float(args["max_length"])
    args["slope_min"] = float(args["slope_min"])
    args["lakes_buffer_input"] = float(args["lakes_buffer_input"])

    split_flows(**args)
