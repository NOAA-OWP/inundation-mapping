#!/usr/bin/env python3

import argparse
import os
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterstats import zonal_stats


def process_buildings_fimpact_in_memory(
    hand_grid_raster: str,
    buildings_gdf: gpd.GeoDataFrame,
    catchments_gdf: gpd.GeoDataFrame,
    output_path: str = None,
) -> pd.DataFrame:
    """Processes Building impacts within a HUC region using the exact original FIM logic in RAM."""
    if buildings_gdf.empty or catchments_gdf.empty:
        return pd.DataFrame()

    # Get branch_id from output path or default context
    branch_id = Path(output_path).parent.name if output_path else "0"

    bldgs_gdf = buildings_gdf.copy()
    catchments_df = catchments_gdf[["HydroID", "feature_id", "geometry"]].copy()

    # Standardize ID types
    catchments_df["feature_id"] = catchments_df["feature_id"].astype(int).astype(str)
    catchments_df["HydroID"] = catchments_df["HydroID"].astype(int).astype(str)

    original_count = len(bldgs_gdf)

    # Read hand grid
    with rasterio.open(hand_grid_raster, "r") as hand_grid:
        hand_grid_profile = hand_grid.profile
        hand_grid_array = hand_grid.read(1)

        # Cheap prefilter: drop buildings whose HAND value is outside the max stage (> 25m)
        pts = bldgs_gdf.geometry.representative_point()
        hand_at_point = np.array([v[0] for v in hand_grid.sample(zip(pts.x, pts.y))])

    # HAND uses 0 to mark channel cells, which we need to exclude from the min threshold.
    # Remap 0 -> nodata once here so the built-in `min` stat below can exclude it natively.
    nodata = hand_grid_profile["nodata"]
    hand_grid_array = np.where(hand_grid_array == 0, nodata, hand_grid_array)

    hand_at_point = np.where(hand_at_point == nodata, np.nan, hand_at_point)
    bldgs_gdf = bldgs_gdf[~(hand_at_point > 25)]

    removed_pct = (original_count - len(bldgs_gdf)) / original_count * 100 if original_count > 0 else 0
    print(f"{branch_id}: HAND prefilter removed {removed_pct:.1f}% of {original_count} buildings")

    # Split buildings by HAND catchment boundaries so each piece has the correct HydroID
    bldgs_gdf = gpd.overlay(bldgs_gdf, catchments_df, how="intersection")
    bldgs_gdf = bldgs_gdf.explode(index_parts=True).reset_index(drop=True)

    if not bldgs_gdf.empty:
        bldgs_gdf["branch"] = str(branch_id)

        # Call zonal_stats with the built-in min stat
        with rasterio.Env():
            stats = zonal_stats(
                bldgs_gdf["geometry"],
                hand_grid_array,
                affine=hand_grid_profile["transform"],
                nodata=nodata,
                all_touched=True,
                stats=["min"],
            )

        bldgs_gdf.loc[:, "threshold_hand"] = [x.get("min") for x in stats]

        # Remove NaN threshold hands (e.g., leveed areas)
        bldgs_gdf = bldgs_gdf.dropna(subset=["threshold_hand"])

        if bldgs_gdf.empty:
            return pd.DataFrame()

        # Drop geometry column
        bldgs_gdf = bldgs_gdf.drop(columns="geometry")

        # Keep minimum HAND threshold per UUID/HydroID after geometric splitting
        group_cols = [c for c in ["UUID", "HydroID"] if c in bldgs_gdf.columns]
        if group_cols:
            min_idx = bldgs_gdf.groupby(group_cols)["threshold_hand"].idxmin()
            bldgs_gdf = bldgs_gdf.loc[min_idx]

        # String formatting for CSV output file
        cols_to_str = ["huc8", "HydroID", "feature_id", "branch"]
        for c in cols_to_str:
            if c in bldgs_gdf.columns:
                bldgs_gdf[c] = bldgs_gdf[c].astype(str)

        output_df = pd.DataFrame(bldgs_gdf)

        if output_path:
            output_df.to_csv(output_path, index=False)

        return output_df

    else:
        print(f"no split buildings for {branch_id}")
        return pd.DataFrame()


def process_buildings_fimpact(
    hand_grid_raster: str, buildings_polygons: str, catchments_path: str, output_path: str
) -> None:
    """
    Processes Buildings impacts within a HUC region using the FIMpact framework and saves the result to a csv file.
    CLI / File-based wrapper supporting Parquet and GPKG catchment inputs.

    Parameters:
    - hand_grid_raster (str): REQUIRED. Path to the source HAND raster file
    - buildings_polygons (str): REQUIRED. Path to a GeoParquet or GPKG file containing the buildings polygons.
    - catchments_path (str): REQUIRED. Path to HAND catchment GeoParquet or GPKG file
    - output_path (str): REQUIRED. Path where the output CSV file will be saved.

    """
    if os.path.exists(buildings_polygons):
        if str(buildings_polygons).endswith(".parquet"):
            buildings_gdf = gpd.read_parquet(buildings_polygons)
        else:
            buildings_gdf = gpd.read_file(buildings_polygons)
    else:
        buildings_gdf = gpd.GeoDataFrame()

    if os.path.exists(catchments_path):
        if str(catchments_path).endswith(".parquet"):
            catchments_gdf = gpd.read_parquet(catchments_path, columns=["HydroID", "feature_id", "geometry"])
        else:
            catchments_gdf = gpd.read_file(catchments_path)
    else:
        catchments_gdf = gpd.GeoDataFrame()

    process_buildings_fimpact_in_memory(
        hand_grid_raster=hand_grid_raster,
        buildings_gdf=buildings_gdf,
        catchments_gdf=catchments_gdf,
        output_path=output_path,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Process buildings FIMpact")

    parser.add_argument(
        "-g", "--hand_grid_raster", help="REQUIRED: Path for HAND grid raster file", required=True
    )

    parser.add_argument(
        "-r",
        "--buildings_polygons",
        help="REQUIRED: Path to a GeoParquet or GPKG file containing the buildings polygons",
        required=True,
    )

    parser.add_argument(
        "-c",
        "--catchments_path",
        help="REQUIRED: Path and file name of the HAND catchments GeoParquet or GeoPackage",
        required=True,
    )

    parser.add_argument(
        "-o", "--output_path", help="REQUIRED: Path where the output csv file will be saved", required=True
    )

    args = vars(parser.parse_args())

    process_buildings_fimpact(**args)
