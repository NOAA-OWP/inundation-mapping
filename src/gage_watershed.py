#!/usr/bin/env python3
"""
Finds the area that drains to each stream reach and to each stream pixel, using the D8 flow directions.

Same result as TauDEM's gagewatershed, which searches a list of all of the stream pixels for every stream pixel and
takes minutes for a large HUC.
"""

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from numba import njit


# Cells that don't drain to a stream (same value as TauDEM)
WATERSHED_NODATA = -2147483647

# Row and column steps for TauDEM's flow directions: 1 is east, 2 is northeast, and so on up to 8, southeast
ROW_STEPS = np.array([0, 0, -1, -1, -1, 0, 1, 1, 1])
COL_STEPS = np.array([0, 1, 1, 0, -1, -1, -1, 0, 1])


@njit(cache=True)
def gage_watershed(flow_dir, ids):
    """
    Gives every cell the ID of the first cell downstream that has one, or WATERSHED_NODATA if there is none.

    Parameters
    ----------
    flow_dir : np.ndarray
        TauDEM D8 flow directions (1 to 8). Cells with any other value don't flow anywhere.
    ids : np.ndarray
        ID of the reach or pixel for the stream cells, and 0 for all other cells. This array is filled in place.
    """
    rows, cols = ids.shape

    for start_row in range(rows):
        for start_col in range(cols):
            # Follow the flow to the first cell that isn't 0 anymore, or out of the raster
            row, col = start_row, start_col
            while 0 <= row < rows and 0 <= col < cols and ids[row, col] == 0:
                ids[row, col] = WATERSHED_NODATA
                direction = flow_dir[row, col]
                if 1 <= direction <= 8:
                    row += ROW_STEPS[direction]
                    col += COL_STEPS[direction]

            if not (0 <= row < rows and 0 <= col < cols):
                continue

            # Follow the flow again and give the value of that cell to all of the cells on the way
            found_id = ids[row, col]
            row, col = start_row, start_col
            while ids[row, col] != found_id:
                ids[row, col] = found_id
                direction = flow_dir[row, col]
                row += ROW_STEPS[direction]
                col += COL_STEPS[direction]


def points_to_raster(points, shape, transform):
    """
    Puts the IDs of points in the raster cells that they are in.

    Parameters
    ----------
    points : gpd.GeoDataFrame
        Points with an 'id' column. If more than one point is in a cell, the first one is used.
    shape : tuple[int, int]
        Rows and columns of the raster.
    transform : affine.Affine
        Transform of the raster.

    Returns
    -------
    np.ndarray
        The IDs, and 0 for the cells without a point.
    """
    cells = pd.DataFrame(
        {
            'row': ((transform.f - points.geometry.y) / -transform.e).astype(int),
            'col': ((points.geometry.x - transform.c) / transform.a).astype(int),
            'id': points['id'],
        }
    )
    cells = cells[cells['row'].between(0, shape[0] - 1) & cells['col'].between(0, shape[1] - 1)]
    cells = cells.drop_duplicates(['row', 'col'])

    raster = np.zeros(shape, dtype=np.int32)
    raster[cells['row'], cells['col']] = cells['id']

    return raster


def make_reach_and_pixel_watersheds(
    flow_direction_filename,
    split_points_filename,
    stream_pixels_filename,
    reach_watersheds_filename,
    pixel_watersheds_filename,
):
    """
    Makes a raster with the ID of the reach that each cell drains to, and one with the number of the stream pixel.

    Parameters
    ----------
    flow_direction_filename : str
        TauDEM D8 flow direction raster.
    split_points_filename : str
        Points along the split reaches, with the HydroID of the reach in the 'id' column (made by split_flows.py).
    stream_pixels_filename : str
        Raster with 1 for the stream pixels. They are numbered row by row, starting at 1.
    reach_watersheds_filename : str
        Output raster with the HydroID of the reach.
    pixel_watersheds_filename : str
        Output raster with the number of the stream pixel.
    """
    with rasterio.open(flow_direction_filename) as src:
        flow_dir = src.read(1)
        profile = src.profile
    profile.update(dtype='int32', nodata=WATERSHED_NODATA, compress='LZW', BIGTIFF='YES')

    ids = points_to_raster(gpd.read_file(split_points_filename), flow_dir.shape, profile['transform'])
    gage_watershed(flow_dir, ids)
    with rasterio.open(reach_watersheds_filename, 'w', **profile) as dst:
        dst.write(ids, 1)

    with rasterio.open(stream_pixels_filename) as src:
        is_stream = src.read(1) >= 1
    ids = np.zeros_like(ids)
    ids[is_stream] = np.arange(1, np.count_nonzero(is_stream) + 1)
    gage_watershed(flow_dir, ids)
    with rasterio.open(pixel_watersheds_filename, 'w', **profile) as dst:
        dst.write(ids, 1)
