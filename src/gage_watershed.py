#!/usr/bin/env python3
"""
gage_watershed.py
-----------------
Finds the area that drains to each stream reach or stream pixel, using the D8 flow directions.
Same result as TauDEM's gagewatershed, which searches a list of all of the stream pixels for every stream pixel
and takes minutes for a large HUC.
"""

import geopandas as gpd
import numpy as np
import pandas as pd
from affine import Affine
from numba import njit


# Cells that don't drain to a stream (same value as TauDEM)
WATERSHED_NODATA = -2147483647

# Row and column steps for TauDEM's flow directions: 1 is east, 2 is northeast, and so on up to 8, southeast
ROW_STEPS = np.array([0, 0, -1, -1, -1, 0, 1, 1, 1])
COL_STEPS = np.array([0, 1, 1, 0, -1, -1, -1, 0, 1])


@njit(cache=True)
def gage_watershed(flow_dir: np.ndarray, ids: np.ndarray) -> None:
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


def points_to_raster(points: gpd.GeoDataFrame, shape: tuple[int, int], transform: Affine) -> np.ndarray:
    """
    Puts the IDs of points in the raster cells that they are in.

    Parameters
    ----------
    points : gpd.GeoDataFrame
        Points with an 'id' column. If more than one point is in a cell, the first one is used.
    shape : tuple[int, int]
        Rows and columns of the raster.
    transform : Affine
        Transform of the raster.

    Returns
    -------
    np.ndarray
        The IDs, and 0 for the cells without a point.
    """
    cells = pd.DataFrame(
        {
            "row": ((transform.f - points.geometry.y) / -transform.e).astype(int),
            "col": ((points.geometry.x - transform.c) / transform.a).astype(int),
            "id": points["id"],
        }
    )
    cells = cells[cells["row"].between(0, shape[0] - 1) & cells["col"].between(0, shape[1] - 1)]
    cells = cells.drop_duplicates(["row", "col"])

    raster = np.zeros(shape, dtype=np.int32)
    raster[cells["row"], cells["col"]] = cells["id"]

    return raster
