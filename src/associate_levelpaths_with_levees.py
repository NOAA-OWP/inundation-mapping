#!/usr/bin/env python3

import argparse
import os

import geopandas as gpd
import numpy as np
import pandas as pd
import shapely


gpd.options.io_engine = "pyogrio"


def associate_levelpaths_with_levees(
    levees_filename: str,
    levee_id_attribute: str,
    leveed_areas_filename: str,
    levelpaths_filename: str,
    branch_id_attribute: str,
    levee_buffer: float,
    out_filename: str,
):
    """
    Finds the levelpath(s) that each levee protects its leveed area against. These are the levelpaths that:
        1) come within levee_buffer of the levee on the river side, where the levee is closer than the leveed
           area, and
        2) don't run through the leveed area. A levelpath that crosses the levee more than once isn't seen as
           running through it, because then the two lines just don't line up.

    Parameters
    ----------
    levees_filename: str
        Path to levees file.
    levee_id_attribute: str
        Name of levee ID attribute.
    leveed_areas_filename: str
        Path to levee-protected areas file.
    levelpaths_filename: str
        Path to level paths file.
    branch_id_attribute: str
        Name of branch ID attribute.
    levee_buffer: float
        Distance to buffer from levee.
    out_filename: str
        Path to write output CSV file.
    """

    if not (
        os.path.exists(levees_filename)
        and os.path.exists(leveed_areas_filename)
        and os.path.exists(levelpaths_filename)
    ):
        return

    # Read in geodataframes
    levees = gpd.read_file(levees_filename)
    leveed_areas = gpd.read_file(leveed_areas_filename)
    levelpaths = gpd.read_parquet(levelpaths_filename)

    levees[levee_id_attribute] = levees[levee_id_attribute].astype(int)
    leveed_areas[levee_id_attribute] = leveed_areas[levee_id_attribute].astype(int)
    levelpaths[branch_id_attribute] = levelpaths[branch_id_attribute].astype(int)

    # Get one geometry for each levee, leveed area and levelpath
    leveed_areas.geometry = leveed_areas.make_valid()
    levees = levees.dissolve(by=levee_id_attribute).geometry
    leveed_areas = leveed_areas.dissolve(by=levee_id_attribute).geometry
    levelpaths = levelpaths.set_index(branch_id_attribute).geometry

    # Levees, leveed areas and levelpaths have different sources, so they can be this far (m) out of line
    tolerance = 100

    associated = []
    for levee_id, leveed_area in leveed_areas.items():
        if levee_id in levees.index:
            levee = levees[levee_id]
            near_levee = levee.buffer(levee_buffer)
        else:
            # Without a levee line, use all levelpaths around the leveed area
            levee = leveed_area
            near_levee = leveed_area.buffer(2 * levee_buffer)

        for levelpath_id, levelpath in levelpaths[levelpaths.intersects(near_levee)].items():
            # Skip levelpaths that run through the leveed area
            crossings = shapely.get_parts(levelpath.intersection(levee))
            crossings = np.sum(shapely.get_type_id(crossings) == shapely.GeometryType.POINT)
            if crossings < 2 and levelpath.intersection(leveed_area).length > tolerance:
                continue

            # Check if the levee is closer than the leveed area at any point (every 50 m) along the levelpath
            points = levelpath.intersection(near_levee).segmentize(50)
            points = shapely.points(shapely.get_coordinates(points))
            if np.any(shapely.distance(points, levee) < shapely.distance(points, leveed_area) + tolerance):
                associated.append([levee_id, levelpath_id])

    out_df = pd.DataFrame(associated, columns=[levee_id_attribute, branch_id_attribute])
    out_df.to_csv(out_filename, index=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Associate level paths with levees')
    parser.add_argument('-nld', '--levees-filename', help='NLD levees filename', required=True, type=str)
    parser.add_argument('-l', '--levee-id-attribute', help='Levee ID attribute name', required=True, type=str)
    parser.add_argument('-out', '--out-filename', help='out CSV filename', required=True, type=str)
    parser.add_argument(
        '-s', '--levelpaths-filename', help='Level path layer filename', required=True, type=str
    )
    parser.add_argument(
        '-b', '--branch-id-attribute', help='Level path ID attribute name', required=True, type=str
    )
    parser.add_argument(
        '-lpa', '--leveed-areas-filename', help='NLD levee-protected areas filename', required=True, type=str
    )
    parser.add_argument('-w', '--levee-buffer', help='Buffer width (in meters)', required=True, type=float)

    args = vars(parser.parse_args())

    associate_levelpaths_with_levees(**args)
