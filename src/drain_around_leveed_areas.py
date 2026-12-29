#!/usr/bin/env python3

import argparse

import numpy as np
import pyflwdir
import rasterio as rio
from scipy.ndimage import binary_dilation


# D8 value for each TauDEM flow direction (0 = none, 1 = east, then counterclockwise to 8 = southeast)
TAUDEM_TO_D8 = np.array([0, 1, 128, 64, 32, 16, 8, 4, 2], dtype=np.uint8)


def drain_around_leveed_areas(
    dem_filename: str, masked_dem_filename: str, flow_direction_filename: str, streams_filename: str
):
    """
    Makes land that drains to the stream through levee-protected land drain around it instead.

    The flow directions come from the DEM before levee-protected land is masked. So the land behind it gets
    its HAND from the stream on the other side, and floods while the protected land in between is dry. This
    script sends that land along the lowest way around the protected land. It also raises its elevation to the
    highest point on the way, because water from the stream has to get over that first. Land without a way
    around is masked.

    Parameters
    ----------
    dem_filename: str
        Path to the DEM before levee-protected areas are masked.
    masked_dem_filename: str
        Path to the DEM after levee-protected areas are masked (from src/mask_dem.py). Overwritten.
    flow_direction_filename: str
        Path to the TauDEM D8 flow direction raster. Overwritten.
    streams_filename: str
        Path to the stream pixels raster.
    """

    with rio.open(masked_dem_filename) as src:
        dem, nodata, dem_profile = src.read(1), src.nodata, src.profile
    with rio.open(dem_filename) as src:
        protected = (src.read(1) != src.nodata) & (dem == nodata)
    if not protected.any():
        return
    with rio.open(flow_direction_filename) as src:
        directions, directions_profile = src.read(1), src.profile
    with rio.open(streams_filename) as src:
        streams = src.read(1) > 0

    # Find what kind of stream cell each cell drains to (1 = not masked, 2 = masked), and what it reaches
    # first on its way there (3 = protected land)
    to_stream = np.where(streams, np.where(protected, 2, 1), 0).astype(np.int32)
    first = np.where(protected & ~streams, 3, to_stream).astype(np.int32)
    d8 = TAUDEM_TO_D8[np.where((directions >= 1) & (directions <= 8), directions, 0)]
    flow = pyflwdir.from_array(d8, ftype='d8')
    to_stream = flow.fillnodata(to_stream, nodata=0, direction='up')
    first = flow.fillnodata(first, nodata=0, direction='up')
    behind = (first == 3) & (to_stream == 1) & (dem != nodata)
    in_front = (first == 1) & (dem != nodata)

    # Fill the land behind from the edge of the land in front, lowest ground first
    edge = in_front & binary_dilation(behind, np.ones((3, 3)))
    filled, d8 = pyflwdir.dem.fill_depressions(
        np.where(behind | edge, dem, nodata), nodata=nodata, idxs_pit=np.flatnonzero(edge)
    )
    around = behind & (d8 > 0)
    dem[around] = filled[around]
    dem[behind & ~around] = nodata
    for taudem_value, d8_value in enumerate(TAUDEM_TO_D8):
        directions[around & (d8 == d8_value)] = taudem_value

    with rio.open(masked_dem_filename, 'w', **dem_profile) as dst:
        dst.write(dem, 1)
    with rio.open(flow_direction_filename, 'w', **directions_profile) as dst:
        dst.write(directions, 1)
    print(f'{around.sum()} cells drain around levee-protected land, {(behind & ~around).sum()} are masked')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Make land behind levee-protected land drain around it')
    parser.add_argument('-dem', '--dem-filename', help='DEM before masking', required=True)
    parser.add_argument(
        '-mdem', '--masked-dem-filename', help='Levee-masked DEM (overwritten)', required=True
    )
    parser.add_argument(
        '-fd', '--flow-direction-filename', help='D8 flow directions (overwritten)', required=True
    )
    parser.add_argument('-s', '--streams-filename', help='Stream pixels raster', required=True)

    args = vars(parser.parse_args())

    drain_around_leveed_areas(**args)
