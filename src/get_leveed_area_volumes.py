#!/usr/bin/env python3

import argparse

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.features import rasterize


def get_leveed_area_volumes(
    dem_filename: str,
    masked_dem_filename: str,
    thalweg_filename: str,
    streams_filename: str,
    pixel_catchments_filename: str,
    catchments_filename: str,
    hand_filename: str,
    levees_filename: str,
    stages_filename: str,
    out_filename: str,
):
    """
    Calculates how much water levee-protected land holds in each catchment once the water is above the levee.

    Levee-protected land is masked from the DEM, so the rating curves leave it out. That is right until the
    water is above the levee. This writes the area and volume of the protected land for the stages above the
    levee crest. The crest is the median HAND of the levee cells in the catchment, or in the whole branch if
    the catchment has none. src/src_adjust_levees.py adds the result to the rating curves.

    Parameters
    ----------
    dem_filename: str
        Path to the DEM before levee-protected areas are masked.
    masked_dem_filename: str
        Path to the DEM after levee-protected areas are masked (from src/mask_dem.py).
    thalweg_filename: str
        Path to the flow-conditioned thalweg DEM.
    streams_filename: str
        Path to the stream pixels raster.
    pixel_catchments_filename: str
        Path to the raster with the catchment of each stream pixel.
    catchments_filename: str
        Path to the catchments (HydroID) raster.
    hand_filename: str
        Path to HAND.
    levees_filename: str
        Path to the levee lines that were burned into the DEM.
    stages_filename: str
        Path to the list of stages in the rating curves.
    out_filename: str
        Path to write the CSV file.
    """

    def read(filename):
        with rasterio.open(filename) as src:
            return src.read(1), src.nodata

    dem, nodata = read(dem_filename)
    masked_dem, _ = read(masked_dem_filename)
    thalweg, thalweg_nodata = read(thalweg_filename)
    streams, _ = read(streams_filename)
    pixel_catchments, _ = read(pixel_catchments_filename)
    catchments, _ = read(catchments_filename)
    with rasterio.open(hand_filename) as src:
        hand, hand_nodata = src.read(1), src.nodata
        transform, crs, bounds = src.transform, src.crs, src.bounds

    protected = (dem != nodata) & (masked_dem == nodata) & (catchments > 0)
    levees = gpd.read_file(levees_filename).to_crs(crs)
    levees = levees.cx[bounds.left : bounds.right, bounds.bottom : bounds.top]
    if levees.empty or not protected.any():
        print('No levee-protected land in this branch')
        return

    # Get the levee height in each catchment. Find the levee cells the same way as when they are burned into
    # the DEM (all touched cells). Levees inside protected land are masked in HAND, so they don't count.
    levee_cells = rasterize(levees.geometry, hand.shape, transform=transform, all_touched=True) == 1
    levee_cells &= (hand != hand_nodata) & (catchments > 0)
    if not levee_cells.any():
        print('No levees in the catchments of this branch')
        return
    levee_hand = pd.Series(hand[levee_cells])
    crests = levee_hand.groupby(catchments[levee_cells]).median()

    # Get HAND of the protected land: its elevation above the stream pixel that it drains to
    stream_cells = (streams == 1) & (thalweg != thalweg_nodata)
    stream_elevations = pd.Series(thalweg[stream_cells]).groupby(pixel_catchments[stream_cells]).min()
    land = pd.DataFrame({'CatchId': catchments[protected], 'dem': dem[protected]})
    land['hand'] = land['dem'] - pd.Series(pixel_catchments[protected]).map(stream_elevations)
    land['hand'] = land['hand'].clip(lower=0)
    land = land.dropna()

    # Add up the protected land that is under water at each stage above the crest
    stages = pd.read_csv(stages_filename)['Stage'].to_numpy()
    cell_area = abs(transform.a * transform.e)
    tables = []
    for catchment, land_hand in land.groupby('CatchId')['hand']:
        land_hand = np.sort(land_hand.to_numpy(dtype=float))
        above = stages[stages > crests.get(catchment, levee_hand.median())]
        cells = np.searchsorted(land_hand, above, side='left')
        volume = (above * cells - np.append(0, land_hand.cumsum())[cells]) * cell_area
        tables.append(
            pd.DataFrame(
                {'HydroID': catchment, 'Stage': above, 'Area (m2)': cells * cell_area, 'Volume (m3)': volume}
            )
        )
    if tables:
        pd.concat(tables).to_csv(out_filename, index=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Volume of levee-protected land above the levee crest')
    parser.add_argument('-dem', '--dem-filename', help='DEM before masking', required=True)
    parser.add_argument('-mdem', '--masked-dem-filename', help='Levee-masked DEM', required=True)
    parser.add_argument('-t', '--thalweg-filename', help='Conditioned thalweg DEM', required=True)
    parser.add_argument('-s', '--streams-filename', help='Stream pixels raster', required=True)
    parser.add_argument('-p', '--pixel-catchments-filename', help='Pixel catchments raster', required=True)
    parser.add_argument('-c', '--catchments-filename', help='Catchments raster', required=True)
    parser.add_argument('-hand', '--hand-filename', help='HAND raster', required=True)
    parser.add_argument('-nld', '--levees-filename', help='Burned levee lines', required=True)
    parser.add_argument('-stg', '--stages-filename', help='Stage list', required=True)
    parser.add_argument('-out', '--out-filename', help='Output CSV', required=True)

    args = vars(parser.parse_args())

    get_leveed_area_volumes(**args)
