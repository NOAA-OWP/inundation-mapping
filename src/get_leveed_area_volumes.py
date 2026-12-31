#!/usr/bin/env python3

import argparse

import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
from rasterio.features import rasterize
from scipy.spatial import cKDTree


def get_leveed_area_volumes(
    dem_filename: str,
    masked_dem_filename: str,
    thalweg_filename: str,
    streams_filename: str,
    catchments_filename: str,
    levees_filename: str,
    stages_filename: str,
    out_filename: str,
):
    """
    Calculates how much water levee-protected land holds in each catchment once the water is above the levee.

    Levee-protected land is masked from the DEM, so the rating curves leave it out. That is right until the
    water is above the levee. This writes the area and volume of the protected land for the stages above the
    levee crest. Protected land and levees count for the catchment of the nearest stream pixel, even if the
    land drains to another catchment, because the water comes over the levee there. The crest is the median
    height of the levee cells that count for the catchment, or of all levee cells in the branch if it has
    none. src/src_adjust_levees.py adds the result to the rating curves.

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
    catchments_filename: str
        Path to the catchments (HydroID) raster.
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
    with rasterio.open(catchments_filename) as src:
        catchments = src.read(1)
        transform, crs, bounds = src.transform, src.crs, src.bounds

    protected = (dem != nodata) & (masked_dem == nodata) & (catchments > 0)
    levees = gpd.read_file(levees_filename).to_crs(crs)
    levees = levees.cx[bounds.left : bounds.right, bounds.bottom : bounds.top]
    if levees.empty or not protected.any():
        print('No levee-protected land in this branch')
        return

    stream_pixels = np.argwhere((streams == 1) & (thalweg != thalweg_nodata) & (catchments > 0))
    if len(stream_pixels) == 0:
        print('No streams in the catchments of this branch')
        return
    stream_tree = cKDTree(stream_pixels)

    def get_heights(cells):
        # Height of each cell above the nearest stream pixel, and the catchment of that pixel
        nearest = tuple(stream_pixels[stream_tree.query(np.argwhere(cells))[1]].T)
        return pd.DataFrame({'CatchId': catchments[nearest], 'height': dem[cells] - thalweg[nearest]})

    # Get the levee height in each catchment. Find the levee cells the same way as when they are burned into
    # the DEM (all touched cells). Levees inside protected land are masked, so they don't count.
    levee_cells = rasterize(levees.geometry, dem.shape, transform=transform, all_touched=True) == 1
    crest_heights = get_heights(levee_cells & (masked_dem != nodata) & (catchments > 0))
    if crest_heights.empty:
        print('No levees in the catchments of this branch')
        return
    crests = crest_heights.groupby('CatchId')['height'].median()

    # Add up the protected land that is under water at each stage above the crest
    stages = pd.read_csv(stages_filename)['Stage'].to_numpy()
    cell_area = abs(transform.a * transform.e)
    tables = []
    for catchment, heights in get_heights(protected).groupby('CatchId')['height']:
        crest = crests.get(catchment, crest_heights['height'].median())
        if crest <= 0:  # The levees are lower than the stream, so they protect against another one
            continue
        above = stages[stages > crest]
        heights = np.sort(heights.clip(lower=0).to_numpy(dtype=float))
        cells = np.searchsorted(heights, above, side='left')
        volume = (above * cells - np.append(0, heights.cumsum())[cells]) * cell_area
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
    parser.add_argument('-c', '--catchments-filename', help='Catchments raster', required=True)
    parser.add_argument('-nld', '--levees-filename', help='Burned levee lines', required=True)
    parser.add_argument('-stg', '--stages-filename', help='Stage list', required=True)
    parser.add_argument('-out', '--out-filename', help='Output CSV', required=True)

    args = vars(parser.parse_args())

    get_leveed_area_volumes(**args)
