#!/usr/bin/env python3
import argparse
import os
import sys

from contextlib import ExitStack
from os.path import splitext
from typing import List, Optional, Tuple, Union
from warnings import warn

import fiona
import geopandas as gpd
import numpy as np
import pandas as pd
import rasterio
import xarray as xr
from rasterio.io import DatasetReader
from rasterio.mask import mask
from shapely.geometry import shape


gpd.options.io_engine = "pyogrio"


class hydroTableHasOnlyLakes(Exception):
    """Raised when a Hydro-Table only has lakes"""

    pass


class NoForecastFound(Exception):
    """Raised when no forecast is available for a given Hydro-Table"""

    pass


def inundate(
    rem: Union[str, rasterio.io.DatasetReader],
    catchments: Union[str, rasterio.io.DatasetReader],
    catchment_poly: Union[str, pd.DataFrame],
    hydro_table: Union[str, pd.DataFrame],
    forecast: Union[str, pd.DataFrame],
    mask_type: Optional[Union[str, List[str]]] = None,
    hucs: Optional[Union[str, fiona.Collection]] = None,
    hucs_layerName: Optional[str] = None,
    subset_hucs: Optional[Union[str, List[str]]] = None,
    num_workers: Optional[int] = 1,
    aggregate: Optional[bool] = False,
    inundation_raster: Optional[str] = None,
    depths: Optional[str] = None,
    src_table: Optional[str] = None,
    quiet: Optional[bool] = False,
    precalb_option: Optional[bool] = False,
    windowed: Optional[bool] = False,
) -> Tuple[List[str], List[str], List[str]]:
    """

    Run inundation on FIM >=3.0 outputs at job-level scale or aggregated scale

    Generate depths raster, inundation raster, and inundation polygon from FIM >=3.0 outputs.
    Can use the FIM 3.0 outputs at native HUC level or the aggregated products.
    Be sure to pass a HUCs file to process in batch mode if passing aggregated products.

    Parameters
    ----------
    rem : str or rasterio.io.DatasetReader
        File path to or rasterio dataset reader of Relative Elevation Model raster.
        Must have the same CRS as catchments raster.
    catchments : str or rasterio.io.DatasetReader
        File path to or rasterio dataset reader of Catchments raster. Must have the same CRS as REM raster
    catchment_poly : str or geopandas GeoDataFrame
        File path to or rasterio dataset reader of Catchments raster. Must have the same CRS as REM raster
    hydro_table : str or pandas.DataFrame
        File path to hydro-table csv or Pandas DataFrame object with correct indices and columns.
    forecast : str or pandas.DataFrame
        File path to forecast csv or Pandas DataFrame with correct column names.
    mask_type : Optional[str], default=None
        How to mask the datasets for processing inundation
    hucs : Optional[Union[str, fiona.Collection]], default=None
        Batch mode only. File path or fiona collection of vector polygons in HUC 4,6,or 8's to inundate on.
        Must have an attribute named as either "HUC4","HUC6", or "HUC8" with the associated values.
    hucs_layerName : Optional[str], default=None
        Batch mode only. Layer name in hucs to use if multi-layer file is passed.
    subset_hucs : Optional[Union[str, List[str]]], default=None
        Batch mode only. File path to line delimited file, HUC string, or list of HUC strings to
        further subset hucs file for inundating.
    num_workers : Optional[int], default=1
        Batch mode only. Number of workers to use in batch mode. Must be 1 or greater.
    aggregate : Optional[bool], default=False
        Batch mode only. Aggregates output rasters to VRT mosaic files and merges polygons to single GPKG file
        Currently not functional. Raises warning and sets to false. On to-do list.
    inundation_raster : Optional[str], default=None
        Path to optional inundation raster output. Appends HUC number if ran in batch mode.
    depths : Optional[str], default=None
        Path to optional depths raster output. Appends HUC number if ran in batch mode.
    src_table : Optional[str], default=None
        Table to subset main hydrotable.
    quiet : Optional[bool], default=False
        Quiet output.
    precalb_option : Optional[bool], default=False
        Whether to use precalb discharge in hydrotable. If True, will use precalb_discharge_cms column
    windowed : Optional[bool], default=False
        Memory efficient operation to process inundation

    Returns
    -------
    error_code : Tuple[List[str], List[str], List[str]]
        Map files for depths, inundation_extent, and inundation_extent polygons

    Raises
    ------
    TypeError
        Wrong input data types
    AssertionError
        Wrong input data types

    Warns
    -----
    warn
        if aggregate set to true, will revert to false.

    Notes
    -----
    - Specifying a subset of the domain in rem or catchments to inundate on is achieved by the HUCs file or
        the forecast file.

    """

    # check for num_workers
    num_workers = int(num_workers)
    assert num_workers >= 1, "Number of workers should be 1 or greater"
    if (num_workers > 1) & (hucs is None):
        raise AssertionError("Pass a HUCs file to batch process inundation mapping")

        # check that aggregate is only done for hucs mode
    aggregate = bool(aggregate)
    if aggregate:
        warn("Aggregate feature currently not working. Setting to false for now.")
        aggregate = False
    if hucs is None:
        assert not aggregate, "Pass HUCs file if aggregation is desired"

    # print("checkpoint 1 - inundate")

    stack = ExitStack()
    # input rem
    if isinstance(rem, str):
        rem = stack.enter_context(rasterio.open(rem))
    elif isinstance(rem, DatasetReader):
        pass
    else:
        raise TypeError("Pass rasterio DatasetReader or filepath for rem")

    # input catchments grid
    if isinstance(catchments, str):
        catchments = stack.enter_context(rasterio.open(catchments))
    elif isinstance(catchments, DatasetReader):
        pass
    else:
        raise TypeError("Pass rasterio DatasetReader or filepath for catchments")

    # check for matching number of bands and single band only
    assert ((rem.transform * (0, 0)) == (catchments.transform * (0, 0))) and (
        (rem.transform * (rem.width, rem.height))
        == (catchments.transform * (catchments.width, catchments.height))
    ), "REM and catchments rasters require same upper left and lower right extents"

    # open hucs
    if hucs is None:
        pass
    elif isinstance(hucs, str):
        hucs = stack.enter_context(fiona.open(hucs, 'r', layer=hucs_layerName))
    elif isinstance(hucs, fiona.Collection):
        pass
    else:
        raise TypeError("Pass fiona collection or filepath for hucs")

    # print("checkpoint 2 - inundate")

    depths_profile = rem.profile
    inundation_profile = catchments.profile

    int_16 = inundation_profile['dtype'] == 'int16'

    # catchment stages dictionary
    if hydro_table is not None:
        # print("checkpoint 3 - inundate")

        catchmentStagesDict, hucSet = __subset_hydroTable_to_forecast(
            hydro_table, forecast, subset_hucs, int_16, precalb_option
        )
    else:
        raise TypeError("Pass hydro table csv")

    if catchmentStagesDict is not None:
        # print("checkpoint 4 - inundate")

        if src_table is not None:
            create_src_subset_csv(hydro_table, catchmentStagesDict, src_table)

        depths_profile.update(driver='GTiff', blockxsize=256, blockysize=256, tiled=True)

        inundation_profile.update(driver='GTiff', blockxsize=256, blockysize=256, tiled=True, nodata=0)

        depth_rst = None
        if depths is not None:
            depth_rst = stack.enter_context(rasterio.open(depths, "w+", **depths_profile))

        inundation_rst = None
        if inundation_raster is not None and inundation_profile is not None:
            inundation_rst = stack.enter_context(rasterio.open(inundation_raster, "w+", **inundation_profile))

        if int_16:
            nodata = np.int16(inundation_profile['nodata'])
        else:
            nodata = np.int32(inundation_profile['nodata'])

        # print("checkpoint 5 - inundate")
        # make windows generator
        window_gen = __make_windows_generator(
            rem,
            catchments,
            catchment_poly,
            mask_type,
            catchmentStagesDict,
            inundation_raster,
            depths,
            quiet,
            hucs=hucs,
            hucSet=hucSet,
            windowed=windowed,
            depth_rst=depth_rst,
            inundation_rst=inundation_rst,
            inundation_nodata=nodata,
            min_value=30 if int_16 else 0.03048,
        )

        inundation_rasters = []
        depth_rasters = []
        inundation_polys = []

        # Temporarily incurring serial processing
        for wg in window_gen:
            future = __inundate_in_huc(**wg)
            inundation_rasters += [future[0]]
            depth_rasters += [future[1]]
            inundation_polys += [future[2]]

    stack.close()

    # print("checkpoint 6 - inundate")

    return inundation_rasters, depth_rasters, inundation_polys


def __inundate_in_huc(
    rem_array: np.ndarray,
    catchments_array: np.ndarray,
    depth_rst: rasterio.io.DatasetWriter,
    inundation_rst: rasterio.io.DatasetWriter,
    hucCode: int,
    catchmentStagesDict: tuple,
    depths: str,
    inundation_raster: str,
    quiet: Optional[bool] = False,
    window: Optional[bool] = None,
    inundation_nodata: Optional[int] = None,
    min_value=30,
) -> tuple[str, str, str]:
    """
    Inundate within the chosen scope

    Parameters
    ----------
    rem_array : np.ndarray
        File path to or rasterio dataset reader of Relative Elevation Model raster.
    catchments_array : np.ndarray
        File path to or rasterio dataset reader of Catchments raster.
    depth_rst : rasterio.io.DatasetWriter
        Dataset to write depth data to
    inundation_rst : rasterio.io.DatasetWriter
        Dataset to write inundation extent to
    hucCode : str
        Catchment processing unit to inundate
    catchmentStagesDict : tuple
        Ordered array mapping with HydroID as a key and flood stage as a value
    depths : str
        Name of inundation depth dataset
    inundation_raster : str
        Name of inundation extent dataset
    quiet : Optional[bool], default = None
        Whether to supress printed output
    window : Optional[bool], default = None
        Whether to use window memory optimization
    inundation_nodata : Optional[int], default = None
        Value for inundation extent nodata

    Returns
    -------
    Tuple[str, str, str]
        Name of depth raster, inundation extent raster, and inundation polygons (could be None)

    """
    # verbose print
    # if hucCode is not None:
    #     __vprint("Inundating {} ...".format(hucCode), not quiet)

    rem, catchments = _fast_inundate(
        rem_array, catchments_array, catchmentStagesDict, inundation_nodata, min_value
    )

    if depths is not None:
        depth_rst.write(rem, window=window, indexes=1)

    if inundation_raster is not None:
        inundation_rst.write(catchments, window=window, indexes=1)

    return inundation_raster, depths, None


def _fast_inundate(rem, catchment, stage_dict, nodata_c, min_value):
    """
    Parameters
    ----------
        rem : np.ndarray
            Relative elevation model values which will be replaced by inundation depth values
        catchments : np.ndarray
            Rasterized catchments represented by HydroIDs to be replaced with inundation values
        catchment_stages_dict : tuple
            Ordered array mapping with HydroID as a key and flood stage as a value
        x : int
            Shape of longitude coordinates
        y : int
            Shape of latitude coordinates
        nodata_c : int
            Nodata value to use for catchment values

    Notes
    -----
    Internally, the catchment is RLE encoded to significantly improve runtime during the stage lookup.
    The rem and catchments arrays are assumed to be C-contiguous.
    """
    c_contig = rem.flags.c_contiguous and catchment.flags.c_contiguous

    valid = catchment != nodata_c
    all_valid = valid.all()

    if all_valid and c_contig:
        # Use 1D views. Modifies data in place avoiding an expensive copy.
        vc = catchment.ravel()
        vr = rem.ravel()
        copy_back = False
    else:
        vc = catchment[valid]
        vr = rem[valid]
        copy_back = True

    keys, values = stage_dict
    matched = False
    if vc.size > 0 and len(keys) > 0:
        # RLE compress the valid catchement pixels
        is_run_end = np.empty(vc.size, dtype=bool)
        np.not_equal(vc[:-1], vc[1:], out=is_run_end[:-1])
        is_run_end[-1] = True
        run_ends = np.flatnonzero(is_run_end)
        del is_run_end

        run_values = vc[run_ends]
        run_lengths = np.empty_like(run_ends)
        run_lengths[0] = run_ends[0] + 1
        np.subtract(run_ends[1:], run_ends[:-1], out=run_lengths[1:])
        del run_ends

        # Lookup only the compressed run values
        run_idx = np.searchsorted(keys, run_values)
        np.minimum(run_idx, len(keys) - 1, out=run_idx)
        run_mask = keys[run_idx] == run_values
        del run_values

        if matched := np.any(run_mask):
            # Expand the runs back to their original size
            mask = np.repeat(run_mask, run_lengths)
            depths = np.repeat(values[run_idx], run_lengths)

    if not matched:
        vr.fill(0)
        vc *= -1
    else:
        np.subtract(depths, vr, out=depths, where=mask)

        tmp = vr >= 0
        np.logical_and(mask, tmp, out=mask)
        np.greater_equal(depths, min_value, out=tmp)
        np.logical_and(mask, tmp, out=mask)
        del tmp
        # mask = mask & (vr >= 0) & (depths >= min_value)
        np.copyto(vr, depths, where=mask)
        del depths

        mask = np.logical_not(mask, out=mask)
        vr[mask] = 0
        vc[mask] *= -1
        del mask

    if copy_back:
        # Copy back to rem and catchment arrays
        rem[valid] = vr
        catchment[valid] = vc

        np.logical_not(valid, out=valid)
        rem[valid] = 0
        catchment[valid] = nodata_c
    return rem, catchment


def __make_windows_generator(
    rem: rasterio.io.DatasetReader,
    catchments: rasterio.io.DatasetReader,
    catchment_poly: Union[str, gpd.GeoDataFrame],
    mask_type: str,
    catchmentStagesDict: tuple,
    inundation_raster: str,
    depths: str,
    quiet: bool,
    hucs: Optional[list] = None,
    hucSet: Optional[list] = None,
    windowed: Optional[bool] = False,
    depth_rst: Optional[str] = None,
    inundation_rst: Optional[str] = None,
    inundation_nodata: Optional[int] = None,
    min_value: int = 30,
):
    """
    Generator to split processing in to windows or different masked datasets

    Parameters
    ----------
    rem : DatasetReader
        Relative elevation model raster dataset
    catchments : DatasetReader
        Rasterized catchments represented by HydoIDs dataset
    catchment_poly: Union[str, gpd.GeoDataFrame]
        File name or GeoDataFrame containing catchment polygon data
    mask_type: str
        Specifies what type of mask procedure to use
    catchmentStagesDict : tuple
        Ordered array mapping with HydroID as a key and flood stage as a value
    inundation_raster : str
        Name of inundation extent raster to output
    depths : str
        Name of inundation depth raster to output
    quiet : bool
        Whether to suppress printed output or run in verbose mode
    hucs : Optional[list], default = None
        HUC values to process
    hucSet : Optional[list], default=None
        Prefixes of HUC to look for and process
    windowed: Optional[bool], default = False
        Whether to use memory optimized windows
    depth_rst: Optional[str], default = None
        Name of depth raster to output
    inundation_rst: Optional[str] = None
        Name of inundation raster to output
    inundation_nodata: Optional[int] = None
        Value of nodata value in inundation extent

    Returns
    -------
    Tuple of rioxarray Datasets/DataArrays and other data
    rem_array : np.ndarray
        Either full or masked dataset
    catchments_array : np.ndarray
        Either full or masked dataset
    depth_rst : rasterio.io.DatasetWriter
        Dataset to write depth data to
    inundation_rst : rasterio.io.DatasetWriter
        Dataset to write inundation extent data to
    hucCode : str
        Code representing the huc processing unit
    catchmentStagesDict : tuple
        Ordered array mapping with HydroID as a key and flood stage as a value
    depths : str
        Name of inundation depth raster to output
    inundation_raster : str
        Name of inundation extent raster to output
    quiet: bool
        Whether to suppress printed output or run in verbose mode
    window : bool
        Whether to use memory optimization
    inundation_nodata : int
        Value for inundation extent nodata

    """

    if hucs is not None:
        # get attribute name for HUC column
        for huc in hucs:
            for hucColName in huc['properties'].keys():
                if 'HUC' in hucColName:
                    # hucSize = int(hucColName[-1])
                    break
            break

        # make windows
        # returns hucCode if current huc is in hucSet (at least starts with)
        def __return_huc_in_hucSet(hucCode, hucSet):
            for hs in hucSet:
                if hs.startswith(hucCode):
                    return hucCode

        if isinstance(catchment_poly, str):
            if os.path.splitext(catchment_poly)[-1].lower() == '.parquet':
                catchment_poly = gpd.read_parquet(catchment_poly)
            else:
                catchment_poly = gpd.read_file(catchment_poly)

        for huc in hucs:
            # returns hucCode if current huc is in hucSet (at least starts with)

            if __return_huc_in_hucSet(huc['properties'][hucColName], hucSet) is None:
                continue

            try:
                if mask_type == "huc":
                    # window = geometry_window(rem,shape(huc['geometry']))
                    rem_array, window_transform = mask(rem, shape(huc['geometry']), crop=True, indexes=1)
                    catchments_array = mask(catchments, shape(huc['geometry']), crop=True, indexes=1)
                elif mask_type == "filter":

                    if isinstance(catchment_poly, str):
                        catchment_poly = gpd.read_file(catchment_poly)
                    elif isinstance(catchment_poly, gpd.GeoDataFrame):
                        pass
                    elif isinstance(catchment_poly, None):
                        pass
                    else:
                        raise TypeError("Pass geopandas dataset or filepath for catchment polygons")

                    fossid = huc['properties']['fossid']
                    hid = catchment_poly.HydroID.astype("string")
                    catchments = catchment_poly.loc[hid.str.startswith(fossid)]

                    rem_array, window_transform = mask(rem, catchments['geometry'], crop=True, indexes=1)
                    catchments_array, _ = mask(catchments, catchments['geometry'], crop=True, indexes=1)
                elif mask_type is None:
                    pass
                else:
                    print("invalid mask type. Options are 'huc' or 'filter'")
            except ValueError as ve:  # shape doesn't overlap raster
                print(f"Value Error in __make_windows_generator [{huc}]: {ve}")
                continue  # skip to next HUC

            hucCode = huc['properties'][hucColName]

            yield {
                "rem_array": rem_array,
                "catchments_array": catchments_array,
                "depth_rst": depth_rst,
                "inundation_rst": inundation_rst,
                "hucCode": hucCode,
                "catchmentStagesDict": catchmentStagesDict,
                "depths": depths,
                "inundation_raster": inundation_raster,
                "quiet": quiet,
                "window": None,
                "inundation_nodata": inundation_nodata,
                "min_value": min_value,
            }
    else:
        hucCode = None

        if windowed is True:
            for ij, window in rem.block_windows():
                yield {
                    "rem_array": rem.read(1, window=window),
                    "catchments_array": catchments.read(1, window=window),
                    "depth_rst": depth_rst,
                    "inundation_rst": inundation_rst,
                    "hucCode": hucCode,
                    "catchmentStagesDict": catchmentStagesDict,
                    "depths": depths,
                    "inundation_raster": inundation_raster,
                    "quiet": quiet,
                    "window": window,
                    "inundation_nodata": inundation_nodata,
                    "min_value": min_value,
                }
        else:
            yield {
                "rem_array": rem.read(1),
                "catchments_array": catchments.read(1),
                "depth_rst": depth_rst,
                "inundation_rst": inundation_rst,
                "hucCode": hucCode,
                "catchmentStagesDict": catchmentStagesDict,
                "depths": depths,
                "inundation_raster": inundation_raster,
                "quiet": quiet,
                "window": None,
                "inundation_nodata": inundation_nodata,
                "min_value": min_value,
            }


def __append_huc_code_to_file_name(fileName: str, hucCode: str) -> str:
    """
    Append huc code to a file name

    Parameters
    ----------
    fileName : str
        Name of the file
    hucCode : str
        HUC Code

    Returns
    -------
    str
        Filename with huc appended to the end
    """
    if hucCode is None:
        return fileName

    base_file_path, extension = splitext(fileName)

    return "{}_{}{}".format(base_file_path, hucCode, extension)


def __subset_hydroTable_to_forecast(
    hydroTable: Union[str, pd.DataFrame],
    forecast: Union[str, pd.DataFrame],
    subset_hucs=None,
    process_int16=True,
    precalb_option: bool = False,
) -> tuple[tuple, list[str]]:
    """
    Subset hydrotable with forecast

    Parameters
    ----------
    hydroTable: Union[str, pd.DataFrame]
        Filepath for the forecast file
    forecast: Union[str, pd.DataFrame]
        Whether to rename the headers in the forecast file
    subset_hucs: Union[str, list]
        List to subset the hydrotable
    process_int16: bool, default = True
        Whether to process inundation with int16 datatype

    Returns
    -------
    Tuple[tuple, List[str]]
        catchment stages dictionary and list of hucs

    """
    # func_name = sys._getframe(0).f_code.co_name
    # print(f"+++++++++++++++++ inside inundation.py/{func_name} - ")

    if isinstance(hydroTable, str):
        # print(f"hydrotable name is {hydroTable}")

        htable_req_cols = [
            'HUC',
            'feature_id',
            'HydroID',
            'stage',
            'precalb_discharge_cms',
            'discharge_cms',
            'LakeID',
        ]
        file_ext = hydroTable.split('.')[-1]
        if file_ext == 'csv':
            hydroTable = pd.read_csv(
                hydroTable,
                dtype={
                    'HUC': str,
                    'feature_id': str,
                    'HydroID': str,
                    'stage': float,
                    'precalb_discharge_cms': float,
                    'discharge_cms': float,
                    'LakeID': int,
                    'last_updated': object,
                    'submitter': object,
                    'obs_source': object,
                },
                usecols=htable_req_cols
            )
        elif file_ext == "feather":
            hydroTable = pd.read_feather(hydroTable, columns=htable_req_cols)
        # huc_error = hydroTable.HUC.unique()
        hydroTable = hydroTable.set_index(['HUC', 'feature_id', 'HydroID'])

    elif isinstance(hydroTable, pd.DataFrame):
        pass  # consider checking for correct dtypes, indices, and columns
    else:
        raise TypeError("Pass path to hydro-table csv or Pandas DataFrame")

    # print(f"len of hydrotable in subset_hydro is {len(hydroTable)}")

    # Dec 2026: In previous sets, the lake ID appears to have been an error and always had the value
    # of the feature. In the new one.. it is now -999 (switched)
    # hydroTable = hydroTable[
    #     hydroTable["LakeID"] == -999
    # ]  # Subset hydroTable to include only non-lake catchments.

    hydroTable = hydroTable[
        hydroTable["LakeID"] != -999
    ]  # Subset hydroTable to include only non-lake catchments.


    # print(f"len of hydrotable in subset_hydro after subset is {len(hydroTable)}")

    # raises error if hydroTable is empty due to all segments being lakes
    if hydroTable.empty:
        raise hydroTableHasOnlyLakes("All stream segments in HUC are within lake boundaries.")

    if isinstance(forecast, str):
        try:
            forecast = pd.read_csv(forecast, dtype={'feature_id': str, 'discharge': float})
            forecast = forecast.set_index('feature_id')
        except UnicodeDecodeError:
            print(f"UnicodeDecodeError [{forecast}]")
            forecast = read_nwm_forecast_file(forecast)

    elif isinstance(forecast, pd.DataFrame):
        pass  # consider checking for dtypes, indices, and columns
    else:
        raise TypeError("Pass path to forecast file csv or Pandas DataFrame")

    if not hydroTable.empty:
        if isinstance(forecast, str):
            forecast = pd.read_csv(forecast, dtype={'feature_id': str, 'discharge': float})
            forecast = forecast.set_index('feature_id')
        elif isinstance(forecast, pd.DataFrame):
            pass  # consider checking for dtypes, indices, and columns
        else:
            raise TypeError("Pass path to forecast file csv or Pandas DataFrame")

        # susbset hucs if passed
        if subset_hucs is not None:
            if isinstance(subset_hucs, list):
                if len(subset_hucs) == 1:
                    try:
                        with open(subset_hucs[0]) as fh:
                            subset_hucs = fh.read().splitlines()
                    except FileNotFoundError:
                        print(f"FileNotFoundError (if isinstance(subset_hucs, list)) [{subset_hucs[0]}]")
                        pass
            elif isinstance(subset_hucs, str):
                try:
                    with open(subset_hucs) as fh:
                        subset_hucs = fh.read().splitlines()
                except FileNotFoundError:
                    print(f"FileNotFoundError (elif isinstance(subset_hucs, str)) [{subset_hucs}]")
                    subset_hucs = [subset_hucs]

            mask = hydroTable.index.get_level_values("HUC").str.startswith(tuple(subset_hucs))
            hydroTable = hydroTable.loc[mask]

    # join tables
   
    try:
        # TODO: Dec 2026: fix this process of a "if", then a try/except, then an "else"

        # print("hydroTable schema before the join is")
        # print(hydroTable.info())

        hydroTable = hydroTable.join(forecast, on=['feature_id'], how='inner')

        # print("hydroTable schema after the join is")
        # print(hydroTable.info())

    except AttributeError:
        raise NoForecastFound("No forecast value found for the passed feature_ids in the Hydro-Table")

    else:
        # TODO: Dec 2026: fix this process of a "if", then a try/except, then an "else"

        hid_groups = hydroTable.groupby(level='HydroID')

        # initialize arrays for dictionary mapping
        if process_int16:
            catchmentStages_keys = np.empty(hid_groups.ngroups, dtype='int16')
            catchmentStages_vals = np.empty(hid_groups.ngroups, dtype='int16')
        else:
            catchmentStages_keys = np.empty(hid_groups.ngroups, dtype='int32')
            catchmentStages_vals = np.empty(hid_groups.ngroups, dtype='float32')

        # interpolate stages
        for i, (hid, sub_table) in enumerate(hydroTable.groupby(level='HydroID')):
            if precalb_option:
                interpolated_stage = np.interp(
                    sub_table.loc[:, 'discharge'].unique(),
                    sub_table.loc[:, 'precalb_discharge_cms'],
                    sub_table.loc[:, 'stage'],
                )
            else:
                interpolated_stage = np.interp(
                    sub_table.loc[:, 'discharge'].unique(),
                    sub_table.loc[:, 'discharge_cms'],
                    sub_table.loc[:, 'stage'],
                )

            # add this interpolated stage to catchment stages dict
            h = interpolated_stage[0]

            if process_int16:
                catchmentStages_keys[i] = np.int16(str(hid)[4:])
                catchmentStages_vals[i] = np.int16(round(h * 1000))
            else:
                catchmentStages_keys[i] = np.int32(hid)
                catchmentStages_vals[i] = np.float32(h)

        # huc set
        hucSet = hydroTable.index.get_level_values('HUC').unique().astype('string').to_list()

        # sort catchmentStages for efficient lookup
        sort_idx = np.argsort(catchmentStages_keys)
        catchmentStages_keys = catchmentStages_keys[sort_idx]
        catchmentStages_vals = catchmentStages_vals[sort_idx]

        return (catchmentStages_keys, catchmentStages_vals), hucSet


def read_nwm_forecast_file(forecast_file, rename_headers: Optional[bool] = True) -> pd.DataFrame:
    """
    Reads NWM netcdf comp files and converts to forecast data frame

    Parameters
    ----------
    forecast_file: str
        Filepath for the forecast file
    rename_headers: Optional[bool], default = True
        Whether to rename the headers in the forecast file

    Returns
    -------
    pd.DataFrame
        Forecast DataFrame

    """

    flows_nc = xr.open_dataset(forecast_file, decode_cf='feature_id', engine='netcdf4')

    flows_df = flows_nc.to_dataframe()
    flows_df = flows_df.reset_index()

    flows_df = flows_df[['streamflow', 'feature_id']]

    if rename_headers:
        flows_df = flows_df.rename(columns={"streamflow": "discharge"})

    convert_dict = {'feature_id': str, 'discharge': float}
    flows_df = flows_df.astype(convert_dict)

    flows_df = flows_df.set_index('feature_id', drop=True)

    flows_df = flows_df.dropna()

    return flows_df


def create_src_subset_csv(hydro_table: str, catchmentStagesDict: dict, src_table: str):
    """
    Create a subset synthetic rating curve table

    Parameters
    ----------
    hydro_table: str
        Filepath for synthetic rating curve
    catchmentStagesDict: dict
        Catchment stages mapping
    src_table: str
        Output filepath for subset synthetic rating curve

    """
    # Stops the new Pandas4Warning: Constructing a DataFrame from a list of sequences
    # with mismatched lengths is deprecated
    # src_df = pd.DataFrame.from_dict(catchmentStagesDict, orient='index')

    # Retest this new merge conflict. 
#     src_df = pd.DataFrame({'HydroID': catchmentStagesDict[0], 'stage_inund': catchmentStagesDict[1]})    

    max_len = max((len(v) for v in catchmentStagesDict.values()), default=0)
    padded_dict = {k: list(v) + [np.nan] * (max_len - len(v)) for k, v in catchmentStagesDict.items()}
    src_df = pd.DataFrame.from_dict(padded_dict, orient='index')

    src_df = src_df.reset_index()
    src_df.columns = ['HydroID', 'stage_inund']

    htable_req_cols = ['HUC', 'feature_id', 'HydroID', 'stage', 'discharge_cms', 'LakeID']
    df_htable = pd.read_csv(
        hydro_table,
        dtype={
            'HydroID': int,
            'HUC': object,
            'branch_id': int,
            'last_updated': object,
            'submitter': object,
            'obs_source': object,
        },
        usecols=htable_req_cols
    )
    df_htable = df_htable.merge(src_df, how='left', on='HydroID')
    df_htable['find_match'] = (df_htable['stage'] - df_htable['stage_inund']).abs()
    df_htable = df_htable.loc[df_htable.groupby('HydroID')['find_match'].idxmin()].reset_index(drop=True)
    df_htable.to_csv(src_table, index=False)


if __name__ == '__main__':
    # parse arguments
    parser = argparse.ArgumentParser(
        description='Rapid inundation mapping for FOSS FIM. Operates in single-HUC and batch modes.'
    )
    parser.add_argument(
        '-r', '--rem', help='REM raster at job level or mosaic vrt. Must match catchments CRS.', required=True
    )
    parser.add_argument(
        '-c',
        '--catchments',
        help='Catchments raster at job level or mosaic VRT. Must match rem CRS.',
        required=True,
    )
    parser.add_argument('-b', '--catchment-poly', help='catchment_vector', required=True)
    parser.add_argument('-t', '--hydro-table', help='Hydro-table in csv file format', required=True)
    parser.add_argument('-f', '--forecast', help='Forecast discharges in CMS as CSV file', required=True)
    parser.add_argument(
        '-u',
        '--hucs',
        help='Batch mode only: HUCs file to process at. Must match CRS of input rasters',
        required=False,
        default=None,
    )
    parser.add_argument(
        '-l',
        '--hucs-layerName',
        help='Batch mode only. Layer name in HUCs file to use',
        required=False,
        default=None,
    )
    parser.add_argument(
        '-j',
        '--num-workers',
        help='Batch mode only. Number of concurrent processes',
        required=False,
        default=1,
        type=int,
    )
    parser.add_argument(
        '-s',
        '--subset-hucs',
        help="""Batch mode only. HUC code,
            series of HUC codes (no quotes required), or line delimited of HUCs to run within
            the hucs file that is passed""",
        required=False,
        default=None,
        nargs='+',
    )
    parser.add_argument(
        '-m',
        '--mask-type',
        help='Specify huc (FIM < 3) or filter (FIM >= 3) masking method',
        required=False,
        default="huc",
    )
    parser.add_argument(
        '-a',
        '--aggregate',
        help="""Batch mode only. Aggregate outputs to VRT files.
                        Currently, raises warning and sets to false if used.""",
        required=False,
        action='store_true',
    )
    parser.add_argument(
        '-i',
        '--inundation-raster',
        help="""Inundation Raster output. Only writes if designated.
                        Appends HUC code in batch mode.""",
        required=False,
        default=None,
    )
    parser.add_argument(
        '-p',
        '--inundation-polygon',
        help="""Inundation polygon output. Only writes if designated.
                        Appends HUC code in batch mode.""",
        required=False,
        default=None,
    )
    parser.add_argument(
        '-d',
        '--depths',
        help="""Depths raster output. Only writes if designated.
                        Appends HUC code in batch mode.""",
        required=False,
        default=None,
    )
    parser.add_argument(
        '-n',
        '--src-table',
        help="""Output table with the SRC lookup/interpolation.
                        Only writes if designated. Appends HUC code in batch mode.""",
        required=False,
        default=None,
    )
    parser.add_argument(
        '-q', '--quiet', help='Quiet terminal output', required=False, default=False, action='store_true'
    )

    # extract to dictionary
    args = vars(parser.parse_args())
    # feature_id = 5253867
