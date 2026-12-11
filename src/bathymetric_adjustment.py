#!/usr/bin/env python3

import datetime as dt
import os
import re
import sys
import traceback
from argparse import ArgumentParser

# from concurrent.futures import ProcessPoolExecutor, as_completed
from os.path import join

import geopandas as gpd
import pandas as pd


#################################
# TODO: July 4, 2026:  In the event of an exception, the log file will not exist
# and its details as well.
# This needs a try/except with printing to log and at least a one liner
# saying including the word "exception or error", which can be picked up automatically
# by the rollup to fim_process_huc.sh or process_rerun_calibration_huc.sh
################################


# -------------------------------------------------------
# Function to use RFC Bathymetry where available over eHydro Data
def ohrfc_bathy_precedence(group):
    """Select the first OHRFC survey or average the available survey geometry."""
    if len(group) == 1:
        survey = group.iloc[0].copy()
    else:
        ohrfc_source = 'OHRFC provided bathymetry, compiled from USACE data'
        is_ohrfc = group['Bathymetry_source'].eq(ohrfc_source)
        if is_ohrfc.any():
            survey = group.iloc[is_ohrfc.argmax()].copy()
        else:
            survey = group.iloc[0].copy()
            for column in ('missing_xs_area_m2', 'missing_wet_perimeter_m'):
                survey[column] = group[column].mean()

    survey['feature_id'] = group.name
    return survey


# -------------------------------------------------------
# Adjusting synthetic rating curves using 'USACE eHydro' bathymetry data
def correct_rating_for_ehydro_bathymetry(huc_dir, huc, bathy_file_ehydro):
    """Function for correcting synthetic rating curves. It will correct each branch's
    SRCs in serial based on the feature_ids in the input eHydro bathy_file.

        Parameters
        ----------
        huc_dir : str
            Directory path for a HUC run.
        huc : str
            HUC-8 string.
        bathy_file_ehydro : str
            Path to eHydro bathymetric adjustment geopackage, e.g.
            "/data/inputs/bathymetry/bathymetry_adjustment_data.gpkg".
        verbose : bool
            Verbose printing.

        Returns
        ----------
        log_text : str

    """

    log_text = f'Calculating eHydro bathymetry adjustment: {huc}\n'

    # Load wbd and use it as a mask to pull the bathymetry data
    # fim_huc_dir = join(fim_dir, huc)
    wbd8_clp = gpd.read_file(join(huc_dir, 'wbd8_clp.gpkg'), engine="pyogrio", use_arrow=True)
    bathy_data = gpd.read_file(bathy_file_ehydro, mask=wbd8_clp, engine="fiona")
    offset_columns = ['missing_xs_area_m2', 'missing_wet_perimeter_m']
    survey_columns = [*offset_columns, 'Bathymetry_source']
    bathy_lookup = bathy_data.rename(columns={'ID': 'feature_id'})[['feature_id', *survey_columns]].copy()
    bathy_lookup = bathy_lookup.dropna(subset=['feature_id'])
    bathy_lookup[offset_columns] = bathy_lookup[offset_columns].apply(pd.to_numeric, errors='coerce')
    no_geometry = bathy_lookup[offset_columns].isna().all(axis=1)
    empty_surveys = pd.MultiIndex.from_frame(
        bathy_lookup.loc[no_geometry, ['feature_id', 'Bathymetry_source']].dropna().drop_duplicates()
    )
    bathy_lookup = bathy_lookup.loc[~no_geometry]

    # If there's more than one survey for a single feature_id in the bathy data:
    # take the ohrfc value first, then the mean of all available ehydro values.
    duplicate_ids = bathy_lookup['feature_id'].duplicated(keep=False)
    if duplicate_ids.any():
        single_surveys = bathy_lookup.loc[~duplicate_ids]
        reconciled_bathy_data = (
            bathy_lookup.loc[duplicate_ids]
            .groupby('feature_id', sort=False)[survey_columns]
            .apply(ohrfc_bathy_precedence)
        )
        bathy_lookup = pd.concat([single_surveys, reconciled_bathy_data], ignore_index=True)
    bathy_lookup = bathy_lookup.set_index('feature_id')
    # A numeric survey takes precedence over AI even if its provenance label is unavailable.
    bathy_lookup['Bathymetry_source'] = bathy_lookup['Bathymetry_source'].fillna('Survey bathymetry')

    # Get src_full from each branch
    src_all_branches = []
    branches = os.listdir(join(huc_dir, 'branches'))
    for branch in branches:
        src_full = join(huc_dir, 'branches', str(branch), f'src_full_crosswalked_{branch}.csv')
        if os.path.isfile(src_full):
            src_all_branches.append(src_full)

    # Update src parameters with bathymetric data
    for src in src_all_branches:
        src_df = pd.read_csv(src, low_memory=False, float_precision='round_trip')
        branch = re.search(r'branches/(\d{10}|0)/', src).group()[9:-1]
        log_text += f'  Branch: {branch}\n'

        surveys = src_df[['feature_id']].join(bathy_lookup, on='feature_id', validate='many_to_one')
        has_survey = surveys[offset_columns].notna().any(axis=1)
        if not has_survey.any():
            log_text += '    No usable eHydro or OHRFC surveys for this branch\n'

        if 'Bathymetry_source' in src_df:
            source = src_df['Bathymetry_source'].astype(object)
        else:
            source = pd.Series(index=src_df.index, dtype=object)
        previous = src_df.reindex(columns=offset_columns).fillna(0.0)
        unapplied = source.isna() | source.isin(['No Bathymetry Applied', '0', 0])
        previous.loc[unapplied] = 0.0

        # Older runs labeled all-null survey records as measured and saved both offsets as zero.
        if not empty_surveys.empty:
            survey_keys = pd.MultiIndex.from_arrays([src_df['feature_id'], source])
            source = source.mask(survey_keys.isin(empty_surveys) & previous.eq(0).all(axis=1))

        offsets = previous.where(~has_survey, surveys[offset_columns].fillna(0.0), axis=0)
        src_df[offset_columns] = offsets
        src_df['Bathymetry_source'] = source.where(~has_survey, surveys['Bathymetry_source'])
        delta = offsets - previous
        _apply_bathymetry_delta(src_df, delta['missing_xs_area_m2'], delta['missing_wet_perimeter_m'])

        # Write src back to file
        # src_df = src_df.drop_duplicates(subset=['HydroID', 'Stage'], keep='first').reset_index(drop=True)
        src_df.to_csv(src, index=False)

    return log_text


def _apply_bathymetry_delta(src_df, area_delta, perimeter_delta):
    """Update the hydraulics only where the applied bathymetry changes."""
    changed = area_delta.ne(0) | perimeter_delta.ne(0)
    if changed.any():
        area_delta = area_delta.loc[changed]
        perimeter_delta = perimeter_delta.loc[changed]
        length_m = src_df.loc[changed, 'LENGTHKM'] * 1000
        wet_area = src_df.loc[changed, 'WetArea (m2)'] + area_delta
        wetted_perimeter = src_df.loc[changed, 'WettedPerimeter (m)'] + perimeter_delta
        radius = (wet_area / wetted_perimeter).fillna(0)
        discharge = wet_area * radius ** (2.0 / 3) * src_df.loc[changed, 'SLOPE'] ** 0.5
        updates = {
            'Volume (m3)': src_df.loc[changed, 'Volume (m3)'] + area_delta * length_m,
            'BedArea (m2)': src_df.loc[changed, 'BedArea (m2)'] + perimeter_delta * length_m,
            'WetArea (m2)': wet_area,
            'WettedPerimeter (m)': wetted_perimeter,
            'HydraulicRadius (m)': radius,
            'Discharge (m3s-1)': discharge / src_df.loc[changed, 'ManningN'],
        }
        for column, values in updates.items():
            src_df[column] = src_df[column].mask(changed, values)

    # Force zero stage to have zero discharge and zero-cell rows to have zero geometry.
    src_df.loc[src_df['Stage'] == 0, 'Discharge (m3s-1)'] = 0
    src_df.loc[
        src_df['Number of Cells'] == 0,
        [
            'Discharge (m3s-1)',
            'BedArea (m2)',
            'Volume (m3)',
            'WettedPerimeter (m)',
            'WetArea (m2)',
            'HydraulicRadius (m)',
        ],
    ] = 0
    adjusted_discharge_col = 'Discharge (m3s-1)_bathymetryAdjusted'
    src_df[adjusted_discharge_col] = src_df['Discharge (m3s-1)']
    source = src_df.pop('Bathymetry_source')
    src_df.insert(src_df.columns.get_loc(adjusted_discharge_col) + 1, 'Bathymetry_source', source)


def calculate_v2_bathymetry(ml_bathy_data_df):
    """Add area and perimeter at bankfull to the V2 data, leaving zero-width rows unfilled."""
    from numpy import hypot
    from scipy.special import roots_sh_legendre

    tw_bf_m = ml_bathy_data_df['tw_bf_m'].where(ml_bathy_data_df['tw_bf_m'] > 0)
    y_bf_m = ml_bathy_data_df['y_bf_m']
    r_bf = ml_bathy_data_df['r_bf']
    missing_xs_area_m2 = tw_bf_m * y_bf_m * r_bf / (r_bf + 1)

    # Integrate the extra bed length on both sides of the power-law channel.
    # Per metre of rise, the extra length is bed_slope / (hypot(1, bed_slope) + 1).
    bank_slope = 2 * y_bf_m * r_bf / tw_bf_m
    points, weights = roots_sh_legendre(32)
    extra_bed_length_m = 0.0
    for depth_fraction, weight in zip(points**2, 2 * points * weights):
        bed_slope = bank_slope * depth_fraction ** (1 - 1 / r_bf)
        extra_bed_length_m += weight * 2 * y_bf_m * bed_slope / (hypot(1, bed_slope) + 1)

    owp_inchan_channel_perimeter = tw_bf_m + extra_bed_length_m
    ml_bathy_data_df['missing_xs_area_m2'] = missing_xs_area_m2
    ml_bathy_data_df['owp_inchan_channel_perimeter'] = owp_inchan_channel_perimeter
    ml_bathy_data_df['missing_wet_perimeter_m'] = owp_inchan_channel_perimeter - tw_bf_m
    return ml_bathy_data_df


# -------------------------------------------------------
# Adjusting synthetic rating curves using 'AI-based' bathymetry data
def correct_rating_for_ai_bathymetry(huc_dir, huc, strm_order, bathy_file_aibased):
    """
    Function for correcting synthetic rating curves. It will correct each branch's
    SRCs in serial based on the feature_ids in the input AI-based bathy_file.

        Parameters
        ----------
        huc_dir : str
            Directory path for a HUC run.
        huc : str
            HUC-8 string.
        strm_order : int
            stream order on or higher for which you want to apply AI-based bathymetry data.
            default = 4
        bathy_file_aibased : str
            Path to AI-based bathymetric adjustment file, e.g.
            "/data/inputs/bathymetry/ml_outputs_v1.01.parquet".
        verbose : bool
            Verbose printing.

        Returns
        ----------
        log_text : str

    """
    log_text = f'Calculating AI-based bathymetry adjustment: {huc}\n'
    print(f'Calculating AI-based bathymetry adjustment: {huc}')

    # Load AI-based bathymetry data
    ml_bathy_data_df = pd.read_parquet(
        bathy_file_aibased,
        engine='pyarrow',
        columns=['hf_id', 'owp_tw_inchan', 'owp_inchan_channel_area', 'owp_inchan_channel_perimeter'],
    )

    # fim_huc_dir = join(fim_dir, huc)

    path_nwm_streams = join(huc_dir, "nwm_subset_streams.gpkg")
    nwm_stream = gpd.read_file(path_nwm_streams)

    wbd8 = gpd.read_file(join(huc_dir, 'wbd.gpkg'), engine="pyogrio", use_arrow=True)
    nwm_stream_clp = nwm_stream.clip(wbd8)

    ml_bathy_data_df = ml_bathy_data_df.merge(
        nwm_stream_clp[['ID', 'order_']], left_on='hf_id', right_on='ID'
    )
    aib_bathy_data_df = ml_bathy_data_df.drop(columns=['ID'])

    aib_bathy_data_df = aib_bathy_data_df.rename(columns={'hf_id': 'feature_id'})
    aib_bathy_data_df = aib_bathy_data_df.rename(columns={'owp_inchan_channel_area': 'missing_xs_area_m2'})

    # Calculating missing_wet_perimeter_m and adding it to aib_bathy_data_gdf
    missing_wet_perimeter_m = (
        aib_bathy_data_df['owp_inchan_channel_perimeter'] - aib_bathy_data_df['owp_tw_inchan']
    )
    aib_bathy_data_df['missing_wet_perimeter_m'] = missing_wet_perimeter_m
    aib_bathy_data_df['Bathymetry_source'] = "AI_Based"

    # Excluding streams with order lower than desired order (default = 4)
    # Assign 0 to numeric columns
    aib_bathy_data_df.loc[
        aib_bathy_data_df["order_"] < strm_order, ["missing_xs_area_m2", "missing_wet_perimeter_m"]
    ] = 0

    # Assign a string to the string column
    aib_bathy_data_df.loc[aib_bathy_data_df["order_"] < strm_order, "Bathymetry_source"] = (
        "No Bathymetry Applied"
    )

    offset_columns = ['missing_xs_area_m2', 'missing_wet_perimeter_m']
    aib_df = aib_bathy_data_df[['feature_id', *offset_columns, 'Bathymetry_source']]
    aib_df = aib_df.drop_duplicates(subset=['feature_id'], keep='first').set_index('feature_id')
    print(f'Adjusting SRCs with EHydro and OHRFC Bathymetry Data: {huc}')

    # Get src_full from each branch
    src_all_branches_path = []
    branches = os.listdir(join(huc_dir, 'branches'))
    for branch in branches:
        src_full = join(huc_dir, 'branches', str(branch), f'src_full_crosswalked_{branch}.csv')
        if os.path.isfile(src_full):
            src_all_branches_path.append(src_full)

    # Update src parameters with bathymetric data
    for src in src_all_branches_path:
        src_df = pd.read_csv(src, low_memory=False, float_precision='round_trip')
        # print(src_df.loc[~src_df['Bathymetry_source'].isna()]['Bathymetry_source'])

        src_name = os.path.basename(src)
        branch = src_name.split(".")[0].split("_")[-1]
        log_text += f'  Branch: {branch}\n'

        predictions = src_df[['feature_id']].join(aib_df, on='feature_id', validate='many_to_one')
        if 'Bathymetry_source' in src_df:
            source = src_df['Bathymetry_source'].astype(object)
        else:
            source = pd.Series(index=src_df.index, dtype=object)
        previous = src_df.reindex(columns=offset_columns)
        unapplied = source.isna() | source.isin(['No Bathymetry Applied', '0', 0])
        eligible = unapplied | source.eq('AI_Based') | previous.isna().all(axis=1)
        use_ai = eligible & predictions['Bathymetry_source'].notna()
        previous = previous.fillna(0.0)
        previous.loc[unapplied] = 0.0

        offsets = previous.where(~use_ai, predictions[offset_columns].fillna(0.0), axis=0)
        src_df[offset_columns] = offsets
        src_df['Bathymetry_source'] = source.where(~use_ai, predictions['Bathymetry_source'])
        delta = offsets - previous
        _apply_bathymetry_delta(src_df, delta['missing_xs_area_m2'], delta['missing_wet_perimeter_m'])

        # Write src back to file
        src_df = src_df.drop_duplicates(subset=['HydroID', 'Stage'], keep='first').reset_index(drop=True)
        src_df.to_csv(src, index=False)

    return log_text


# --------------------------------------------------------
# Apply src_adjustment_for_bathymetry
def apply_src_adjustment_for_bathymetry(
    huc_dir, huc, strm_order, bathy_file_ehydro, bathy_file_aibased, ai_toggle, verbose, log_file_path
):
    """
    Function for applying both eHydro & AI-based bathymetry adjustment to synthetic rating curves.

    Note: Any failure in here will be logged when it can be but will not abort the Multi-Proc

        Parameters
        ----------
        Please refer to correct_rating_for_ehydro_bathymetry and
        correct_rating_for_ai_based_bathymetry functions parameters.

        Returns
        ----------
        log_text : str
    """

    def append_stage_log(log_text):
        try:
            with open(log_file_path, "a", encoding="utf-8") as log_file:
                log_file.write(log_text + '\n')
        except OSError as exc:
            print(f"Error trying to write to the log file of {log_file_path}: {exc}")

    log_text = ""
    try:
        if os.path.exists(bathy_file_ehydro):
            msg = f"Correcting rating curve for ehydro bathy for huc : {huc}"
            log_text += msg + '\n'
            print(msg)
            log_text += correct_rating_for_ehydro_bathymetry(huc_dir, huc, bathy_file_ehydro)
        else:
            log_text = f'Bathymetry file does not exist for huc: {huc}'
            print(log_text)

    # except Exception as ex:
    except Exception:
        # this goes back to calibrate_rating_curve.sh which rolls up to its parent "tee"
        # Then it can be scanned in the error system based on solely the "tee" file
        err_msg = f"An error has occurred while processing ehydro bathy for huc {huc}"
        log_text += f"{err_msg} \n"
        log_text += traceback.format_exc()

        # this goes back to calibrate_rating_curve.sh which rolls up to its parent "tee"
        # Then it can be scanned in the error system based on solely the "tee" file
        print(err_msg)
        print(f"Details: {traceback.format_exc()}")

    append_stage_log(log_text)

    if ai_toggle == 1:
        log_text = ""
        try:
            if os.path.exists(bathy_file_aibased):
                msg = f"Correcting rating curve for AI-based bathy for huc : {huc}"
                log_text += msg + '\n'
                print(msg)

                log_text += correct_rating_for_ai_bathymetry(
                    huc_dir, huc, strm_order, bathy_file_aibased
                )  # , ai_toggle
            else:
                log_text = f'AI-based bathymetry file does not exist for huc : {huc}'
                print(log_text)

        # except Exception as ex:
        except Exception:
            # this goes back to calibrate_rating_curve.sh which rolls up to its parent "tee"
            # Then it can be scanned in the error system based on solely the "tee" file
            err_msg = f"An error has occurred while processing AI-based bathy for huc {huc}"
            log_text += f"{err_msg} \n"
            log_text += traceback.format_exc()

            # this goes back to calibrate_rating_curve.sh which rolls up to its parent "tee"
            # Then it can be scanned in the error system based on solely the "tee" file
            print(err_msg)
            print(traceback.format_exc())

            # re raise ex  ? # TODO: Do we want to stop processing the huc if we get an error here?
            # If yes, we need to raise ex, make sure to write your log_text if you need to.

        append_stage_log(log_text)


# -------------------------------------------------------
def process_bathy_adjustment(
    huc_dir, strm_order, bathy_file_ehydro, bathy_file_aibased, output_suffix, ai_toggle, verbose
):
    """Function for correcting synthetic rating curves. It will correct each branch's
    SRCs in serial based on the feature_ids in the input bathy_file.

        Parameters
        ----------
        huc_dir : str
            Directory path for a HUC run output.
        strm_order : int
            stream order on or higher for which you want to apply AI-based bathymetry data.
            default = 4
        bathy_file_eHydro : str
            Path to eHydro bathymetric adjustment geopackage, e.g.
            "/data/inputs/bathymetry/bathymetry_adjustment_data.gpkg".
        bathy_file_aibased : str
            Path to AI-based bathymetric adjustment file, e.g.
            "/data/inputs/bathymetry/ml_outputs_v1.01.parquet".
        wbd_buffer : int
            Distance in meters to buffer wbd dataset when searching for relevant HUCs.
        wbd : str
            Path to wbd input data, e.g.
            "/data/inputs/wbd/WBD_National_EPSG_5070_WBDHU8_clip_dem_domain.gpkg".
        output_suffix : str
            Output filename suffix.
        verbose : bool
            Verbose printing.

    """
    # Set up log file
    log_dir = os.path.join(huc_dir, "logs", "src_calibrations")
    print("Log file output here: " + str(log_dir))
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)

    log_file_path = os.path.join(log_dir, 'bathymetric_adjustment' + output_suffix + '.log')

    print(f'Writing progress to log file here: {log_file_path}')
    ## Create a time var to log run time
    begin_time = dt.datetime.now(dt.timezone.utc)

    ## Initiate log file
    with open(log_file_path, "w") as log_file:
        log_file.write('START TIME: ' + str(begin_time) + '\n')
        log_file.write('#########################################################\n\n')

    # Let log_text build up starting here until the bottom.
    log_text = ""
    # Exit program if the bathymetric data doesn't exist
    if ai_toggle == 1:
        if not all([os.path.exists(bathy_file_ehydro), os.path.exists(bathy_file_aibased)]):
            statement = f'The input bathymetry files {bathy_file_ehydro} and {bathy_file_aibased} do not exist. Exiting...'
            with open(log_file_path, "w") as log_file:
                log_file.write(statement)
            print(statement)
            sys.exit(0)
    else:
        if not os.path.exists(bathy_file_ehydro):
            statement = f'The input bathymetry file {bathy_file_ehydro} does not exist. Exiting...'
            with open(log_file_path, "w") as log_file:
                log_file.write(statement)
            print(statement)
            sys.exit(0)

    if ai_toggle == 1:
        msg = f"AI-Based bathymetry data is applied on streams with order {strm_order} or higher\n"
        log_text += msg
        print(msg, flush=True)

    # get hucnumber
    huc = os.path.basename(os.path.normpath(huc_dir))

    apply_src_adjustment_for_bathymetry(
        huc_dir, huc, strm_order, bathy_file_ehydro, bathy_file_aibased, ai_toggle, verbose, log_file_path
    )

    ## Record run time and close log file
    end_time = dt.datetime.now(dt.timezone.utc)
    log_text += 'END TIME: ' + str(end_time) + '\n'
    tot_run_time = end_time - begin_time
    log_text += 'TOTAL RUN TIME: ' + str(tot_run_time).split('.')[0]
    log_file.close()


if __name__ == '__main__':

    """
    Parameters
    ----------
    fim_dir : str
        Directory path for fim_pipeline output. Log file will be placed in
        fim_dir/logs/bathymetric_adjustment.log.
    strm_order : int
        stream order on or higher for which you want to apply AI-based bathymetry data.
        default = 4
    bathy_file_ehydro : str
        Path to eHydro bathymetric adjustment geopackage, e.g.
        "/data/inputs/bathymetry/bathymetry_adjustment_data.gpkg".
    bathy_file_aibased : str
        Path to AI-based bathymetric adjustment file, e.g.
        "/data/inputs/bathymetry/ml_outputs_v1.01.parquet".
    wbd_buffer : int
        Distance in meters to buffer wbd dataset when searching for relevant HUCs.
    wbd : str
        Path to wbd input data, e.g.
        "/data/inputs/wbd/WBD_National_EPSG_5070_WBDHU8_clip_dem_domain.gpkg".
    output_suffix : str
        Optional. Output filename suffix. Defaults to no suffix.
    verbose : bool
        Optional flag for enabling verbose printing.

    Sample Usage
    ----------
    python3 /foss_fim/src/bathymetric_adjustment.py -fim_dir /outputs/fim_run_dir
        -bathy_eHydro /data/inputs/bathymetry/bathymetric_adjustment_data.gpkg
        -bathy_aibased /data/inputs/bathymetry/ml_outputs_v1.01.parquet
        -buffer 5000 -wbd /data/inputs/wbd/WBD_National_EPSG_5070_WBDHU8_clip_dem_domain.gpkg
    """
    parser = ArgumentParser(description="Bathymetric Adjustment")
    parser.add_argument('-huc_dir', '--huc_dir', help='HUC Directory', required=True, type=str)
    parser.add_argument(
        '-sor',
        '--strm_order',
        help="stream order on or higher for which AI-based bathymetry data is applied",
        default=4,
        required=False,
        type=int,
    )
    parser.add_argument(
        '-bathy_ehydro',
        '--bathy_file_ehydro',
        help="Path to geopackage with preprocessed eHydro bathymetic data",
        required=True,
        type=str,
    )
    parser.add_argument(
        '-bathy_aibased',
        '--bathy_file_aibased',
        help="Path to parquet file with preprocessed AI-based bathymetic data",
        required=True,
        type=str,
    )
    parser.add_argument(
        '-suff',
        '--output-suffix',
        help="Suffix to append to the output log file (e.g. '_global_06_011')",
        default="",
        required=False,
        type=str,
    )
    parser.add_argument(
        '-ait',
        '--ai_toggle',
        help='Toggle to apply ai_based bathymetry, ait = 1',
        required=False,
        default=1,
        type=int,
    )
    parser.add_argument(
        '-vb',
        '--verbose',
        help='OPTIONAL: verbose progress bar',
        required=False,
        default=None,
        action='store_true',
    )

    args = vars(parser.parse_args())

    huc_dir = args['huc_dir']
    strm_order = args['strm_order']
    bathy_file_ehydro = args['bathy_file_ehydro']
    bathy_file_aibased = args['bathy_file_aibased']
    output_suffix = args['output_suffix']
    ai_toggle = args['ai_toggle']
    verbose = bool(args['verbose'])

    process_bathy_adjustment(
        huc_dir, strm_order, bathy_file_ehydro, bathy_file_aibased, output_suffix, ai_toggle, verbose
    )
