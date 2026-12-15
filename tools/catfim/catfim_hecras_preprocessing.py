#!/usr/bin/env python3

import argparse
import logging
import os
import re
import shutil
import subprocess
import traceback
from datetime import date, datetime, timezone

import pandas as pd
from dotenv import load_dotenv

import data.aws.s3_shared_functions as s3_sf
import src.utils.shared_functions as sf
import tools.catfim.catfim_shared_functions as csf
from src.utils.shared_functions import FIM_Helpers as fh


def create_output_folder(output_folder_location):
    '''
    Creates the output folders needed for processing (if needed).

    Creates:
        {output_folder_location}/catfim_hecras_preprocessing/
        {output_folder_location}/catfim_hecras_preprocessing/temp/

    Arguments
    ----------
    output_folder_location : str
        The location where the output folder will be created.

    Returns
    -------
    output_folder : str
        The path to the output folder.
    intermediates_folder : str
        The path to the intermediates folder.
    '''
    mode = 0o777  # allows read, write, and execute for all (rwxrwxrwx)

    # Confirm that the parent dir of the output folder exists
    output_folder_parent_dir = os.path.dirname(output_folder_location)
    if not os.path.isdir(output_folder_parent_dir):
        raise Exception(
            f"Output folder parent dir does not exist, unable to create output folder at {output_folder_location}"
        )

    # Make output folder
    date_formatted = date.today().strftime("%Y%m%d")
    output_folder = os.path.join(output_folder_location, f'catfim_hecras_preprocessing_{date_formatted}')
    os.makedirs(output_folder, exist_ok=True, mode=mode)

    if not os.path.exists(output_folder):
        raise Exception(f'Unable to create output folder at {output_folder_location}')

    # Make intermediates folder
    intermediates_folder = os.path.join(output_folder, 'temp')
    os.makedirs(intermediates_folder, exist_ok=True, mode=mode)

    if not os.path.exists(intermediates_folder):
        raise Exception(f'Unable to create intermediates folder at {intermediates_folder}')

    return output_folder, intermediates_folder


def create_flows_files(threshold_file, nwm_meta_file, intermediates_folder, magnitude_types):
    '''
    Creates flows CSV files for each magnitude type (action, minor, moderate, major, record)
    using the thresholds and metadata.

    Saves the CSVs to the intermediate files path and returns a dictionary with magnitude type
    as key and flows CSV filepath as value.

    Outputs saved in intermediates folder (and deleted at the end of this preprocessing)
        - flows_<magnitude>.csv file for each magnitude.
        - identifiers.csv file.

    Arguments
    ----------
    threshold_file : str
        Filepath to the thresholds pickle file.
    nwm_meta_file : str
        Filepath to the NWM metadata pickle file.
    intermediates_folder : str
        Path to the folder where intermediate files will be saved.
    magnitude_types : list
        List of magnitude types to create flows files for.

    Returns
    -------
    flows_csv_dict : dict
        Dictionary with magnitude type as key and flows CSV filepath as value.
    identifiers_csv_path : str
        Filepath to the identifiers CSV file created during processing.

    '''
    logging.info('')
    logging.info('Begin creating flows files...')

    # Read in the thresholds data and metadata
    thresh_df = pd.read_pickle(threshold_file)
    meta_list = pd.read_pickle(nwm_meta_file)

    # Filter out rows where threshold_type is not "flows"
    thresh_df = thresh_df[thresh_df['threshold_type'] == 'flows']

    # Use pd.melt to pivot the df to long format
    long_thresh_df = pd.melt(
        thresh_df,
        id_vars=['nws_lid'],
        value_vars=['action', 'minor', 'moderate', 'major', 'record'],
        var_name='magnitude_type',
        value_name='magnitude_value',
    )

    # Remove rows where magnitude_value is -1.0 (THRESH_NODATA_VALUE) these are where it was NaN in the database
    long_thresh_df = long_thresh_df[long_thresh_df['magnitude_value'] != csf.THRESH_NODATA_VALUE]

    # Make a df that has the nws_lid and the nwm_feature_id
    identifiers_row_list = []
    for item in meta_list:
        row_dict = {
            'nws_lid': item['identifiers']['nws_lid'],
            'nwm_feature_id': item['identifiers']['nwm_feature_id'],
        }
        identifiers_row_list.append(row_dict)

    # Make the list into a df
    identifiers_df = pd.DataFrame(identifiers_row_list)

    # Save this flows CSV to a folder
    identifiers_csv_path = os.path.join(intermediates_folder, 'identifiers.csv')
    identifiers_df.to_csv(identifiers_csv_path, index=False)

    logging.info(
        f'Created identifiers df with {len(identifiers_df)} rows, saved to {os.path.basename(identifiers_csv_path)}'
    )

    flows_csv_dict = {}

    # For each magnitude, create a flows CSV with the following cols: nwm_feature_id,discharge
    for magnitude in magnitude_types:

        logging.info(f'{magnitude} - Processing flows...')

        # Filter long_thresh_df to just be the magnitude (Colnames: nws_lid, magnitude_type, magnitude_value)
        mag_thresh_df = long_thresh_df[long_thresh_df['magnitude_type'] == magnitude]

        # Add a nwm_feature_id column to the mag thresh df (using the identifiers_df)
        # Colnames: nws_lid, magnitude_type, magnitude_value, nwm_feature_id
        mag_thresh_df = pd.merge(mag_thresh_df, identifiers_df, on='nws_lid', how='left')

        # Make a discharge column (which is the magnitude_value column)
        mag_thresh_df['discharge'] = mag_thresh_df['magnitude_value']

        # Create a table with the following colnames: nwm_feature_id, discharge (formerly magnitude_value)
        mag_flows_df = mag_thresh_df[['nwm_feature_id', 'discharge']].copy().dropna()

        # Save this flows CSV to a folder
        flows_csv_filename = f'flows_{magnitude}.csv'
        flows_csv_filepath = os.path.join(intermediates_folder, flows_csv_filename)

        mag_flows_df.to_csv(flows_csv_filepath, index=False)

        if not os.path.exists(flows_csv_filepath):
            logging.error(
                f'{magnitude} - Failed to save flows file to {os.path.basename(intermediates_folder)}/{flows_csv_filename}'
            )

        else:
            # If save was sucessful, add flows CSV to filepath dictionary
            flows_csv_dict[magnitude] = flows_csv_filepath
            logging.info(
                f'{magnitude} - Saved flows file to {os.path.basename(intermediates_folder)}/{flows_csv_filename}'
            )

    logging.info('Finished creating flow files!')

    return flows_csv_dict, identifiers_csv_path


def __create_runtime_args_file(
    output_folder,
    threshold_file,
    nwm_meta_file,
    ripple_filename,
    lst_models,
    HV_BUCKET_NAME,
    flows2fim_software_path,
    ripple_model_status_path,
    aws_creds_file,
):
    '''
    Create a runtime args environment file to document input parameters (saved as output_folder/runtime_args.env).

    Arguments
    ---------
    output_folder : str
        The folder where the runtime args file will be saved.
    threshold_file : str
        The path to the threshold file.
    nwm_meta_file : str
        The path to the NWM metadata file.
    ripple_filename : str
        The name of the ripple file.
    lst_models : list
        The list of models.
    HV_BUCKET_NAME : str
        The name of the HV S3 bucket.
    flows2fim_software_path : str
        The path to the flows2fim software.
    ripple_model_status_path : str
        The path to the ripple model status file.
    aws_creds_file : str
        The path to the AWS credentials file.
    '''
    args_file_name = "runtime_args.env"
    args_file_path = os.path.join(output_folder, args_file_name)

    if os.path.isfile(args_file_path):
        os.remove(args_file_path)

    # Open the file using standard IO, then write lines to it.
    # All of these will be validated before we get here
    with open(args_file_path, "w") as file:
        file.write(f"THRESHOLD_FILE_PATH=\"{threshold_file}\"\n")
        file.write(f"NWM_METAFILE_PATH=\"{nwm_meta_file}\"\n")
        file.write(f"RIPPLE_FILENAME=\"{ripple_filename}\"\n")
        file.write(f"LST_MODELS={lst_models}\n")
        file.write(f"BUCKET_NAME={HV_BUCKET_NAME}\n")
        file.write(f"FLOWS2FIM_PATH=\"{flows2fim_software_path}\"\n")
        file.write(f"RIPPLE_MODEL_STATUS_PATH=\"{ripple_model_status_path}\"\n")
        file.write(f"AWS_CREDS_FILE=\"{aws_creds_file}\"\n")
    return


def download_ripple_file_from_s3(ripple_filename, collection_id, collection_temp_folder, filename):
    '''
    Download the necessary ripple files from S3.

    Arguments
    ---------
    ripple_filename : str
        The name of the ripple file.
    collection_id : str
        The identifier for the specific model collection.
    collection_temp_folder : str
        The path to the temporary folder for the collection.
    filename : str
        The name of the file to download (e.g., "ripple.gpkg" or "start_reaches.csv").

    Returns
    -------
    target_file_path : str
        The local path to the downloaded file.
    '''

    s3_file_key = f'/fim/ripple/{ripple_filename}/collections/{collection_id}/{filename}'
    target_file_path = os.path.join(collection_temp_folder, filename)

    does_file_exist = s3_sf.download_s3_file(
        S3_CLIENT, HV_BUCKET_NAME, s3_file_key, target_file_path, test_bucket_exists=True
    )
    logging.info(f'File exists at {HV_BUCKET_NAME}/{s3_file_key}: {does_file_exist}')

    return target_file_path


def run_controls(
    magnitude,
    collection_id,
    flows_filename,
    flows2fim_software_path,
    intermediates_folder,
    db_path,
    starts_csv,
):
    '''
    Runs flows2fim controls for a given model and magnitude, using the specified flows file.
    Saves the output CSV to the intermediate files path.

    Arguments
    ----------
    magnitude : str
        The magnitude type (e.g., action, minor, moderate, major, record).
    collection_id : str
        The identifier for the specific model collection.
    flows_filename : str
        The filename of the flows CSV to use for this magnitude.
    flows2fim_software_path : str
        The path to the flows2fim software.
    intermediates_folder : str
        The path to the folder where intermediate files will be saved.
    db_path : str
        Path to the ripple.gpkg for the given collection ID.
    starts_csv : str
        Path to the start_reaches.csv for the given collection ID.

    Returns
    -------
    controls_output_csv : str
        The path to the output controls CSV file created by flows2fim.

    '''
    logging.info('')
    logging.info(f'{collection_id} : {magnitude} - Run flows2fim controls subprocess')

    # Create the input and output file paths
    flows_csv = os.path.join(intermediates_folder, flows_filename)
    controls_filename = f'controls_{collection_id}_{magnitude}.csv'
    controls_output_csv = os.path.join(intermediates_folder, controls_filename)

    # Validate input paths
    input_path_list = [db_path, flows_csv, starts_csv]
    for path in input_path_list:
        if not os.path.exists(path):
            msg = f'Input file {path} does not exist. Cannot run controls for model {collection_id} and magnitude {magnitude}.'
            logging.critical(msg)
            raise Exception(msg)

    logging.info(f'{collection_id} : {magnitude} - Running flows2fim controls with the following inputs:')
    logging.info(f' - db_path: {db_path}')  # TEMP DEBUG
    logging.info(f' - flows_csv: {flows_csv}')  # TEMP DEBUG
    logging.info(f' - starts_csv: {starts_csv}')  # TEMP DEBUG
    logging.info(f' - controls_output_csv: {controls_output_csv}')  # TEMP DEBUG
    logging.info(f' - flows2fim_software_path: {flows2fim_software_path}')  # TEMP DEBUG

    try:
        # Use subprocess to run flows2fim controls
        result = subprocess.run(
            [
                flows2fim_software_path,
                "controls",
                "-db",
                db_path,
                "-f",
                flows_csv,
                "-scsv",
                starts_csv,
                "-o",
                controls_output_csv,
            ],
            capture_output=True,
            text=True,
        )
    except subprocess.CalledProcessError as e:
        # Handles non-zero exit codes (e.g., command not found or invalid args)
        msg = f"Command failed with exit code {e.returncode}: {e.stderr}"
        logging.critical(msg)
        raise Exception

    except FileNotFoundError as e:
        # Handles cases where the executable itself cannot be found
        msg = f"Unable to find program. {e}"
        logging.critical(msg)
        raise Exception

    # Parse outputs for common errors and record reach_ids where they occur
    common_warning_list = [
        "Large difference in target vs found flow",
        "Flow not found for reach",
        "Large difference in target vs found control reach stage",
    ]
    parse_subprocess_outputs(result, common_warning_list, collection_id, magnitude)

    # Validate that output file was created
    if not os.path.exists(controls_output_csv):
        logging.error(
            f'{collection_id} : {magnitude} - [flow2fim controls] Controls output file {os.path.basename(controls_output_csv)} not created'
        )
        return None
    else:
        logging.info(
            f'{collection_id} : {magnitude} - [flow2fim controls] Saved controls file as {os.path.basename(controls_output_csv)}'
        )

    return controls_output_csv


def run_controls_for_all_models_and_magnitudes(
    magnitude_types,
    flows_csv_dict,
    collections_path,
    ripple_filename,
    flows2fim_software_path,
    intermediates_folder,
    identifiers_csv_path,
    ripple_model_status_path,
    lst_models,
    output_folder,
):
    '''
    Run flows2fim controls for each model and magnitude.

    Arguments
    ----------
    magnitude_types : list
        List of magnitude types to process (e.g., action, minor, moderate, major, record).
    flows_csv_dict : dict
        Dictionary with magnitude type as key and flows CSV filepath as value.
    collections_path : str
        Path to the Ripple model collections on S3.
    ripple_filename : str
        The path to the Ripple model collections.
    flows2fim_software_path : str
        The path to the flows2fim software.
    intermediates_folder : str
        The path to the folder where intermediate files will be saved.
    identifiers_csv_path : str
        Filepath to the identifiers CSV file created during processing.
    ripple_model_status_path : str
        Filepath to the CSV containing the status of Ripple model collections.
    lst_models : list
        List of model collections to process. If 'all', all available collections will be processed.
    output_folder : str
        The path to the output folder where final outputs will be saved.

    '''
    logging.info('')
    logging.info("Begin running controls....")
    logging.info(f"Getting model collections from {collections_path}")

    # Get a list of all available model collections from ripple_filename
    collections_filepath_lst = s3_sf.get_folder_list(S3_CLIENT, HV_BUCKET_NAME, collections_path)
    all_collections_lst = [os.path.basename(os.path.normpath(p)) for p in collections_filepath_lst]

    logging.info(f'Found {len(all_collections_lst)} available collections in S3')

    # If lst_models is all, get a list of them
    if 'all' in lst_models:
        collection_list = all_collections_lst

    else:
        # Values in lst_models that are NOT in all_collections_lst
        missing_collection_list = [item for item in lst_models if item not in all_collections_lst]

        if len(missing_collection_list) > 0:
            logging.warning(f'Unable to find the following model collection(s): {missing_collection_list}')

        # Values in the input list that ARE available
        collection_list = [item for item in lst_models if item in all_collections_lst]

    if len(collection_list) == 0:
        msg = 'No model collections found. Double check filepaths and input lists.'
        logging.critical(msg)
        raise Exception

    # Filter the collection list using ripple_model_status_path

    # NOTE: If there are situations where a model is valid for one feature ID and invalid for another, that model collection id
    # should still end up in the valid collections list so we can download the data for it. And then this file will be used to
    # filter again during CatFIM processing to ensure that the correct model is being used for each feature ID.

    # Read in CSV and get a list of valid collections (where valid == True)
    ripple_model_status_table = pd.read_csv(ripple_model_status_path)
    valid_ripple_collections_list = (
        ripple_model_status_table[ripple_model_status_table['valid'] == True]['collection_id']
        .unique()
        .tolist()
    )

    # Filter the collection list to only include valid ripple collections
    collection_list = [item for item in collection_list if item in valid_ripple_collections_list]

    # Return a list of collections that were removed due to not being valid
    invalid_collections_list = [item for item in lst_models if item not in valid_ripple_collections_list]
    if len(invalid_collections_list) > 0:
        logging.warning(
            f'The following model collection(s) were removed from processing due to not being valid: {invalid_collections_list}'
        )

    # ## DEBUG MODE: Only run the first n models TEMP DEBUG
    # n = 100
    # logging.warning(f'DEBUG MODE!! Only processing first {n} vals from collections list')
    # collection_list = collection_list[:n]
    # ## DEBUG MODE

    logging.info(f'Found {len(collection_list)} model collection(s) to process: {collection_list}')

    # Read identifiers_csv_path
    identifiers_df = pd.read_csv(identifiers_csv_path)

    controls_output_csv_list = []
    for collection_id in collection_list:
        logging.info('')
        logging.info(f'{collection_id} - Running controls')
        section_start_dt = datetime.now(timezone.utc)

        # Make collection-specific temp folder
        collection_temp_folder = os.path.join(intermediates_folder, collection_id)

        if os.path.exists(collection_temp_folder):
            logging.info('Removing previously-made collection temp folder')
            shutil.rmtree(collection_temp_folder)

        os.mkdir(collection_temp_folder, mode=0o777)

        db_path = download_ripple_file_from_s3(
            ripple_filename, collection_id, collection_temp_folder, "ripple.gpkg"
        )
        starts_csv = download_ripple_file_from_s3(
            ripple_filename, collection_id, collection_temp_folder, "start_reaches.csv"
        )

        print(f"Downloaded files to {collection_temp_folder}:")  # TEMP DEBUG
        print(f" - {db_path}")  # TEMP DEBUG
        print(f" - {starts_csv}")  # TEMP DEBUG

        # Iterate through magnitudes and run controls
        for magnitude in magnitude_types:
            logging.info(f'{collection_id} : {magnitude} - Running controls')  # TEMP DEBUG
            flows_filename = flows_csv_dict[magnitude]

            logging.info(f'{collection_id} : {magnitude} - Using flows file: {flows_filename}')  # TEMP DEBUG

            controls_output_csv = run_controls(
                magnitude,
                collection_id,
                flows_filename,
                flows2fim_software_path,
                intermediates_folder,
                db_path,
                starts_csv,
            )

            logging.info(f'{collection_id} : {magnitude} - Controls output CSV: {controls_output_csv}')  # TEMP DEBUG

            if controls_output_csv is None:
                logging.warning(
                    f'{collection_id} : {magnitude} - No controls CSV created, error likely occurred'
                )
                continue

            # Read the output CSV and add the necessary columns
            controls_df = pd.read_csv(controls_output_csv)
            controls_df['magnitude'] = magnitude
            controls_df['model_collection'] = collection_id

            # Join the identifiers_df to the controls_df to add the nws_lid column (joining on reach_id for controls_df and nwm_feature_id for identifiers df)
            controls_df = pd.merge(
                controls_df, identifiers_df, left_on='reach_id', right_on='nwm_feature_id', how='left'
            )
            # catfim_hecras_fb TODO: Fix if possible... I don't think this is working because the last two cols seem to be blank in the combined outputs?

            # Save the controls CSV for the collection/magnitude
            controls_df.to_csv(controls_output_csv, index=False)
            controls_output_csv_list.append(controls_output_csv)

            logging.info(
                f"{collection_id} : {magnitude} - Updated controls CSV with additional metadata columns"
            )

        # Delete the temp folder containing the ripple.gpkg and the start_reachs.csv from S3
        logging.info(f'Removing collection temp folder: {collection_temp_folder}')
        shutil.rmtree(collection_temp_folder)

        dur_msg = fh.print_date_time_duration(section_start_dt, datetime.now(timezone.utc), False)
        logging.info(f'{collection_id} - Finished running controls for {collection_id} - {dur_msg}')

    logging.info("")
    logging.info(f"Finished running controls for {len(collection_list)} models.")

    # Compile the outputs of the controls in controls_output_csv_list and delete the input temp folder
    combined_df = pd.concat([pd.read_csv(f) for f in controls_output_csv_list], ignore_index=True)
    # logging.info(
    #     'Compiled all controls files, deleting temp folder with magnitude/collection-specific controls files'
    # )
    # shutil.rmtree(intermediates_folder) TEMP DEBUG not deleting for now 

    # Save the combined DataFrame to a new CSV file
    compiled_controls_path = os.path.join(output_folder, 'combined_controls_output.csv')
    combined_df.to_csv(compiled_controls_path, index=False)

    logging.info(f'Compiled controls output saved to {os.path.basename(compiled_controls_path)}')

    return


def parse_subprocess_outputs(result, common_warning_list, collection_id, magnitude):
    '''
    Parses the stderr output from the flows2fim controls subprocess to identify common warnings and log them.

    Arguments
    ----------
    result : subprocess.CompletedProcess
        The result object returned from the subprocess.run() call.
    common_warning_list : list
        List of common warning strings to look for in the stderr output.
    collection_id : str
        The identifier for the specific model collection.
    magnitude : str
        The magnitude type (e.g., action, minor, moderate, major, record).

    '''

    stderr_list = result.stderr.splitlines()

    # Get the reach ID's for each occurrence of each common warning
    for common_warning in common_warning_list:
        reach_id_list = []
        for line in stderr_list:
            if common_warning in line:
                # Get the reach ID
                match = re.search(rf"{re.escape("reach_id=")}\s*(\d{{7}})", line)
                if match:
                    reach_id = match.group(1)
                    reach_id_list.append(reach_id)

        if len(reach_id_list) > 0:
            logging.info(
                f'{collection_id} : {magnitude} - [flow2fim controls] {common_warning} (Returned for {len(reach_id_list)} Reach IDs)'
            )

    # Get warnings that aren't in the common warnings list
    uncommon_warning_list = [s for s in stderr_list if not any(k in s for k in common_warning_list)]

    for uncommon_warning in uncommon_warning_list:
        logging.info(f'{collection_id} : {magnitude} - [flow2fim controls] {uncommon_warning}')

    return


# Main function
def catfim_hecras_preprocessing(
    output_folder_location,
    threshold_file,
    nwm_meta_file,
    ripple_filename,
    flows2fim_software_path,
    local_ripple_model_status_path,
    lst_models,
):
    '''
    Main function for script.

    Arguments
    ----------
    output_folder_location : str
        The location where the output folder will be created.
    threshold_file : str
        Filepath to the thresholds pickle file.
    nwm_meta_file : str
        Filepath to the NWM metadata pickle file.
    ripple_filename : str
        The folder name of the Ripple model collections parent folder.
    flows2fim_software_path : str
        The path to the flows2fim software.
    local_ripple_model_status_path : str
        The path to a local copy of the ripple model status CSV (whitelist). If blank, file will be downloaded from S3.
    lst_models : str
        Space-delimited list of models to preprocess HEC-RAS for. Defaults to all models in the given ripple folder. If 'all', all available models will be processed.

    '''

    load_dotenv('/foss_fim/src/bash_variables.env')

    # Get paths from bash_variables.env if not provided as arguments
    if ripple_filename == "":
        ripple_filename = os.getenv("ripple_s3_models_location")

    default_threshold_file = os.getenv("nwm_threshold_file")
    if threshold_file == "":
        if os.path.isfile(default_threshold_file) is False:
            raise FileNotFoundError(
                f"Unable to find the threshold file at default path {default_threshold_file}. Please provide a valid threshold file path."
            )
        else:
            threshold_file = default_threshold_file

    default_nwm_meta_file = os.getenv("nwm_meta_file")
    if nwm_meta_file == "":
        if os.path.isfile(default_nwm_meta_file) is False:
            raise FileNotFoundError(
                f"Unable to find the NWM metadata file at default path {default_nwm_meta_file}. Please provide a valid NWM metadata file path."
            )
        else:
            nwm_meta_file = default_nwm_meta_file


    # S3 Setup - Make the S3 client, get the bucket name, and validate S3 input paths
    aws_creds_file = '/data/config/aws_credentials.env'

    global S3_CLIENT, HV_BUCKET_NAME, RIPPLE_BUCKET_NAME  # TODO: Where is the best place to define this?

    # TODO: We might not to define these two before feeding into the function
    hv_bucket_name_param = "HV_S3_BUCKET_NAME"
    ripple_bucket_name_param = "FIM_RIPPLE_S3_BUCKET_NAME"

    # Validate HV bucket
    S3_CLIENT, HV_BUCKET_NAME = csf.setup_aws_s3_download(aws_creds_file, hv_bucket_name_param)

    collections_path = '/fim/ripple/' + ripple_filename + '/collections/'
    collections_path_success = s3_sf.does_s3_folder_exist(S3_CLIENT, HV_BUCKET_NAME, collections_path)

    if not collections_path_success:
        raise Exception(f'S3 collections path {collections_path} does not exist.')

    # Create and validate local folders
    output_folder, intermediates_folder = create_output_folder(output_folder_location)

    input_path_list = [
        threshold_file,
        nwm_meta_file,
        intermediates_folder,
        output_folder,
        flows2fim_software_path,
    ]
    for path in input_path_list:
        if not os.path.exists(path):
            raise Exception(
                f'Input file {path} does not exist. Cannot create run CatFIM HEC-RAS pre-processing files.'
            )

    lst_models = lst_models.split()

    # Get the Ripple model status file (whitelist)
    # - if no path is provided -> pulls the whitelist from the S3 path
    # - if local path is provided -> reads the whitelist from the local path
    if local_ripple_model_status_path == "":
        whitelist_csv_filename = os.getenv("ripple_whitelist_file")
        # ex. 'ripple_feature_ids_whitelist_final_20261026_124812_no_path.csv' - pulled from bash_variables.env

        whitelist_filepath = f'/ripple_whitelist/{whitelist_csv_filename}'
        whitelist_target_file_path = os.path.join(output_folder, whitelist_csv_filename)
        whitelist_msg = (
            f'No local ripple model status path provided. Using whitelist {whitelist_csv_filename} from S3.'
        )

        # Set up and validate ripple bucket
        S3_CLIENT, RIPPLE_BUCKET_NAME = csf.setup_aws_s3_download(aws_creds_file, ripple_bucket_name_param)

        # Download file to the the output folder
        does_file_exist = s3_sf.download_s3_file(
            S3_CLIENT,
            RIPPLE_BUCKET_NAME,
            whitelist_filepath,
            whitelist_target_file_path,
            test_bucket_exists=True,
        )
        if not does_file_exist:
            raise Exception(
                f'Ripple whitelist not found at {RIPPLE_BUCKET_NAME}/{whitelist_filepath}. Fix filepaths or supply a local file.'
            )
        ripple_model_status_path = whitelist_target_file_path

    else:
        if os.path.isfile(local_ripple_model_status_path) is False:
            raise FileNotFoundError(
                f"Unable to find the ripple model status path (whitelist) at path {local_ripple_model_status_path}. Please provide a valid filepath or use the default."
            )
        whitelist_msg = f'Using local whitelist - {local_ripple_model_status_path}'
        ripple_model_status_path = local_ripple_model_status_path

    # Set up the main logger
    log_file_path = sf.setup_file_logger(output_folder, "catfim_hecras_preprocessing")

    # Record overall start time
    overall_start_dt = datetime.now(timezone.utc)
    display_dt_string = datetime.now(timezone.utc).strftime("%m/%d/%Y %H:%M:%S")

    try:
        print('======================================')
        logging.info(f'Starting CatFIM HEC-RAS preprocessing... {display_dt_string} (UTC)')
        logging.info("")
        logging.info(f"Logs will be saved to {log_file_path}")
        logging.info("")
        logging.info(f"Using S3 HV bucket: {HV_BUCKET_NAME}")
        logging.info(f"Using Ripple filename: {ripple_filename}")
        logging.info(whitelist_msg)
        logging.info("")

        # Make flows file from the input WRDS data
        magnitude_types = csf.MAGNITUDES_TYPES

        flows_csv_dict, identifiers_csv_path = create_flows_files(
            threshold_file, nwm_meta_file, intermediates_folder, magnitude_types
        )

        # Create the controls CSVs for the model/magnitude combinations
        run_controls_for_all_models_and_magnitudes(
            magnitude_types,
            flows_csv_dict,
            collections_path,
            ripple_filename,
            flows2fim_software_path,
            intermediates_folder,
            identifiers_csv_path,
            ripple_model_status_path,
            lst_models,
            output_folder,
        )

        # Create a runtime args file to document the input parameters and files used
        __create_runtime_args_file(
            output_folder,
            threshold_file,
            nwm_meta_file,
            ripple_filename,
            lst_models,
            HV_BUCKET_NAME,
            flows2fim_software_path,
            ripple_model_status_path,
            aws_creds_file,
        )

    except Exception as ex:
        logging.critical(f"Exception occured: {ex}")
        logging.critical(traceback.format_exc())

    display_dt_string = datetime.now(timezone.utc).strftime("%m/%d/%Y %H:%M:%S")
    dur_msg = fh.print_date_time_duration(overall_start_dt, datetime.now(timezone.utc), False)

    logging.info('')
    logging.info(f"Program complete! - {display_dt_string} (UTC)")
    logging.info(f"Logs saved to {log_file_path}")
    logging.info(f"{dur_msg}")
    print("=========================================================================")

    return


if __name__ == '__main__':
    '''
    Commandline parser for running the CatFIM HEC-RAS preprocessing script.

    Example:

    python /foss_fim/tools/catfim/catfim_hecras_preprocessing.py
    -o '/projects/catfim_hecras_fb/test_outputs/'
    -tf '/data/inputs/wrds/thresholds_20260413.pkl'
    -mf '/data/inputs/wrds/nwm_metadata_20260413.pkl'
    -r '/ripple/ripple_100_20251004'
    -f '/flows2fim_software/software/latest/linux-amd64/flows2fim'
    -w '/data/inputs/ripple/ripple_feature_ids_whitelist_final_20260729_1420.csv'
    -l 'ble_12100202_MiddleGuadalupe ble_12030106_EastForkTrinity'

    '''
    # Parse arguments
    parser = argparse.ArgumentParser(description='Run Categorical FIM HEC-RAS Pre-Processing')

    parser.add_argument(
        '-o',
        '--output-folder-location',
        help='REQUIRED: Target location to create the catfim_hecras_preprocessing folder to store'
        ' final outputs. A temp folder will also be created in the catfim_hecras_preprocessing dir.'
        ' e.g.: /projects/catfim_hecras_fb/test_outputs/final_outputs',
        required=True,
    )

    parser.add_argument(
        '-tf',
        '--threshold-file',
        help='OPTIONAL: Filepath to the threshold pkl file. If not provided, will use the default from the env file.'
        ' e.g.: /data/inputs/wrds/thresholds_20260413.pkl',
        required=False,
        default="",
    )

    parser.add_argument(
        '-mf',
        '--nwm-meta-file',
        help='OPTIONAL: Filepath to nwm metadata pickle file. If not provided, will use the default from the env file.'
        ' e.g.: /data/inputs/wrds/nwm_metadata_20260413.pkl',
        required=False,
        default="",
    )

    parser.add_argument(
        '-r',
        '--ripple-filename',
        help='OPTIONAL: Folder from which to get Ripple model inputs, e.g.: ripple_100_20251004',
        required=False,
        default="",
    )

    parser.add_argument(
        '-f',
        '--flows2fim-software-path',
        help='OPTIONAL: Path to the flows2fim software.',
        required=False,
        default="/flows2fim_software/software/latest/linux-amd64/flows2fim",
        # TODO: Eventually should pull the default value from the env file once this has a permanent home
        # (and remove as input once flows2fim lives in the docker images)
    )

    parser.add_argument(
        '-w',
        '--local-ripple-model-status-path',
        help='OPTIONAL: Path to a local copy of the ripple model status file (whitelist). If blank, the file will be pulled from S3.',
        required=False,
        default="",
    )

    parser.add_argument(
        '-l',
        '--lst-models',
        help='OPTIONAL: Space-delimited list of models to preprocess HEC-RAS for. Defaults to all'
        ' models in the given ripple folder. e.g.: ble_12100202_MiddleGuadalupe',
        required=False,
        default='all',
    )

    args = vars(parser.parse_args())

    # Call main program
    catfim_hecras_preprocessing(**args)
