#!/usr/bin/env python3

import argparse
import os
import subprocess
import traceback
import sys
import tools.catfim.catfim_shared_functions as csf
import data.aws.aws_shared_functions as asf
import data.aws.s3_shared_functions as s3_sf



def create_aws_env_from_creds_file(aws_creds_file):
    '''
    Create AWS environment variables from a credentials file.

    Parameters
    ----------
    aws_creds_file : str
        Path to the AWS credentials file.

    Returns
    -------
    dict
        A dictionary containing AWS environment variables.
    '''

    if not os.path.exists(aws_creds_file):
        raise ValueError(f"AWS credentials file does not exist: {aws_creds_file}")

    # Configure AWS credentials
    hv_aws_access_key, hv_aws_secret_key, hv_aws_region = csf.get_aws_credentials(aws_creds_file)

    # Define AWS credentials
    aws_env = os.environ.copy()  # Copy existing system variables
    aws_env.update(
        {
            "AWS_ACCESS_KEY_ID": hv_aws_access_key,
            "AWS_SECRET_ACCESS_KEY": hv_aws_secret_key,
            "AWS_DEFAULT_REGION": hv_aws_region,
        }
    )
    return aws_env


def run_flows2fim_controls_from_s3(
    hydrovis_bucket_name,
    collection_parent_folder,
    model_name,
    flows2fim_path,
    flow_file_csv, # ex: "nwm3_17C_recurr_2_0_cfs.csv"
    output_controls_csv, # filepath for saving
):
    '''
    Tool for running flows2fim controls from S3 without downloading anything.

    Arguments
    ---------
    hydrovis_bucket_name - str
        Name of hydrovis S3 bucket
    collection_parent_folder - str
        Name of ripple collection parent folder (example: "20260211_merged").
    model_name - str
        Name of ripple model folder (example: ble_12090301).
    flows2fim_path - str
        Filepath to the downloaded and installed flows2fim software.
    flow_file_csv - str
        Filepath to the flow file CSV (example: "nwm3_17C_recurr_2_0_cfs.csv").
    output_controls_csv - str
        Filepath for saving the output controls CSV.

    Returns
    -------
    is_success - bool
        Status of whether the flows2fim command ran successfully.
    status_msg - list of str
        List of status messages.

    '''

    is_success = False
    status_msg = []
    
    # Create AWS environment variables from a credentials file
    aws_creds_file = '/data/config/aws_credentials.env'
    hv_aws_access_key, hv_aws_secret_key, hv_aws_region = csf.get_aws_credentials(aws_creds_file)
    aws_env = create_aws_env_from_creds_file(aws_creds_file)

    # Define path from hydrovis bucket to the model folder (i.e. "fim/ripple/ble_11110202/collections/ble_11110202")
    s3_model_path = os.path.join( # also defined in wrapper (TODO: define at same time in a different function?)
        'fim',
        'ripple',
        collection_parent_folder,
        'collections',
        model_name,
    )


    
    # TODO: Figure out why these don't seem to be working? Current workaround
    # is to just download them, but would be better to be running the function all from S3...

    # Define the ripple gpkg path (i.e. "ble_11110202/ripple.gpkg")
    model_ripple_gpkg = os.path.join(
        'vsis3',
        hydrovis_bucket_name,
        s3_model_path,
        'ripple.gpkg',
    )

    # Define the start reaches CSV path (i.e. "ble_11110202/start_reaches.csv")
    model_start_reaches_csv = os.path.join(
        'vsis3',
        hydrovis_bucket_name,
        s3_model_path,
        'start_reaches.csv',
    )

    # TEMP DEBUG: Checking if file exists

    is_success, return_msg, s3_client = asf.create_aws_client(
        aws_service_type_name='s3',
        aws_access_key_id=hv_aws_access_key,
        aws_secret_access_key=hv_aws_secret_key,
        aws_region=hv_aws_region,
    )
    
    # import boto3
    # from botocore.exceptions import ClientError

    # def s3_file_exists(bucket_name: str, object_key: str) -> bool:
    #     s3 = boto3.client("s3")
    #     try:
    #         s3.head_object(Bucket=bucket_name, Key=object_key)
    #         return True
    #     except ClientError as e:
    #         # A 404 error means the object does not exist
    #         if e.response["Error"]["Code"] == "404":
    #             return False
    #         # Re-raise other errors (e.g., 403 Access Denied or invalid bucket)
    #         raise

    # path = os.path.join(s3_model_path, 'ripple.gpkg')

    # # Example usage
    # exists = s3_file_exists(hydrovis_bucket_name, path)
    # print(f"Path: {path}; File exists: {exists}")

    # path = os.path.join(s3_model_path, 'start_reaches.csv')
    # # Example usage
    # exists = s3_file_exists(hydrovis_bucket_name, path)
    # print(f"Path: {path}; File exists: {exists}")


    # Downloading necessary files (temp workaround while I figure out what's wrong with the vsis access...)
    # Download start_reaches.csv
    start_reaches_s3_file_key = os.path.join(s3_model_path, 'start_reaches.csv')
    start_reaches_local_path = os.path.join(os.path.dirname(output_controls_csv), 'start_reaches.csv')
    does_file_exist = s3_sf.download_s3_file(s3_client, hydrovis_bucket_name, start_reaches_s3_file_key, start_reaches_local_path, test_bucket_exists=False)

    print(f'Start reaches S3 file exists? {does_file_exist}') # TEMP DEBUG
    print(f'saved start reaches locally to {start_reaches_local_path}') # TODO: Update comments (and check for success here)
    # TODO: delete after run?

    # Download ripple.gpkg
    ripple_gpkg_s3_file_key = os.path.join(s3_model_path, 'ripple.gpkg')
    ripple_gpkg_local_path = os.path.join(os.path.dirname(output_controls_csv), 'ripple.gpkg')
    does_file_exist = s3_sf.download_s3_file(s3_client, hydrovis_bucket_name, ripple_gpkg_s3_file_key, ripple_gpkg_local_path, test_bucket_exists=False)

    print(f'Ripple GPKG S3 file exists? {does_file_exist}') # TEMP DEBUG
    print(f'saved ripple GPKG locally to {ripple_gpkg_local_path}') # TODO: Update comments (and check for success here)
    # TODO: delete after run?

    # Assemble flows2fim controls subprocess command
    flows2fim_subprocess_cmd = [
        flows2fim_path, # flows2fim.exe
        'controls',
        '-db',
        ripple_gpkg_local_path, # model_ripple_gpkg, # ex: "ble_11110202/ripple.gpkg"
        '-f',
        flow_file_csv, # ex: "nwm3_17C_recurr_2_0_cfs.csv"
        '-scsv',
        start_reaches_local_path, # s3 path: model_start_reaches_csv, # ex: "ble_11110202/start_reaches.csv"
        '-o',
        output_controls_csv, # "ble_11110202/controls_2yflood_11110202.csv"
    ]

    try:
        # Use subprocess to run flows2fim controls (with the AWS env)
        result = subprocess.run(
            flows2fim_subprocess_cmd, capture_output=True, text=True, env=aws_env, check=True
        )

        if result.stdout:
            result_list = result.stdout.strip().split('\n')
            for result in result_list:
                status_msg.append(result)
            is_success = True
        else:
            status_msg.append('No outputs returned for flows2fim subprocess')

    except FileNotFoundError:
        status_msg.append(
            f"A critical error occurred while attempting HEC-RAS inundation: flows2fim controls command not found - {flows2fim_path}"
        )
    except subprocess.CalledProcessError as e:
        status_msg.append(f'flows2fim subprocess failed with non-zero exit code {e.returncode}: {e.stderr}')
    except Exception as e:
        status_msg.append(f"flows2fim subprocess failed: {e} - {traceback.format_exc()}")

    return is_success, status_msg


def run_flows2fim_fim_from_s3(
    hydrovis_bucket_name,
    collection_parent_folder,
    model_name,
    flows2fim_path,
    controls_csv,
    output_extent_tif,
):
    '''
    Tool for running flows2fim without downloading anything

    Arguments
    ---------
    hydrovis_bucket_name - str
        Name of hydrovis S3 bucket
    collection_parent_folder - str
        Name of ripple collection parent folder (example: "20260211_merged").
    model_name - str
        Name of ripple model folder (example: ble_12090301).
    flows2fim_path - str
        Filepath to the downloaded and installed flows2fim software.
    controls_csv - str
        Filepath to the site/magnitude/model-specific controls CSV.

    # TODO: Need to figure out if it is required that it is the site/mag/model-specific controls CSV,
    # or if it can be a generic controls CSV.
    # If it is required to be site/mag/model-specific, then we POSSIBLY need to add code to generate that controls CSV from the generic one.
    # controls_filename = f"{ahps_site}_{magnitude}_{model_name}_controls.csv"
    # controls_csv = os.path.join(output_temp_dir, controls_filename)


    output_extent_tif - str
        Filepath for the inundated output extent tif.

    Returns
    -------
    is_success - bool
        Status of whether the flows2fim command ran successfully.
    status_msg - list of str
        List of status messages.

    is_success, status_msg = run_flows2fim_fim_from_s3(
        hydrovis_bucket_name, collection_parent_folder, model_name, flows2fim_path, controls_csv, output_extent_tif,
    )

    '''
    is_success = False
    status_msg = []
    
    # Create AWS environment variables from a credentials file
    aws_creds_file = '/data/config/aws_credentials.env'
    aws_env = create_aws_env_from_creds_file(aws_creds_file)

    s3_prefix_folder_path = os.path.join(
        'fim',
        'ripple',
        collection_parent_folder,
        'collections',
        model_name,
        'library_extent',
    )

    # Define the library extent path
    library_extent_path = os.path.join(
        'vsis3',
        hydrovis_bucket_name,
        s3_prefix_folder_path,
    )

    flows2fim_subprocess_cmd = [
        flows2fim_path,
        'fim',
        '-lib',
        library_extent_path,
        '-c',
        controls_csv,
        '-fmt',
        'cog',
        '-o',
        output_extent_tif,
        '-type',
        'extent',
    ]
    try:
        # Use subprocess to run flows2fim (with the AWS env)
        result = subprocess.run(
            flows2fim_subprocess_cmd, capture_output=True, text=True, env=aws_env, check=True
        )

        if result.stdout:
            result_list = result.stdout.strip().split('\n')
            for result in result_list:
                status_msg.append(result)
            is_success = True
        else:
            status_msg.append('No outputs returned for flows2fim subprocess')

    except FileNotFoundError:
        status_msg.append(
            f"A critical error occurred while attempting HEC-RAS inundation: flows2fim fim command not found - {flows2fim_path}"
        )
    except subprocess.CalledProcessError as e:
        status_msg.append(f'flows2fim subprocess failed with non-zero exit code {e.returncode}: {e.stderr}')
    except Exception as e:
        status_msg.append(f"flows2fim subprocess failed: {e} - {traceback.format_exc()}")

    return is_success, status_msg


def flows2fim_fim_s3_commandline_wrapper(
        output_mapping_dir,
        hydrovis_bucket_name,
        collection_parent_folder,
        model_name,
        flows2fim_path,
        mode,
        controls_csv,
        flow_file_csv,
        label,
    ):
    '''
    Wrapper function for running flows2fim fim from S3 using command line arguments.

    Arguments
    ---------
    output_mapping_dir - str
        Directory to store the output inundation extent tif.
    hydrovis_bucket_name - str
        Name of hydrovis S3 bucket
    collection_parent_folder - str
        Name of ripple collection parent folder (example: "20260211_merged").
    model_name - str
        Name of ripple model folder (example: ble_12090301).
    flows2fim_path - str
        Filepath to the downloaded and installed flows2fim software.
    mode - str
        Mode to run flows2fim (example: "f" for fim or "c" for controls, or "fc" for both).
    controls_csv - str
        Filepath to the controls CSV.
    flow_file_csv - str
        Filepath to the flow file CSV (example: "nwm3_17C_recurr_2_0_cfs.csv").
    label - str
        Filename label (optional, value will be "" if none is provided).

    '''
    print("")
    print("========================================")
    print(f"Running flows2fim fim from S3 for model {model_name}...")

    aws_creds_file = '/data/config/aws_credentials.env'

    # -----------------------
    # Validate input paths and args

    # Check that input filepaths output_mapping_dir, flows2fim_path, controls_csv exist and are valid
    for path in [output_mapping_dir, flows2fim_path, aws_creds_file]:
        if not os.path.exists(path):
            raise ValueError(f"Input path does not exist: {path=}") # TODO: test that this prints the var name

    # If mode contains 'f', set run_fim to True
    run_fim = 'f' in mode

    # If mode contains 'c', set run_controls to true
    run_controls = 'c' in mode

    # If controls is being run, a flows file must be provided and a pre-existing controls should not be provided
    if run_controls:
        if controls_csv:
            raise ValueError("--controls-csv cannot be provided if controls will be run")
        if not flow_file_csv:
            raise ValueError("--flow-file-csv is required to run controls")
        if not os.path.isfile(flow_file_csv):
            raise ValueError(f"Flow CSV not found at path: {flow_file_csv}")

    # If only running fim, a pre-existing controls CSV is needed and a flows CSV should not be provided
    if mode == 'f':
        print("Mode: 'f' - Running flows2fim fim only.")
        if not controls_csv:
            raise ValueError("--controls-csv is required since controls is not being run")
        if flow_file_csv:
            raise ValueError("--flow-file-csv is not used since controls is not being run")
        if not os.path.isfile(controls_csv):
            raise ValueError(f"Controls CSV does not exist: {controls_csv}")
    elif mode == 'c':
        print("Mode: 'c' - Running flows2fim controls only.")
    elif mode == 'fc':
        print("Mode: 'fc' - Running flows2fim controls and flows2fim fim.")
    else:
        # If mode is anything other than those three, error out!
        raise ValueError(f"Invalid mode: {mode}. Must be 'f', 'c', or 'fc'.")

    if label:
        label += "_"

    # -----------------------
    # Validate AWS credentials and S3 bucket

    # Configure AWS credentials
    hv_aws_access_key, hv_aws_secret_key, hv_aws_region = csf.get_aws_credentials(aws_creds_file)

    # Create AWS client (for validation purposes)
    is_success, return_msg, s3_client = asf.create_aws_client(
        aws_service_type_name='s3',
        aws_access_key_id=hv_aws_access_key,
        aws_secret_access_key=hv_aws_secret_key,
        aws_region=hv_aws_region,
    )
    if not is_success:  # if it was not already thrown from asf
        raise Exception(f"Unable to create AWS S3 client - {return_msg}")

    # Validate bucket
    is_success, return_msg = s3_sf.does_s3_bucket_exist(s3_client, hydrovis_bucket_name)
    if not is_success:
        raise Exception(f"Unable to validate S3 bucket: {hydrovis_bucket_name} - {return_msg}")

    # TODO: If we choose to just validate the folder instead, that will also check for the bucket

    # Define path from hydrovis bucket to the model folder (i.e. "fim/ripple/ble_11110202/collections/ble_11110202")
    s3_model_path = os.path.join(
        'fim',
        'ripple',
        collection_parent_folder,
        'collections',
        model_name,
    )

    # Check that folder exists
    is_success = s3_sf.does_s3_folder_exist(s3_client, hydrovis_bucket_name, s3_model_path)
    if not is_success:
        raise Exception(f"Could not find S3 folder, check that collection parent folder and model name are correct: {s3_model_path}")
    else:
        print(f'found folder: {s3_model_path}')

    # -----------------------
    # Run controls

    if run_controls:

        # Define controls CSV output path
        controls_csv_name = label + model_name + '_flows2fim_controls.csv'

        output_controls_csv = os.path.join(output_mapping_dir, controls_csv_name)

        # Check if output_controls_csv already exists, and if so, raise an error
        if os.path.exists(output_controls_csv):
            raise ValueError(f"Output controls CSV already exists: {output_controls_csv}")

        print(f"Output controls CSV will be saved to: {output_controls_csv}")

        # Run flows2fim controls from S3
        is_success, status_msg = run_flows2fim_controls_from_s3(
            hydrovis_bucket_name,
            collection_parent_folder,
            model_name,
            flows2fim_path,
            flow_file_csv,
            output_controls_csv,
        )

        # Return status of flows2fim command and any status messages    
        print("flows2fim controls - status messages:") 
        for msg in status_msg:
            print(msg)

        if not is_success:
            print(f"Flows2FIM controls from S3 for model {model_name} failed")
            controls_csv = None
        else:
            print(f"Flows2FIM controls from S3 for model {model_name} completed successfully")
            controls_csv = output_controls_csv


    # -----------------------
    # Run flows2fim fim

    if run_fim:

        if not controls_csv:
            raise ValueError('Missing controls CSV. Check inputs or flows2fim control command results.')

        # Define output inundation extent tif path
        tif_name = label + model_name + '_flows2fim_fim_extent.tif'
        output_extent_tif = os.path.join(output_mapping_dir, tif_name)

        # Check if output_extent_tif already exists, and if so, raise an error
        if os.path.exists(output_extent_tif):
            raise ValueError(f"Output inundation extent tif already exists: {output_extent_tif}")

        # Print the saved output_extent_tif path for user reference
        print(f"Output inundation extent tif will be saved to: {output_extent_tif}")

        # Run flows2fim fim from S3
        is_success, status_msg = run_flows2fim_fim_from_s3(
            hydrovis_bucket_name, collection_parent_folder, model_name, flows2fim_path, controls_csv, output_extent_tif,
        )

        # Return status of flows2fim command and any status messages    
        print("flows2fim fim - status messages:") 
        for msg in status_msg:
            print(msg)

        if not is_success:
            print(f"Flows2FIM fim from S3 for model {model_name} failed")
        else:
            print(f"Flows2FIM fim from S3 for model {model_name} completed successfully")

    print("========================================")

    return


if __name__ == '__main__':
    '''
    Run flows2fim from S3 using commandline arguments.

    Example:

    python foss_fim/tools/run_flows2fim_from_s3.py \
        -o /projects/catfim_hecras_fb/test_outputs/final_outputs \
        -b bucket-name \
        -c 20260211_merged \
        -n ble_12090301 \
        -f /projects/catfim_hecras_fb/tools/flows2fim \
        -cc /projects/catfim_hecras_fb/test_outputs/controls_mip_12030105_moderate.csv \
        -m f \
        -l test1

    '''
    # Parse arguments
    parser = argparse.ArgumentParser(description='Run flows2fim from S3 using commandline arguments.')

    parser.add_argument(
        '-o',
        '--output-mapping-dir',
        help='REQUIRED: Target location to store the output inundation extent tif.'
        ' e.g.: /projects/catfim_hecras_fb/test_outputs/final_outputs',
        required=True,
    )

    parser.add_argument(
        '-b',
        '--hydrovis-bucket-name',
        help='REQUIRED: Name of hydrovis S3 bucket',
        required=True,
    )

    parser.add_argument(
        '-c',
        '--collection-parent-folder',
        help='REQUIRED: Name of ripple collection parent folder (example: "20260211_merged").',
        required=True,
    )

    parser.add_argument(
        '-n',
        '--model-name',
        help='REQUIRED: Name of ripple model folder (example: ble_12090301).',
        required=True,
    )

    parser.add_argument(
        '-f',
        '--flows2fim-path',
        help='REQUIRED: Filepath to the downloaded and installed flows2fim software.',
        required=True,
    )

    parser.add_argument(
        '-m',
        '--mode',
        help='REQUIRED: Mode to run flows2fim (example: "f" for fim or "c" for controls, or "fc" for both).',
        required=True,
    )

    parser.add_argument(
        '-cc',
        '--controls-csv',
        help='Filepath to the controls CSV. (only needed if running flows2fim fim mode but not controls).',
        required=False,
        default=None,
        # TODO: Add note about constraints? Does it need to be for a specific site only?
    )

    parser.add_argument(
        '-fc',
        '--flow-file-csv',
        help='Filepath to the flow file CSV (example: "nwm3_17C_recurr_2_0_cfs.csv"). Required if running flows2fim controls mode.',
        required=False,
        default=None,
    )

    parser.add_argument(
        '-l',
        '--label',
        help='OPTIONAL: Label to append to output files.',
        required=False,
        default="",
    )

    args = vars(parser.parse_args())

    # Call main program
    flows2fim_fim_s3_commandline_wrapper(**args)
