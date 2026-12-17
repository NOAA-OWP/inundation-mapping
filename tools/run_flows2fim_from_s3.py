#!/usr/bin/env python3

import argparse
import os
import subprocess
import traceback
import sys
import tools.catfim.catfim_shared_functions as csf
import data.aws.aws_shared_functions as asf
import data.aws.s3_shared_functions as s3_sf


def run_flows2fim_controls_from_s3(
    hydrovis_bucket_name,
    collection_parent_folder,
    model_name,
    flows2fim_path,
    flow_file_csv, # ex: "nwm3_17C_recurr_2_0_cfs.csv"

    output_controls_csv, # filepath for saving
):
    '''
    Tool for running flows2fim controls from S3 without downloading anything
    '''

    # START Validation copied from other s3 function
    is_success = False
    status_msg = []
    
    aws_creds_file = '/data/config/aws_credentials.env'

    # Check that the credientials file exists
    if not os.path.exists(aws_creds_file):
        raise ValueError(f"AWS credentials file does not exist: {aws_creds_file}")

    # Configure AWS credentials
    hv_aws_access_key, hv_aws_secret_key, hv_aws_region = csf.get_aws_credentials(aws_creds_file)
    # END Validation copied from other s3 function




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




    model_ripple_gpkg = '' # ex: "ble_11110202/ripple.gpkg
    model_start_reaches_csv = '' # ex: "ble_11110202/start_reaches.csv
    output_controls_csv = '' # "ble_11110202/controls_2yflood_11110202.csv"


    # Running flows2fim - Controls Tool

    # # -db : Database GPKG filepath.
    # # -f : Flow file CSV filename.
    # # -scsv : Start reach CSV filepath.
    # # -o : Output control CSV filename.

    flows2fim_subprocess_cmd = [
        flows2fim_path, # flows2fim.exe
        'controls',
        '-db',
        model_ripple_gpkg, # ex: "ble_11110202/ripple.gpkg"
        '-f',
        flow_file_csv, # ex: "nwm3_17C_recurr_2_0_cfs.csv"
        '-scsv',
        model_start_reaches_csv, # ex: "ble_11110202/start_reaches.csv"
        '-o',
        output_controls_csv, # "ble_11110202/controls_2yflood_11110202.csv"
    ]

    try:
        # Define AWS credentials
        aws_env = os.environ.copy()  # Copy existing system variables
        aws_env.update(
            {
                "AWS_ACCESS_KEY_ID": hv_aws_access_key,
                "AWS_SECRET_ACCESS_KEY": hv_aws_secret_key,
                "AWS_DEFAULT_REGION": hv_aws_region,
            }
        )

        # Use subprocess to run flows2fim (with the AWS env)
        result = subprocess.run(
            flows2fim_subprocess_cmd, capture_output=True, text=True, env=aws_env, check=True
        )

        if result.stdout:
            result_list = result.stdout.strip().split('\n')
            for result in result_list:
                status_msg.append(result)
                # logging.info(f"{huc} : {ahps_site} : {magnitude} - {result}") # TODO: move outside of function for CatFIM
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




    return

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
    
    aws_creds_file = '/data/config/aws_credentials.env'

    # Check that the credientials file exists
    if not os.path.exists(aws_creds_file):
        raise ValueError(f"AWS credentials file does not exist: {aws_creds_file}")

    # Configure AWS credentials
    hv_aws_access_key, hv_aws_secret_key, hv_aws_region = csf.get_aws_credentials(aws_creds_file)

    s3_prefix_folder_path = os.path.join(
        'fim',
        'ripple',
        collection_parent_folder,
        'collections',
        model_name,
        'library_extent',
    )

    # START VALIDATION SECTION (TODO: move to wrapper)
    # TODO: Move into wrapper? Because we don't need this to run for CatFIM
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

    # Check that folder exists
    is_success = s3_sf.does_s3_folder_exist(s3_client, hydrovis_bucket_name, s3_prefix_folder_path)
    if not is_success:
        raise Exception(f"Could not find S3 library extent folder, check that collection parent folder and model name are correct: {s3_prefix_folder_path}")
    # END VALIDATION SECTION (TODO: move to wrapper)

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
        # Define AWS credentials
        aws_env = os.environ.copy()  # Copy existing system variables
        aws_env.update(
            {
                "AWS_ACCESS_KEY_ID": hv_aws_access_key,
                "AWS_SECRET_ACCESS_KEY": hv_aws_secret_key,
                "AWS_DEFAULT_REGION": hv_aws_region,
            }
        )

        # Use subprocess to run flows2fim (with the AWS env)
        result = subprocess.run(
            flows2fim_subprocess_cmd, capture_output=True, text=True, env=aws_env, check=True
        )

        if result.stdout:
            result_list = result.stdout.strip().split('\n')
            for result in result_list:
                status_msg.append(result)
                # logging.info(f"{huc} : {ahps_site} : {magnitude} - {result}") # TODO: move outside of function for CatFIM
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


def flows2fim_fim_s3_commandline_wrapper(output_mapping_dir, hydrovis_bucket_name, collection_parent_folder, model_name, flows2fim_path, controls_csv):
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
    controls_csv - str
        Filepath to the controls CSV.

    '''
    print("")
    print("========================================")
    print(f"Running flows2fim fim from S3 for model {model_name}...")

    # Check that input filepaths output_mapping_dir, flows2fim_path, controls_csv exist and are valid
    if not os.path.exists(output_mapping_dir):
        raise ValueError("Output mapping directory does not exist: " + output_mapping_dir)

    if not os.path.exists(flows2fim_path):
        raise ValueError("Flows2FIM path does not exist: " + flows2fim_path)

    if not os.path.exists(controls_csv):
        raise ValueError("Controls CSV path does not exist: " + controls_csv)

    # Define output inundation extent tif path
    tif_name = 'flows2fim_' + model_name + '_extent.tif'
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
    print("Flows2FIM Status messages:")
    for msg in status_msg:
        print(msg)

    if not is_success:
        print(f"Flows2FIM FIM from S3 for model {model_name} failed")
    else:
        print(f"Flows2FIM FIM from S3 for model {model_name} completed successfully")

    print("========================================")

    return


if __name__ == '__main__':
    '''
    Run flows2fim fim from S3 using command line arguments.

    Example:

    python foss_fim/tools/run_flows2fim_from_s3.py \
        -o /projects/catfim_hecras_fb/test_outputs/final_outputs \
        -b bucket-name \
        -c 20260211_merged \
        -m ble_12090301 \
        -f /projects/catfim_hecras_fb/tools/flows2fim \
        -cc /projects/catfim_hecras_fb/test_outputs/controls_mip_12030105_moderate.csv

    '''
    # Parse arguments
    parser = argparse.ArgumentParser(description='Run flows2fim fim from S3 using command line arguments.')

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
        '-m',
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
        '-cc',
        '--controls-csv',
        help='REQUIRED: Filepath to the controls CSV.',
        # TODO: Add note about constraints? Does it need to be for a specific site only?
        required=True,
    )

    args = vars(parser.parse_args())

    # Call main program
    flows2fim_fim_s3_commandline_wrapper(**args)
