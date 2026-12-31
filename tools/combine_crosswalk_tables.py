#!/usr/bin/env python3

import argparse
import glob
import os
from pathlib import Path

import pandas as pd


def combine_crosswalk_tables(data_directory, output_filename):
    """
    Combines all hydrotables from a run into a single crosswalk table with:
        HUC, BranchID, HydroID, feature_id, and LakeID
    """

    # TODO: Dec 2026: What if there is another copy of the hydrotable such as hydrotable_precal_*.csv?
    # Consider making a variant or updateing the shared_functions.get_valid_branch_ht_paths_per_huc
    # which is new functionality and would need small adjust or something similar, but help with standarization
    # It already has the successful.txt test in it.
    file_list = sorted(glob.glob(os.path.join(data_directory, '*', 'branches', '*', 'hydroTable_*.csv')))

    dfs = []
    for filename in file_list:
        # Just becuase a folder has a hydrotable in it does not mean the branch was succesfully processed.
        # we need to look in each branch for the "successful.txt"
        success_file_name = os.path.join(Path(filename).resolve().parent, "successful.txt")
        if os.path.exists(success_file_name):
            file_df = pd.read_csv(
                filename, usecols=['HUC', 'HydroID', 'feature_id', 'LakeID'], dtype={'HUC': str}
            )
            file_df = file_df.drop_duplicates()
            file_df['BranchID'] = os.path.split(os.path.dirname(filename))[1]

            dfs.append(file_df)
        # else:
        #     print(f'{filename} is missing.')

    if len(dfs) > 1:
        df = pd.concat(dfs, ignore_index=True)

        df = df.rename(
            columns={'HUC': 'huc8', 'HydroID': 'hydro_id', 'LakeID': 'lake_id', 'BranchID': 'branch_id'}
        )

        df = df.sort_values(by=['feature_id', 'huc8', 'branch_id', 'hydro_id'])

        df = df.reset_index(drop=True)
        df['hand_id'] = df.index + 1

        df = df[['hand_id', 'feature_id', 'huc8', 'branch_id', 'hydro_id', 'lake_id']]

        df.to_csv(output_filename, index=False)
    else:
        print('There are no valid hydrotables to combine is missing.')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(
        description='Combines hydrotables from HUC/branch into a single crosswalk table'
    )
    parser.add_argument(
        '-d', '--data-directory', help='Data directory (name of run)', type=str, required=True
    )
    parser.add_argument('-o', '--output-filename', help='Filename for output', type=str, required=True)

    args = vars(parser.parse_args())

    combine_crosswalk_tables(**args)
