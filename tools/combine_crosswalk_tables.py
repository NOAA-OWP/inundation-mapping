#!/usr/bin/env python3

import argparse
import os

import pandas as pd

from src.utils.shared_functions import get_valid_branch_ht_paths


def combine_crosswalk_tables(data_directory, output_filename):
    """
    Combines all hydrotables from a run into a single crosswalk table with:
        HUC, BranchID, HydroID, feature_id, and LakeID
    """

    # file_list = sorted(glob.glob(os.path.join(data_directory, '*', 'branches', '*', 'hydroTable_*.csv')))
    ht_branch_files = get_valid_branch_ht_paths(data_directory)

    dfs = list()
    for filename in ht_branch_files:
        if os.path.exists(filename):
            file_df = pd.read_csv(
                filename, usecols=['HUC', 'HydroID', 'feature_id', 'LakeID'], dtype={'HUC': str}
            )
            file_df = file_df.drop_duplicates()
            file_df['BranchID'] = os.path.split(os.path.dirname(filename))[1]

            dfs.append(file_df)
        else:
            print(f'{filename} is missing.')

    if len(dfs) > 1:
        df = pd.concat(dfs)

        df = df.rename(
            columns={'HUC': 'huc8', 'HydroID': 'hydro_id', 'LakeID': 'lake_id', 'BranchID': 'branch_id'}
        )

        df = df.sort_values(by=['feature_id', 'huc8', 'branch_id', 'hydro_id'])

        df = df.reset_index(drop=True)
        df['hand_id'] = df.index + 1

        df = df[['hand_id', 'feature_id', 'huc8', 'branch_id', 'hydro_id', 'lake_id']]

        df.to_csv(output_filename, index=False)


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
