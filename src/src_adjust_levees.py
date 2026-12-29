#!/usr/bin/env python3

import argparse
import glob
import os

import pandas as pd


def src_adjust_levees(huc_dir: str):
    """
    Adds the flow over levee-protected land to the rating curves, for the stages above the levee crest.

    The protected land (from src/get_leveed_area_volumes.py) is treated as a separate part of the floodplain:
    its flow is calculated with Manning's equation and added to the discharge. Stages up to the crest are not
    changed. This runs after the other adjustments, because some of them change the whole rating curve when
    they find a jump in it, and before the calibration.

    Parameters
    ----------
    huc_dir: str
        Path to the HUC output directory.
    """

    for leveed_filename in sorted(glob.glob(f'{huc_dir}/branches/*/leveed_area_volumes_*.csv')):
        branch_id = os.path.basename(os.path.dirname(leveed_filename))
        table_filename = f'{huc_dir}/branches/{branch_id}/hydroTable_{branch_id}.csv'
        if not os.path.exists(table_filename):
            continue

        table = pd.read_csv(table_filename, dtype={'HUC': str}, low_memory=False)
        leveed = pd.read_csv(leveed_filename)
        # Line up the protected land with the rows of the hydroTable. Other rows are empty.
        leveed = leveed.set_index([leveed['HydroID'], leveed['Stage'].round(4)])
        leveed = leveed.reindex([table['HydroID'], table['stage'].round(4)]).reset_index(drop=True)

        manning_n = pd.to_numeric(table['overbank_n'], errors='coerce').fillna(table['ManningN'])
        wet_area = leveed['Volume (m3)'] / (table['LENGTHKM'] * 1000)
        mean_depth = leveed['Volume (m3)'] / leveed['Area (m2)']
        leveed_discharge = wet_area * mean_depth ** (2 / 3) * table['SLOPE'] ** 0.5 / manning_n

        rows = (leveed_discharge > 0) & (table['discharge_cms'] >= 0)
        table.loc[rows, 'discharge_cms'] += leveed_discharge[rows]
        table.to_csv(table_filename, index=False)

        catchments = table.loc[rows, 'HydroID'].nunique()
        print(f'Branch {branch_id}: added protected land above the levee crest in {catchments} catchments')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Add flow over levee-protected land above the levee crest')
    parser.add_argument('-huc_dir', '--huc_dir', help='Path to HUC directory', required=True, type=str)

    args = vars(parser.parse_args())

    src_adjust_levees(**args)
