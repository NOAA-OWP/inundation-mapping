#!/usr/bin/env python3

import argparse
import glob
import os

import pandas as pd


def get_highest_floods(huc_dir: str, branch_id: str):
    """
    Returns the height above the stream (m) of the highest observed flood in each catchment of a branch. The
    floods are the calibration data (gages, ras2fim and flood maps). Catchments without data are left out.

    Parameters
    ----------
    huc_dir: str
        Path to the HUC output directory.
    branch_id: str
        Branch ID.
    """

    floods = []
    for filename in glob.glob(f'{huc_dir}/logs/src_calibrations/*_rc_nwm_recurr.csv'):  # Gages and ras2fim
        table = pd.read_csv(filename, low_memory=False)
        floods.append(table[table['levpa_id'].astype(int) == int(branch_id)])
    points_filename = f'{huc_dir}/branches/{branch_id}/user_supplied_n_vals_{branch_id}.csv'
    if os.path.exists(points_filename):  # Flood maps
        floods.append(pd.read_csv(points_filename))
    if not floods:
        return pd.Series(dtype=float)

    return (
        pd.concat([table[['hydroid', 'hand']].astype(float) for table in floods])
        .groupby('hydroid')['hand']
        .max()
    )


def src_adjust_levees(huc_dir: str):
    """
    Adds the flow over levee-protected land to the rating curves, for the stages above the levee crest.

    The protected land (from src/get_leveed_area_volumes.py) is treated as a separate part of the floodplain:
    its flow is calculated with Manning's equation, divided by the calibration factor of the catchment, and
    added to the discharge. Stages up to the crest are not changed. If the calibration data has a higher
    flood than that, the stages up to that flood are not changed either, because the calibration already fits
    them to the observed flows. This runs after the calibration. Otherwise the flow over protected land would
    change the calibration factor, and with it the stages below the crest.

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
        highest_flood = leveed['HydroID'].map(get_highest_floods(huc_dir, branch_id))
        leveed = leveed[~(leveed['Stage'] <= highest_flood)]
        if leveed.empty:
            continue
        # Line up the protected land with the rows of the hydroTable. Other rows are empty.
        leveed = leveed.set_index([leveed['HydroID'], leveed['Stage'].round(4)])
        leveed = leveed.reindex([table['HydroID'], table['stage'].round(4)]).reset_index(drop=True)

        manning_n = pd.to_numeric(table['overbank_n'], errors='coerce').fillna(table['ManningN'])
        wet_area = leveed['Volume (m3)'] / (table['LENGTHKM'] * 1000)
        mean_depth = leveed['Volume (m3)'] / leveed['Area (m2)']
        leveed_discharge = wet_area * mean_depth ** (2 / 3) * table['SLOPE'] ** 0.5 / manning_n

        rows = (leveed_discharge > 0) & (table['discharge_cms'] >= 0)
        calibration = pd.to_numeric(table['calb_coef_final'], errors='coerce').fillna(1)
        table.loc[rows, 'precalb_discharge_cms'] += leveed_discharge[rows]
        table.loc[rows, 'discharge_cms'] += (leveed_discharge / calibration)[rows]
        table.to_csv(table_filename, index=False)

        catchments = table.loc[rows, 'HydroID'].nunique()
        print(f'Branch {branch_id}: added protected land above the levee crest in {catchments} catchments')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Add flow over levee-protected land above the levee crest')
    parser.add_argument('-huc_dir', '--huc_dir', help='Path to HUC directory', required=True, type=str)

    args = vars(parser.parse_args())

    src_adjust_levees(**args)
