#!/usr/bin/env python3

import argparse
import datetime as dt
import logging
import os
import sys
import traceback
import warnings

# from concurrent.futures import ProcessPoolExecutor
from collections import defaultdict
from datetime import datetime
from os.path import join

import geopandas as gpd
import numpy as np
import pandas as pd
from dotenv import load_dotenv

from heal_bridges_osm import flow_lookup, flows_from_hydrotable
from src.utils.shared_functions import cleanup_log_error_warnings_files, setup_file_logger
from utils.io import write_geodataframe
from utils.shared_functions import get_huc_vars


warnings.simplefilter(action='ignore', category=FutureWarning)


load_dotenv('/foss_fim/src/bash_variables.env')

# Sets specific column types as overrides, but defaults to string on the rest
USGS_DTYPES = defaultdict(
    lambda: "string",
    {'feature_id': "Int64", 'HydroID': "Int64", 'dem_elevation': "Float32", 'dem_adj_elevation': "Float32"},
)

# Sets specific column types as overrides, but defaults to string on the rest.
# Only adding overrides to columns that have logic or specific forced type changes.
HYDROTABLE_DTYPES = defaultdict(
    lambda: "string",
    {
        'HydroID': "Int64",
        'branch_id': "Int32",
        'feature_id': "Int64",
        'NextDownID': "Int64",
        'order_': "Int16",
        'Number of Cells': "Int32",
        'SurfaceArea (m2)': "Float32",
        'BedArea (m2)': "Float32",
        'TopWidth (m)': "Float32",
        'LENGTHKM': "Float32",
        'AREASQKM': "Float32",
        'WettedPerimeter (m)': "Float32",
        'HydraulicRadius (m)': "Float32",
        'WetArea (m2)': "Float32",
        'Volume (m3)': "Float32",
        'SLOPE': "Float32",
        'ManningN': "Float32",
        'stage': "Float32",
        'default_discharge_cms': "Float32",
        'default_Volume (m3)': "Float32",
        'default_WetArea (m2)': "Float32",
        'default_HydraulicRadius (m)': "Float32",
        'default_ManningN': "Float32",
        # 'calb_applied': "boolean",  # Let is come in a string
        'precalb_discharge_cms': "Float32",
        'calb_coef_usgs': "Float32",
        'calb_coef_spatial': "Float32",
        'calb_coef_final': "Float32",
        # 'HUC': int,  # let it be a string and it will keep zero padding
        # 'subdiv_applied': "boolean",  # Let is come in a string
        'channel_n': "Float32",
        'overbank_n': "Float32",
        'subdiv_discharge_cms': "Float32",
        'discharge_cms': "Float32",
    },
)

# Sets specific column types as overrides, but defaults to string on the rest
# Most of thes can likely be left at nullable string, unless we want to use logic on those columns here
SRC_CROSSWALKED_DTYPES = defaultdict(
    lambda: "string",
    {
        'branch_id': "Int32",
        'HydroID': "Int64",
        'feature_id': "Int64",
        'Stage': "Float32",
        'Number of Cells': "Int32",
        'SurfaceArea (m2)': "Float32",
        'BedArea (m2)': "Float32",
        'Volume (m3)': "Float32",
        'SLOPE': "Float32",
        'LENGTHKM': "Float32",
        'AREASQKM': "Float32",
        'ManningN': "Float32",
        'NextDownID': "Int64",
        'order_': "Int16",
        'TopWidth (m)': "Float32",
        'WettedPerimeter (m)': "Float32",
        'WetArea (m2)': "Float32",
        'HydraulicRadius (m)': "Float32",
        'Discharge (m3s-1)': "Float32",
        'bankfull_flow': "Float32",
        'Stage_bankfull': "Float32",
        'BedArea_bankfull': "Float32",
        'Volume_bankfull': "Float32",
        'HRadius_bankfull': "Float32",
        'SurfArea_bankfull': "Float32",
        'Volume_chan (m3)': "Float32",
        'BedArea_chan (m2)': "Float32",
        'WettedPerimeter_chan (m)': "Float32",
        'Volume_obank (m3)': "Float32",
        'BedArea_obank (m2)': "Float32",
        'WettedPerimeter_obank (m)': "Float32",
        'channel_n': "Float32",
        'overbank_n': "Float32",
        # 'subdiv_applied': "boolean",   # Let is come in a string
        'WetArea_chan (m2)': "Float32",
        'HydraulicRadius_chan (m)': "Float32",
        'Discharge_chan (m3s-1)': "Float32",
        'Velocity_chan (m/s)': "Float32",
        'WetArea_obank (m2)': "Float32",
        'HydraulicRadius_obank (m)': "Float32",
        'Discharge_obank (m3s-1)': "Float32",
        'Velocity_obank (m/s)': "Float32",
        'Discharge (m3s-1)_subdiv': "Float32",
    },
)

# Sets specific column types as overrides, but defaults to string on the rest
RAS_DTYPES = defaultdict(
    lambda: "string",
    {
        'feature_id': "Int64",
        'HydroID': "Int64",
        'dem_elevation': "Float32",
        'dem_adj_elevation': "Float32",
        'snap_distance': "Float32",
    },
)

# As this is being loaded by Parquet, it has to use the default dict a bit different
BRIDGE_DTYPES = defaultdict(
    lambda: "string",
    {
        'osmid': "Int64",
        'threshold_hand': "Float32",
        'threshold_hand_75': "Float32",
        'feature_id': "Int64",
        'HydroID': "Int64",
        'mainstem': "Int32",
        #     'geometry': object,
    },
)

# Sets specific column types as overrides, but defaults to string on the rest
ROAD_DTYPES = defaultdict(
    lambda: "string",
    {
        'threshold_hand': "Float32",
        'threshold_discharge': "Float32",
        'threshold_hand_ft': "Float32",
        'threshold_discharge_cfs': "Float32",
    },
)

# Sets specific column types as overrides, but defaults to string on the rest
BUILDING_DTYPES = defaultdict(
    lambda: "string",
    {
        'HEIGHT': "Float32",
        'threshold_hand': "Float32",
        'threshold_discharge': "Float32",
        'threshold_hand_ft': "Float32",
        'threshold_discharge_cfs': "Float32",
    },
)


class HucDirectory(object):

    def __init__(self, huc_dir):
        self.huc_dir_path = huc_dir
        self.usgs_elev_table_dfs = []
        self.hydrotable_dfs = []
        self.src_cross_dfs = []
        self.ras_elev_table_dfs = []
        self.bridge_pnts_dfs = []
        self.road_fimpact_dfs = []
        self.building_fimpact_dfs = []

    def _is_branch_valid(self, branch_path, branch):

        # TODO: Dec 2026:
        # Consider updating this or updateing the similar shared_functions which now works with the
        # "successful.txt" to help validate if a branch is valid. It has now been discovered
        # that existance of a hydrotable alone is not sufficent.

        # Returns true if valid, false if not
        # Not all branches complete succesfuly for various reasons.
        # One of the final files created is the hydrotable.
        # If it does not exist, skip this branch for agg.
        is_valid = False
        htable_path = os.path.join(branch_path, f"hydroTable_{branch}.csv")
        if os.path.isfile(htable_path):
            is_valid = True
        return is_valid

    # Might not even need this anymore after we bolt in a new load pattern.
    def iter_branches(self):
        for branch in sorted(os.listdir(join(self.huc_dir_path, 'branches'))):
            branch_path = os.path.join(self.huc_dir_path, 'branches', branch)
            # Double check that the branch has a hydrotable. If not.. the branch is invalid,
            # and likely failed along the way.
            if not self._is_branch_valid(branch_path, branch):
                continue
            yield (branch, branch_path)

    def load_hydrotables(self, branch_path, branch_id):
        # Note: We already validated that this file exists for this branch
        logging.debug(f"Branch {branch_id} : loading branch hydrotable")

        branch_hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
        branch_hydrotable_df = pd.read_csv(
            branch_hydrotable_filename, dtype=HYDROTABLE_DTYPES, engine="pyarrow", dtype_backend="pyarrow"
        )
        if branch_hydrotable_df.empty:
            raise ValueError(f"Branch {branch_id} hydrotable should not be empty")

        # Pre-sort as it helps with performance on filtering and lambdas later
        branch_hydrotable_df = branch_hydrotable_df.sort_values(by=["HydroID", "feature_id", "stage"])

        branch_hydrotable_df['branch_id'] = int(branch_id)
        branch_hydrotable_df['calb_applied'] = branch_hydrotable_df['calb_applied'].fillna("FALSE")
        if 'subdiv_applied' in branch_hydrotable_df.columns:
            branch_hydrotable_df['subdiv_applied'] = branch_hydrotable_df['subdiv_applied'].fillna("FALSE")
        else:
            branch_hydrotable_df['subdiv_applied'] = "FALSE"

        # Also return it so it can be re-used in joins for other tables being loaded.
        return branch_hydrotable_df

    def aggregate_usgs_elev_table(self, branch_path, branch_id):
        usgs_elev_filename = join(branch_path, 'usgs_elev_table.csv')
        if not os.path.isfile(usgs_elev_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading usgs elev file as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading usgs elev file")
        usgs_elev_table = pd.read_csv(usgs_elev_filename, dtype=USGS_DTYPES, engine="pyarrow")
        self.usgs_elev_table_dfs.append(usgs_elev_table)

    def aggregate_src_full_crosswalk(self, branch_path, branch_id):
        src_cross_filename = join(branch_path, f'src_full_crosswalked_{branch_id}.csv')
        if not os.path.isfile(src_cross_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading src full crosswalk as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading src full crosswalk file")
        src_cross = pd.read_csv(src_cross_filename, dtype=SRC_CROSSWALKED_DTYPES, engine="pyarrow")
        src_cross['branch_id'] = int(branch_id)
        self.src_cross_dfs.append(src_cross)

    def aggregate_ras_elev_table(self, branch_path, branch_id):
        ras_elev_filename = join(branch_path, 'ras_elev_table.csv')
        if not os.path.isfile(ras_elev_filename):
            # logging.debug(f"Branch {branch_id} : Skipping loading ras elev as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading ras elev file")
        ras_elev_table = pd.read_csv(ras_elev_filename, dtype=RAS_DTYPES, engine="pyarrow")
        self.ras_elev_table_dfs.append(ras_elev_table)

    def aggregate_bridge_pnts(self, branch_path, branch_id, hydrotable):
        bridge_filename = join(branch_path, f'osm_bridge_centroids_{branch_id}.parquet')
        if not os.path.isfile(bridge_filename):
            # logging.debug(f"Branch {branch_id} : Skipping loading bridge centroids as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading bridge centroids file")
        bridge_pnts = gpd.read_parquet(bridge_filename)
        for col in bridge_pnts.columns:
            if col == bridge_pnts.geometry.name:
                continue
            target_dtype = BRIDGE_DTYPES[col]
            # Optional: guard against empty strings ("") in numeric columns
            if target_dtype in ("Int32", "Int64", "Float32", "Float64"):
                bridge_pnts[col] = pd.to_numeric(bridge_pnts[col], errors="coerce")

        # for col, dtype in BRIDGE_DTYPES.items():
        #     bridge_pnts[col] = bridge_pnts[col].astype(dtype)
        if bridge_pnts.empty:
            logging.warning(
                f"Possible Error: Branch {branch_id} : bridge points file exists"
                " for this branch but it is empty"
            )
            return

        # TODO: Dec 2026: See notes in aggregate_branches_by_huc -> aggregate_building_fimpact about flow_lookup
        bridge_pnts = flows_from_hydrotable(bridge_pnts, hydrotable)
        self.bridge_pnts_dfs.append(bridge_pnts)

    def aggregate_road_fimpacts(self, branch_path, branch_id, hydrotable):
        fimpact_filename = join(branch_path, f'osm_roads_fimpact_{branch_id}.csv')
        if not os.path.isfile(fimpact_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading roads as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading osm roads file")
        fimpact_df = pd.read_csv(fimpact_filename, engine="pyarrow")
        if fimpact_df.empty:
            logging.warning(
                f"Branch {branch_id} : roads file exists for this branch but it is empty (perfectly fine)"
            )
            return

        # make sure to remove any road with threshold hand greater than 25m (the max available in HydroTable)
        # these roads are assumed to be non-inundated. so no need to process them further.
        fimpact_df = fimpact_df[fimpact_df['threshold_hand'] < 25]

        if not fimpact_df.empty:
            # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
            # hydrotable = pd.read_csv(hydrotable_filename, dtype=HYDROTABLE_DTYPES, engine="pyarrow")

            # TODO: Dec 2026: See notes in aggregate_branches_by_huc -> aggregate_building_fimpact about flow_lookup
            fimpact_df['threshold_discharge'] = fimpact_df.apply(
                lambda row: flow_lookup(row.threshold_hand, row.HydroID, hydrotable), axis=1
            )

            # Convert stages and dischrages to ft and cfs respectively
            fimpact_df['threshold_hand_ft'] = fimpact_df['threshold_hand'] * 3.28084
            fimpact_df['threshold_discharge_cfs'] = fimpact_df['threshold_discharge'] * 35.3147

            self.road_fimpact_dfs.append(fimpact_df)
        else:
            logging.debug(f"Branch {branch_id} : There is no road data to process after filtering threshold")

    def aggregate_building_fimpacts(self, branch_path, branch_id, hydrotable):
        # logging.debug(f"buildings for {branch_id} - start")
        fimpact_filename = join(branch_path, f'buildings_fimpact_{branch_id}.csv')
        if not os.path.isfile(fimpact_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading buildings as file does not exist")
            return

        logging.debug(f"Branch {branch_id} : loading osm buildings file")
        fimpact_df = pd.read_csv(fimpact_filename, engine="pyarrow")
        if fimpact_df.empty:
            logging.warning(
                f"Possible Error: Branch {branch_id} : buildings file exists"
                " for this branch but it is empty"
            )
            return

        # logging.debug(f"buildings for {branch_id} - after read")
        # make sure to remove any building with threshold hand greater than 25m (the max available in HydroTable)
        # these building are assumed to be non-inundated. so no need to process them further.
        fimpact_df = fimpact_df[fimpact_df['threshold_hand'] < 25]
        # logging.debug(f"buildings for {branch_id} - after threshold")

        if not fimpact_df.empty:
            # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
            # hydrotable = pd.read_csv(hydrotable_filename, dtype=HYDROTABLE_DTYPES, engine="pyarrow")

            '''
            The old code will be slow, not because of np.interp, but because of df.apply() and repeated filtering/sorting inside the loop.
            Right now, for every single row in fimpact_df, your code is scanning the entire hydrotable DataFrame (hydroTable.HydroID == hydroid), copying a slice, sorting it, and then running np.interp on a single scalar value.
            You can make this 10x to 100x faster by pre-sorting once and grouping by HydroID so each lookup table is only sliced once and np.interp processes all stages for a given HydroID in a single vectorized call.
            '''

            # fimpact_df['threshold_discharge'] = fimpact_df.apply(
            #     lambda row: flow_lookup(row.threshold_hand, row.HydroID, hydrotable), axis=1
            # )

            # TODO: Dec 2026: bolt this back into heal_bridges_osm.py.flow_lookup.
            # for now, just put the updated version here.

            # also adjust for roads and bridges likely too.

            # Pre-group into a dictionary of fast NumPy arrays (avoids repeated DataFrame filtering)
            lookup_dict = {
                hydroid: (group["stage"].to_numpy(), group["discharge_cms"].to_numpy())
                for hydroid, group in hydrotable.groupby("HydroID", sort=False)
            }

            # Group fimpact_df by HydroID so np.interp runs on batches of values instead of 1 by 1
            results = []
            for hydroid, group in fimpact_df.groupby("HydroID", sort=False):
                if hydroid in lookup_dict:
                    xp, fp = lookup_dict[hydroid]
                    # Vectorized interpolation for all rows sharing this HydroID at once
                    flows = np.interp(group["threshold_hand"].to_numpy(), xp, fp)
                else:
                    flows = np.full(len(group), np.nan)

                results.append(pd.Series(flows, index=group.index))

            # Assign back cleanly aligned to the original index
            fimpact_df["threshold_discharge"] = pd.concat(results)

            # Convert stages and dischrages to ft and cfs respectively
            fimpact_df['threshold_hand_ft'] = fimpact_df['threshold_hand'] * 3.28084
            fimpact_df['threshold_discharge_cfs'] = fimpact_df['threshold_discharge'] * 35.3147

            # self.building_fimpact_dfs = pd.concat([self.building_fimpact_dfs, fimpact_df])
            self.building_fimpact_dfs.append(fimpact_df)
        else:
            logging.debug(
                f"Branch {branch_id} : There is no building data to process after filtering threshold"
            )

    def agg_function(
        self,
        usgs_elev_flag,
        hydro_table_flag,
        src_cross_flag,
        ras_elev_flag,
        bridge_flag,
        road_flag,
        building_flag,
        huc_id,
    ):
        ## ---------------------
        '''
        Dec 2026: Redesigned.
        Orig way:
            - iterate each branch, loading up its hydrotables, bridge data, etc.
            - For each branch loop, memory was increasing for each object type (bridge, usgs, etc)
            - At the end, we fundamentallly have every hydrotable, crosswalk, bridge, etc for the entire huc
              which is a lot of memory.
        New way:
            - For each type, iterate each branch, loading each df as a list of dataframes, then pd.contact the
              list of df's, save off the file, release the memory and continue.
              ie) fully process usgs_rating_curves, crosswalk and ras2fim one at a time.
            - BUT.. With bridges, roads and buildings all need to use the branch hydrotable to calc its
              dataset, we do not want to keep reloading a branch hydrotable seperately to process each
              of the three one at a time. We need to load the branch hydrotable once, pass it to bridges,
              roads, buildings, which means we can not really process just one type such as bridges one
              at a time.
            - Eventually, we can move the processing with the hydrotable somewhere back in the run_by_branch
              files, so that this agg script, simply agg's and does not do any processing against an HT

        Reminder: Avoid using pd.concat inside any for loop. It means the memory allocation has to be rebuilt every
              single loop. Far faster way is to but just build up a list of the loaded dfs per branch, then
              concat them all at one big pd.concat call. We use this pattern in a number of places throughout
              our code as we did here for all but buildings (now fixed)

        '''
        # TODO: Dec 7, 2026: Change bridge, roads and buildings to be fully processed when each branch is being processed
        # to sort out the hydrotable crossover (if possible). Bridges might need some processing here that has to be
        # done at the HUC level, but it appears roads and buildings at the branch level.
        # Leaving this page, to purely aggregate and not do any processing.
        # It will make far better uses of resources as it shifts processing for those into each of their own
        # branch bash parallelized processing.

        # For usgs_elev, ras2fim and crosswalk, processes each type one at a time, each iterating their branches
        # to lower the memory needs.
        # Iterate all branches, build up the list of usgs_elev df's, and save and let that memory go
        if usgs_elev_flag:
            for branch_id, branch_path in self.iter_branches():
                self.aggregate_usgs_elev_table(branch_path, branch_id)

            usgs_elev_table_file = join(self.huc_dir_path, 'usgs_elev_table.csv')
            if os.path.isfile(usgs_elev_table_file):
                os.remove(usgs_elev_table_file)
            if len(self.usgs_elev_table_dfs) > 0:
                agg_usgs = pd.concat(self.usgs_elev_table_dfs, ignore_index=True)
                agg_usgs.to_csv(usgs_elev_table_file, index=False)
                logging.debug(f"Saved: {usgs_elev_table_file}")

        # Iterate all branches, build up the list of crosswalk df's, and save and let that memory go
        if src_cross_flag:
            for branch_id, branch_path in self.iter_branches():
                self.aggregate_src_full_crosswalk(branch_path, branch_id)

            src_crosswalk_file = join(self.huc_dir_path, 'src_full_crosswalked.csv')
            if os.path.isfile(src_crosswalk_file):
                os.remove(src_crosswalk_file)
            if len(self.src_cross_dfs) > 0:
                agg_src_cross = pd.concat(self.src_cross_dfs, ignore_index=True)
                agg_src_cross.to_csv(src_crosswalk_file, index=False)
                logging.debug(f"Saved: {src_crosswalk_file}")

        # Iterate all branches, build up the list of ras2fim df's, and save and let that memory go
        if ras_elev_flag:
            for branch_id, branch_path in self.iter_branches():
                self.aggregate_ras_elev_table(branch_path, branch_id)

            ras_elev_table_file = join(self.huc_dir_path, 'ras_elev_table.csv')
            if os.path.isfile(ras_elev_table_file):
                os.remove(ras_elev_table_file)
            if len(self.ras_elev_table_dfs) > 0:
                agg_ras_elev = pd.concat(self.ras_elev_table_dfs, ignore_index=True)
                agg_ras_elev.to_csv(ras_elev_table_file, index=False)
                logging.debug(f"Saved: {ras_elev_table_file}")

        # bridges, roads and buildings use the hydrotable for addition processing.
        # This means all need hydrotables in all situtations. But, it is possible to have a roads flag for example
        # but not the hydrotable flag which would mean load the hydrotable for each branch, process it with the road
        # data but do not agg and save the hydrotable as it is not needed. More/so of a testing option.
        if any((hydro_table_flag, bridge_flag, road_flag, building_flag)):
            # try catch and its own log file output in error only.
            for branch_id, branch_path in self.iter_branches():
                logging.debug(f"--- Start Processing branch: {branch_id}")
                # This helps stop reloading the hydrotables per type per branch. ie)  bridges, roads, buildings all use
                # Not all types need it, but many do.
                logging.debug("start loading hydrotable")
                branch_hydrotable_df = self.load_hydrotables(branch_path, branch_id)

                ## Other aggregate funtions can go here
                # Why still a switch for hydro_table_flag? we might want to test just one thing such
                # as bridge and not re-agg the ht.
                if hydro_table_flag:
                    # See note above "any", we do not not automatically need to agg and save the HUC level HT.
                    self.hydrotable_dfs.append(branch_hydrotable_df)

                if bridge_flag:
                    # self.aggregate_bridge_pnts(branch_path, branch_id)
                    self.aggregate_bridge_pnts(branch_path, branch_id, branch_hydrotable_df)
                if road_flag:
                    # self.aggregate_road_fimpacts(branch_path, branch_id)
                    self.aggregate_road_fimpacts(branch_path, branch_id, branch_hydrotable_df)
                if building_flag:
                    # self.aggregate_building_fimpacts(branch_path, branch_id)
                    self.aggregate_building_fimpacts(branch_path, branch_id, branch_hydrotable_df)

                logging.debug(f"--- End Processing branch: {branch_id}")

        # Save the aggregated table data
        if hydro_table_flag:
            hydrotable_file = join(self.huc_dir_path, 'hydrotable.csv')
            if os.path.isfile(hydrotable_file):
                os.remove(hydrotable_file)

            if len(self.hydrotable_dfs) > 0:
                agg_hydrotable = pd.concat(self.hydrotable_dfs, ignore_index=True)

                # TODO: Jun 2025: Rename poorly named columns like SurfaceArea (m2)
                # and go though all tools removing csv orfeather in favour of parquet
                # (keep an eye on LoFI/Prob code)

                # Streamline inundation downstream
                # some columns like Bathymetry_source are always string even on load of the files
                # but we cast some to make sure (notice feature_id and huc for example?)
                # TODO: Jun 2025: branch_id should become string for consistency
                col_types = {
                    "HUC": "string",
                    "branch_id": int,
                    "feature_id": "string",
                    "HydroID": "string",
                    "stage": "Float32",
                    "discharge_cms": "Float32",
                    "SurfaceArea (m2)": int,
                    "LakeID": "string",
                }
                htable_req_cols = [
                    "HUC",
                    "branch_id",
                    "feature_id",
                    "HydroID",
                    "stage",
                    "discharge_cms",
                    "SurfaceArea (m2)",
                    "LakeID",
                    "Bathymetry_source",
                ]
                agg_hydrotable.to_csv(hydrotable_file, index=False)
                logging.debug(f"Saved: {hydrotable_file}")

                # TODO: Oct 2026: Why are we reseting the index? We really do not need it
                #    Do we even need a temp_df? or just reset the col types earlier?
                temp_df = agg_hydrotable.reset_index()

                temp_df = temp_df[htable_req_cols].astype(col_types)

                # TODO: Oct 2026: We will be getting out of the feather biz, switching to parquet
                temp_df.to_feather(hydrotable_file.replace('.csv', '.feather'))
                logging.debug(f"Saved: {hydrotable_file.replace('.csv', '.feather')}")

                # Note: with using the hydroid and feature_id as indexes which has huge performance
                # gains, especially for HydroVIS, it will change a bit of how we work and view that data.
                # We will end using a lot more df.query commands instead of loc and iloc.
                # Note: Indexes are not columns and you cant use them quite the same way. Watch for
                # datatypes above.
                # example usage:
                #       Good:       df.query("feature_id == '10926557'")
                #       Won't work: df.loc[df["feature_id"] == '10926557']
                temp_df = temp_df.sort_values(['HydroID', 'feature_id', 'discharge_cms'])
                temp_df = temp_df.set_index(['HydroID', 'feature_id'])
                temp_df.to_parquet(
                    hydrotable_file.replace('.csv', '.parquet'),
                    compression='zstd',
                    index=True,
                    write_page_checksum=True,
                    write_page_index=True,
                )
                logging.debug(f"Saved: {hydrotable_file.replace('.csv', '.parquet')}")
                self.hydrotable_dfs = None

        if bridge_flag:
            bridge_pnts_file = join(self.huc_dir_path, 'osm_bridge_centroids.parquet')
            if os.path.isfile(bridge_pnts_file):
                os.remove(bridge_pnts_file)

            if len(self.bridge_pnts_dfs) > 0:

                # Just making things shorter so they are easier to read
                bridge_pnts = pd.concat(self.bridge_pnts_dfs, ignore_index=True)

                # TODO: Dec 2026: humm... is this better to move to processing at the branch level?
                # Maybe / Maybe not, might depend on where point are in relation to other branches
                # or overlap to branch 0.
                if not bridge_pnts.empty:  # possible when debugging
                    # Use branch 0 to get the feature_id each bridge crosses
                    b0 = bridge_pnts.loc[bridge_pnts.branch == '0', ['osmid', 'feature_id']]
                    b0 = b0.rename(columns={'feature_id': 'crossing_feature_id'})
                    bridge_pnts = bridge_pnts.merge(b0, on='osmid', how='left')
                    # Remove bridge points that have the same osmid and feature_id
                    g = bridge_pnts.groupby(['osmid', 'feature_id'])['threshold_discharge'].transform('min')
                    bridge_pnts = bridge_pnts.copy()[(bridge_pnts['threshold_discharge'] == g)]
                    # Set backwater bridge sites
                    bridge_pnts['is_backwater'] = 0
                    c = bridge_pnts.groupby(['osmid'])['feature_id'].transform('count')
                    bridge_pnts.loc[
                        (c > 1) & (bridge_pnts.feature_id != bridge_pnts.crossing_feature_id), 'is_backwater'
                    ] = 1
                    # Write file
                    bridge_pnts = bridge_pnts.astype(BRIDGE_DTYPES, errors='ignore')

                    # Set the CRS if it is not already set
                    if bridge_pnts.crs is None:
                        bridge_pnts = bridge_pnts.set_crs(get_huc_vars(huc_id)['crs'])
                    write_geodataframe(bridge_pnts, bridge_pnts_file, index=False)
                    logging.debug(f"Saved: {bridge_pnts_file}")
            else:
                logging.debug("No bridge_pnts_dfs were found")

        if road_flag:
            roads_fimpact_file = join(self.huc_dir_path, 'osm_roads_fimpact.csv')
            if os.path.isfile(roads_fimpact_file):
                os.remove(roads_fimpact_file)

            if len(self.road_fimpact_dfs) > 0:
                agg_road_fimpact = pd.concat(self.road_fimpact_dfs, ignore_index=True)
                agg_road_fimpact = agg_road_fimpact.astype(ROAD_DTYPES, errors='raise')

                agg_road_fimpact.to_csv(roads_fimpact_file, index=False)
                logging.debug(f"Saved: {roads_fimpact_file}")
            else:
                logging.debug("No road_fimpact_dfs were found")

        if building_flag:
            buildings_fimpact_file = join(self.huc_dir_path, 'buildings_fimpact.csv')
            if os.path.isfile(buildings_fimpact_file):
                os.remove(buildings_fimpact_file)

            if len(self.building_fimpact_dfs) > 0:
                # if not self.building_fimpact_dfs.empty:
                agg_buildings_fimpact = pd.concat(self.building_fimpact_dfs, ignore_index=True)
                agg_buildings_fimpact = agg_buildings_fimpact.astype(BUILDING_DTYPES, errors='raise')

                agg_buildings_fimpact.to_csv(buildings_fimpact_file, index=False)
                logging.debug(f"Saved: {buildings_fimpact_file}")
            else:
                logging.debug("No building_fimpact_dfs were found")


def aggregate_by_huc(
    huc_dir,
    usgs_elev_flag,
    hydro_table_flag,
    src_cross_flag,
    ras_elev_flag,
    bridge_flag,
    road_flag,
    building_flag,
):
    assert os.path.isdir(huc_dir), f'{huc_dir} is not a valid directory'

    ## -------- Set up logging -------------
    log_file_prefix = "agg_by_huc_"
    if usgs_elev_flag:
        log_file_prefix += "_elev"
    if hydro_table_flag:
        log_file_prefix += "_hydro"
    if src_cross_flag:
        log_file_prefix += "_src_cross"
    if ras_elev_flag:
        log_file_prefix += "_ras"
    if bridge_flag:
        log_file_prefix += "_bridge"
    if road_flag:
        log_file_prefix += "_road"
    if building_flag:
        log_file_prefix += "_building"

    local_vals = locals()

    log_dir = os.path.join(huc_dir, "logs", "src_calibrations")
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)
    # log_file = setup_file_logger(log_dir, log_file_name)
    # print(f"Aggregate branches to huc logs saved to {log_file}")
    setup_file_logger(log_dir, log_file_prefix)

    overall_start_dt = datetime.now(dt.timezone.utc)
    logging.debug(f"Agg branches to huc Started: {overall_start_dt.strftime("%m/%d/%Y %H:%M:%S")}")
    logging.debug(f"Args submitted were: {local_vals}")

    # get hucnumber
    huc_id = os.path.basename(os.path.normpath(huc_dir))
    try:
        huc_dir_obj = HucDirectory(huc_dir)
        huc_dir_obj.agg_function(
            usgs_elev_flag,
            hydro_table_flag,
            src_cross_flag,
            ras_elev_flag,
            bridge_flag,
            road_flag,
            building_flag,
            huc_id,
        )
    except Exception:
        logging.critical("-----------------------")
        logging.critical(f" huc_id {huc_id} has an error in aggregate branches to huc.")
        logging.critical(traceback.format_exc())
        sys.exit(1)
    finally:
        overall_end_dt = datetime.now(dt.timezone.utc)
        duration = overall_end_dt - overall_start_dt
        logging.debug(
            f"Agg branches to huc ended: {overall_end_dt.strftime('%m/%d/%Y %H:%M:%S')}"
            f"  - Duration: {str(duration).split('.')[0]}"
        )
        cleanup_log_error_warnings_files(log_dir, log_file_prefix)  # removes empty error/warning files


if __name__ == '__main__':
    # Note: This processing is done here for all hucs and branches at once instead of
    # at each individual huc processing due to some hydrotable's being adjusted
    # in post processing.

    parser = argparse.ArgumentParser(description='Aggregates usgs_elev_table.csv at the HUC level')
    parser.add_argument('-huc-dir', '--huc-dir', help='HUC Directory', required=True)
    # parser.add_argument('-i', '--hucNumber', help='hucNumber to be postprocessed', required=False)
    parser.add_argument(
        '-elev',
        '--usgs-elev-flag',
        help='Perform aggregate on branch usgs elev tables',
        required=False,
        default=False,
        action='store_true',
    )
    parser.add_argument(
        '-htable',
        '--hydro-table-flag',
        help='Perform aggregate on branch hydrotables',
        required=False,
        default=False,
        action='store_true',
    )
    parser.add_argument(
        '-src',
        '--src-cross-flag',
        help='Perform aggregate on branch src crosswalk files',
        required=False,
        default=False,
        action='store_true',
    )
    parser.add_argument(
        '-ras',
        '--ras-elev-flag',
        help='Perform aggregate on branch ras2fim elev tables',
        required=False,
        default=False,
        action='store_true',
    )
    parser.add_argument(
        '-bridge',
        '--bridge-flag',
        help='Perform aggregate on branch bridge centroid files',
        required=False,
        default=False,
        action='store_true',
    )
    parser.add_argument(
        '-road',
        '--road-flag',
        help='Perform aggregate on branch roads fimpact files',
        required=False,
        default=False,
        action='store_true',
    )

    parser.add_argument(
        '-building',
        '--building-flag',
        help='Perform aggregate on branch buildings fimpact files',
        required=False,
        default=False,
        action='store_true',
    )

    args = vars(parser.parse_args())
    aggregate_by_huc(**args)
