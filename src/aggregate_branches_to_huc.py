#!/usr/bin/env python3

import argparse
import datetime as dt
import logging
import os
import traceback
import warnings
import sys

# from concurrent.futures import ProcessPoolExecutor
from datetime import datetime
from os.path import join

import geopandas as gpd
import numpy as np
import pandas as pd
from dotenv import load_dotenv

from heal_bridges_osm import flow_lookup, flows_from_hydrotable
from src.utils.shared_functions import setup_file_logger
from utils.io import write_geodataframe
from utils.shared_functions import get_huc_vars

warnings.simplefilter(action='ignore', category=FutureWarning)


load_dotenv('/foss_fim/src/bash_variables.env')

class HucDirectory(object):

    # TODO: Nov 2026: limit_branches does not appear to be used. Remove it?
    def __init__(self, huc_dir, limit_branches=[]):
        # self.fim_directory = fim_directory
        # self.huc_dir_path = join(fim_directory, huc_id)
        self.huc_dir_path = huc_dir
        self.limit_branches = limit_branches

        self.usgs_dtypes = {
            'location_id': str,
            'nws_lid': str,
            'feature_id': int,
            'HydroID': int,
            'levpa_id': str,
            'dem_elevation': float,
            'dem_adj_elevation': float,
            'order_': str,
            'LakeID': object,
            'HUC8': str,
            'snap_distance': float,
        }
        self.usgs_elev_table_dfs = []

        self.hydrotable_dtypes = {
            'HydroID': int,
            'branch_id': int,
            'feature_id': int,
            'NextDownID': int,
            'order_': int,
            'Number of Cells': int,
            'SurfaceArea (m2)': float,
            'BedArea (m2)': float,
            'TopWidth (m)': float,
            'LENGTHKM': float,
            'AREASQKM': float,
            'WettedPerimeter (m)': float,
            'HydraulicRadius (m)': float,
            'WetArea (m2)': float,
            'Volume (m3)': float,
            'SLOPE': float,
            'ManningN': float,
            'stage': float,
            'default_discharge_cms': float,
            'default_Volume (m3)': float,
            'default_WetArea (m2)': float,
            'default_HydraulicRadius (m)': float,
            'default_ManningN': float,
            'calb_applied': bool,
            'last_updated': str,
            'submitter': str,
            'obs_source': str,
            'precalb_discharge_cms': float,
            'calb_coef_usgs': float,
            'calb_coef_spatial': float,
            'calb_coef_final': float,
            'HUC': int,
            'LakeID': int,
            'subdiv_applied': bool,
            'channel_n': float,
            'overbank_n': float,
            'subdiv_discharge_cms': float,
            'discharge_cms': float,
        }
        self.hydrotable_dfs = []

        self.src_crosswalked_dtypes = {
            'branch_id': int,
            'HydroID': int,
            'feature_id': int,
            'Stage': float,
            'Number of Cells': int,
            'SurfaceArea (m2)': float,
            'BedArea (m2)': float,
            'Volume (m3)': float,
            'SLOPE': float,
            'LENGTHKM': float,
            'AREASQKM': float,
            'ManningN': float,
            'NextDownID': int,
            'order_': int,
            'TopWidth (m)': float,
            'WettedPerimeter (m)': float,
            'WetArea (m2)': float,
            'HydraulicRadius (m)': float,
            'Discharge (m3s-1)': float,
            'bankfull_flow': float,
            'Stage_bankfull': float,
            'BedArea_bankfull': float,
            'Volume_bankfull': float,
            'HRadius_bankfull': float,
            'SurfArea_bankfull': float,
            'bankfull_proxy': str,
            'Volume_chan (m3)': float,
            'BedArea_chan (m2)': float,
            'WettedPerimeter_chan (m)': float,
            'Volume_obank (m3)': float,
            'BedArea_obank (m2)': float,
            'WettedPerimeter_obank (m)': float,
            'channel_n': float,
            'overbank_n': float,
            'subdiv_applied': bool,
            'WetArea_chan (m2)': float,
            'HydraulicRadius_chan (m)': float,
            'Discharge_chan (m3s-1)': float,
            'Velocity_chan (m/s)': float,
            'WetArea_obank (m2)': float,
            'HydraulicRadius_obank (m)': float,
            'Discharge_obank (m3s-1)': float,
            'Velocity_obank (m/s)': float,
            'Discharge (m3s-1)_subdiv': float,
        }
        self.src_cross_dfs = []

        self.ras_dtypes = {
            'location_id': str,
            'nws_lid': str,
            'feature_id': int,
            'HydroID': int,
            'levpa_id': str,
            'dem_elevation': float,
            'dem_adj_elevation': float,
            'order_': str,
            'LakeID': object,
            'HUC8': str,
            'snap_distance': float,
        }
        self.ras_elev_table_dfs = []

        self.bridge_dtypes = {
            'osmid': int,
            'name': str,
            'threshold_hand': float,
            'threshold_hand_75': float,
            'has_lidar_tif': str,
            'feature_id': int,
            'HydroID': int,
            'order_': str,
            'branch': str,
            'mainstem': int,
            'geometry': object,
        }
        self.bridge_pnts_dfs = []

        self.road_dtypes = {
            'osmid': str,
            'highway': str,
            'name': str,
            'huc8': str,
            'osmid_catchid': str,
            'HydroID': str,
            'feature_id': str,
            'order_': str,
            'branch': str,
            'threshold_hand': float,
            'threshold_discharge': float,
            'threshold_hand_ft': float,
            'threshold_discharge_cfs': float,
        }
        self.road_fimpact_dfs = []

        self.building_dtypes = {
            'UUID': str,
            'HEIGHT': float,
            'OCC_CLS': str,
            'SOURCE': str,
            'VAL_METHOD': str,
            'huc8': str,
            'HydroID': str,
            'feature_id': str,
            'branch': str,
            'threshold_hand': float,
            'threshold_discharge': float,
            'threshold_hand_ft': float,
            'threshold_discharge_cfs': float,
        }
        # self.agg_building_fimpact = pd.DataFrame(columns=list(self.building_dtypes.keys()))
        self.building_fimpact_dfs = []

    def _is_branch_valid(self, branch_path, branch):
        # Returns true if valid, false if not
        # Not all branches complete succesfuly for various reasons.
        # One of the final files created is the hydrotable.
        # If it does not exist, skip this branch for agg.
        is_valid = False
        htable_path = os.path.join(branch_path, f"hydroTable_{branch}.csv" )
        if os.path.isfile(htable_path):
            is_valid = True
        return is_valid

    # TODO: Nov 2026: limit_branches does not appear to be used. Remove it? What was the intent?
    # Might not even need this anymore with the new load pattern.
    def iter_branches(self):
        if len(self.limit_branches) > 0:
            for branch in self.limit_branches:
                branch_path = os.path.join(self.huc_dir_path, 'branches', branch)
                if not self._is_branch_valid(branch_path, branch):
                    continue
                yield (branch, branch_path)

        else:
            for branch in sorted(os.listdir(join(self.huc_dir_path, 'branches'))):
                branch_path = os.path.join(self.huc_dir_path, 'branches', branch)
                if not self._is_branch_valid(branch_path, branch):
                    continue
                yield (branch, branch_path)

    def aggregate_usgs_elev_table(self, branch_path, branch_id):
        usgs_elev_filename = join(branch_path, 'usgs_elev_table.csv')
        if not os.path.isfile(usgs_elev_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading usgs elev file as file does not exist")
            return

        usgs_elev_table = pd.read_csv(usgs_elev_filename, dtype=self.usgs_dtypes)
        self.usgs_elev_table_dfs.append(usgs_elev_table)

    # def aggregate_hydrotables(self, branch_path, branch_id):
    def aggregate_hydrotables(self, branch_id, hydrotable):
        # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
        # if not os.path.isfile(hydrotable_filename):
        #     return

        # hydrotable = pd.read_csv(hydrotable_filename, dtype=self.hydrotable_dtypes)
        hydrotable['branch_id'] = int(branch_id)
        hydrotable['calb_applied'] = hydrotable['calb_applied'].fillna(False)
        if 'subdiv_applied' in hydrotable.columns:
            hydrotable['subdiv_applied'] = hydrotable['subdiv_applied'].fillna(False)
        else:
            hydrotable['subdiv_applied'] = False
        self.hydrotable_dfs.append(hydrotable)

    def aggregate_src_full_crosswalk(self, branch_path, branch_id):
        src_cross_filename = join(branch_path, f'src_full_crosswalked_{branch_id}.csv')
        if not os.path.isfile(src_cross_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading src full crosswalk as file does not exist")
            return

        src_cross = pd.read_csv(src_cross_filename, dtype=self.src_crosswalked_dtypes)
        src_cross['branch_id'] = int(branch_id)
        self.src_cross_dfs.append(src_cross)

    def aggregate_ras_elev_table(self, branch_path, branch_id):
        ras_elev_filename = join(branch_path, 'ras_elev_table.csv')
        if not os.path.isfile(ras_elev_filename):
            # logging.debug(f"Branch {branch_id} : Skipping loading ras elev as file does not exist")
            return

        ras_elev_table = pd.read_csv(ras_elev_filename, dtype=self.ras_dtypes)
        self.ras_elev_table_dfs.append(ras_elev_table)

    def aggregate_bridge_pnts(self, branch_path, branch_id, hydrotable):
        bridge_filename = join(branch_path, f'osm_bridge_centroids_{branch_id}.parquet')
        if not os.path.isfile(bridge_filename):
            # logging.debug(f"Branch {branch_id} : Skipping loading bridge centroids as file does not exist")
            return

        bridge_pnts = gpd.read_parquet(bridge_filename)
        for col, dtype in self.bridge_dtypes.items():
            bridge_pnts[col] = bridge_pnts[col].astype(dtype)
        if bridge_pnts.empty:
            logging.warning(f"Possible Error: Branch {branch_id} : bridge points file exists"
                            " for this branch but it is empty")

        # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
        # hydrotable = pd.read_csv(hydrotable_filename, dtype=self.hydrotable_dtypes)
        # Get the flows for each stage
        
        # TODO: Dec 2026: See notes in aggregate_branches_by_huc -> aggregate_building_fimpact about flow_lookup

        bridge_pnts = flows_from_hydrotable(bridge_pnts, hydrotable)
        self.bridge_pnts_dfs.append(bridge_pnts)

    # def aggregate_road_fimpacts(self, branch_path, branch_id):
    def aggregate_road_fimpacts(self, branch_path, branch_id, hydrotable):
        fimpact_filename = join(branch_path, f'osm_roads_fimpact_{branch_id}.csv')
        if not os.path.isfile(fimpact_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading roads as file does not exist")
            return

        fimpact_df = pd.read_csv(fimpact_filename)
        if fimpact_df.empty:
            logging.warning(f"Possible Error: Branch {branch_id} : roads file exists"
                            " for this branch but it is empty")
            return

        # make sure to remove any road with threshold hand greater than 25m (the max available in HydroTable)
        # these roads are assumed to be non-inundated. so no need to process them further.
        fimpact_df = fimpact_df[fimpact_df['threshold_hand'] < 25]

        if not fimpact_df.empty:
            # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
            # hydrotable = pd.read_csv(hydrotable_filename, dtype=self.hydrotable_dtypes)

            # TODO: Dec 2026: See notes in aggregate_branches_by_huc -> aggregate_building_fimpact about flow_lookup
            fimpact_df['threshold_discharge'] = fimpact_df.apply(
                lambda row: flow_lookup(row.threshold_hand, row.HydroID, hydrotable), axis=1
            )

            # Convert stages and dischrages to ft and cfs respectively
            fimpact_df['threshold_hand_ft'] = fimpact_df['threshold_hand'] * 3.28084
            fimpact_df['threshold_discharge_cfs'] = fimpact_df['threshold_discharge'] * 35.3147

            self.road_fimpact_dfs.append(fimpact_df)

    # def aggregate_building_fimpacts(self, branch_path, branch_id):
    def aggregate_building_fimpacts(self, branch_path, branch_id, hydrotable):
        logging.debug(f"buildings for {branch_id} - start")
        fimpact_filename = join(branch_path, f'buildings_fimpact_{branch_id}.csv')
        if not os.path.isfile(fimpact_filename):
            logging.debug(f"Branch {branch_id} : Skipping loading buildings as file does not exist")
            return

        fimpact_df = pd.read_csv(fimpact_filename)
        if fimpact_df.empty:
            logging.warning(f"Possible Error: Branch {branch_id} : buildings file exists"
                            " for this branch but it is empty")
            return

        logging.debug(f"buildings for {branch_id} - after read")
        # make sure to remove any building with threshold hand greater than 25m (the max available in HydroTable)
        # these building are assumed to be non-inundated. so no need to process them further.
        fimpact_df = fimpact_df[fimpact_df['threshold_hand'] < 25]
        logging.debug(f"buildings for {branch_id} - after threshold")

        if not fimpact_df.empty:
            # hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
            # hydrotable = pd.read_csv(hydrotable_filename, dtype=self.hydrotable_dtypes)

            '''
            Yes, this code will be slow, not because of np.interp, but because of df.apply() and repeated filtering/sorting inside the loop.
            Right now, for every single row in fimpact_df, your code is scanning the entire hydrotable DataFrame (hydroTable.HydroID == hydroid), copying a slice, sorting it, and then running np.interp on a single scalar value.
            You can make this 10x to 100x faster by pre-sorting once and grouping by HydroID so each lookup table is only sliced once and np.interp processes all stages for a given HydroID in a single vectorized call.
            '''
            
            # fimpact_df['threshold_discharge'] = fimpact_df.apply(
            #     lambda row: flow_lookup(row.threshold_hand, row.HydroID, hydrotable), axis=1
            # )

            # TODO: Dec 2026: bolt this back into heal_bridges_osm.py.flow_lookup. 
            # for now, just put the updated version here.

            # also adjust for roads and bridges likely too.

            # 1. Pre-sort the entire hydrotable once before the loop
            hydrotable_sorted = hydrotable.sort_values(by=["HydroID", "feature_id", "stage"])

            # 2. Pre-group into a dictionary of fast NumPy arrays (avoids repeated DataFrame filtering)
            lookup_dict = {
                hydroid: (group["stage"].to_numpy(), group["discharge_cms"].to_numpy())
                for hydroid, group in hydrotable_sorted.groupby("HydroID", sort=False)
            }

            # 3. Group fimpact_df by HydroID so np.interp runs on batches of values instead of 1 by 1
            results = []
            for hydroid, group in fimpact_df.groupby("HydroID", sort=False):
                if hydroid in lookup_dict:
                    xp, fp = lookup_dict[hydroid]
                    # Vectorized interpolation for all rows sharing this HydroID at once
                    flows = np.interp(group["threshold_hand"].to_numpy(), xp, fp)
                else:
                    flows = np.full(len(group), np.nan)
                    
                results.append(pd.Series(flows, index=group.index))

            # 4. Assign back cleanly aligned to the original index
            fimpact_df["threshold_discharge"] = pd.concat(results)

            logging.debug(f"buildings for {branch_id} - after flow lookup")

            # Convert stages and dischrages to ft and cfs respectively
            fimpact_df['threshold_hand_ft'] = fimpact_df['threshold_hand'] * 3.28084
            fimpact_df['threshold_discharge_cfs'] = fimpact_df['threshold_discharge'] * 35.3147

            # self.building_fimpact_dfs = pd.concat([self.building_fimpact_dfs, fimpact_df])
            self.building_fimpact_dfs.append(fimpact_df)

            logging.debug(f"buildings for {branch_id} - after concat lookup")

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
            - For each type, iterate each branch, loading each df into a master df, then pd.contact the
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

        # Dec 2026: For now, this is processing each branch one at a time, see notes above about
        # changing this so the bridge, road, building is already fully processed in run_by_branch
        # and this simply aggregates. Once that is changed, we can reduce memory needs and
        # use the same pattern as usgs, ras2fim and crosswalk
        if hydro_table_flag or bridge_flag or road_flag or building_flag:
            # try catch and its own log file output in error only.
            for branch_id, branch_path in self.iter_branches():
                logging.debug(f"--- Start Processing branch: {branch_id}")
                # This helps stop reloading the hydrotables per type per branch. ie)  bridges, roads, buildings all use
                # Not all types need it, but many do.
                logging.debug("start loading hydrotable")
                # Note: We already validated that this file exists for this branch
                branch_hydrotable_filename = join(branch_path, f'hydroTable_{branch_id}.csv')
                branch_hydrotable_df = pd.read_csv(branch_hydrotable_filename, dtype=self.hydrotable_dtypes)
                if branch_hydrotable_df.empty:
                    raise ValueError(f"Branch {branch_id} hydrotable should not be empty")
                logging.debug("end loading hydrotable")

                ## Other aggregate funtions can go here
                # Why still a switch for hydro_table_flag? we might want to test just one thing such
                # as bridge and not re-agg the ht.
                if hydro_table_flag:
                    # self.aggregate_hydrotables(branch_path, branch_id)       
                    logging.debug("start hydrotable agg")
                    self.aggregate_hydrotables(branch_id, branch_hydrotable_df)
                if bridge_flag:
                    # self.aggregate_bridge_pnts(branch_path, branch_id)
                    logging.debug("start bridge agg")
                    self.aggregate_bridge_pnts(branch_path, branch_id, branch_hydrotable_df)
                if road_flag:
                    # self.aggregate_road_fimpacts(branch_path, branch_id)
                    logging.debug("start road agg")
                    self.aggregate_road_fimpacts(branch_path, branch_id, branch_hydrotable_df)
                if building_flag:
                    # self.aggregate_building_fimpacts(branch_path, branch_id)
                    logging.debug("start building agg")
                    self.aggregate_building_fimpacts(branch_path, branch_id, branch_hydrotable_df)     

                logging.debug(f"--- End Processing branch: {branch_id}")           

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
                    "HUC": str,
                    "branch_id": int,
                    "feature_id": str,
                    "HydroID": str,
                    "stage": float,
                    "discharge_cms": float,
                    "SurfaceArea (m2)": int,
                    "LakeID": int,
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
                    bridge_pnts = bridge_pnts.astype(self.bridge_dtypes, errors='ignore')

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
                agg_road_fimpact = agg_road_fimpact.astype(self.road_dtypes, errors='raise')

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
                agg_buildings_fimpact = agg_buildings_fimpact.astype(
                    self.building_dtypes, errors='raise'
                )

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
    file_name = f"agg_by_huc_"
    if usgs_elev_flag:
        file_name += "_elev"
    if hydro_table_flag:
        file_name += "_hydro"
    if src_cross_flag:
        file_name += "_src_cross"
    if ras_elev_flag:
        file_name += "_ras"
    if bridge_flag:
        file_name += "_bridge"
    if road_flag:
        file_name += "_road"
    if building_flag:
        file_name += "_building"

    local_vals = (locals())

    log_dir = os.path.join(huc_dir, "logs", "agg_by_huc")
    if not os.path.isdir(log_dir):
        os.makedirs(log_dir)
    log_file = setup_file_logger(log_dir, file_name)
    # print(f"Aggregate branches to huc logs saved to {log_file}")

    overall_start_dt = datetime.now(dt.timezone.utc)
    logging.info(f"Agg branches to huc Started: {overall_start_dt.strftime("%m/%d/%Y %H:%M:%S")}")
    logging.debug(f"Args submitted were: {local_vals}")
    logging.debug("")

    # get hucnumber
    huc_id = os.path.basename(os.path.normpath(huc_dir))
    try:
        logging.debug("start hucDir")
        huc_dir_obj = HucDirectory(huc_dir)
        logging.debug("after hucDir - before agg_function")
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
        logging.debug("after agg_function")
    except Exception:
        logging.critical("-----------------------")
        logging.critical(f" huc_id {huc_id} has an error in aggregate branches to huc.")
        logging.critical(traceback.format_exc())
        sys.exit(1)
    finally:
        overall_end_dt = datetime.now(dt.timezone.utc)
        duration = overall_end_dt - overall_start_dt
        logging.info(f"Agg branches to huc ended: {overall_end_dt.strftime('%m/%d/%Y %H:%M:%S')}"
                     f"  - Duration: {str(duration).split('.')[0]}")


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
