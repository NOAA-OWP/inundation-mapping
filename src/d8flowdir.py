import os
import sys
import traceback

from argparse import ArgumentParser
from pathlib import Path

import numpy as np
import rasterio
import whitebox

# from scipy.ndimage import binary_dilation

 #import src.utils.shared_variables as suv

# Set wbt envs
wbt = whitebox.WhiteboxTools()
wbt.verbose = False

def run_d8flowdir(dem_path, out_flow_dir_path, out_d8_slope_path):

    """
    Using a conditioned DEM, create either a flow dir file (-fd8), a slope file (-sd) or both
    This is a far faster replacement for TauDEM d8flowdir.
    """

    try:

        # For both flowdir and slope, we need to do d8 calcs, its just a matter if we save the flowdir file,
        # slope file or both.

        tmp_folder, tmp_file_name = os.path.split(dem_path)

        # TODO: put these on the deny lists.

        # TODO: figure out orig nodata for both Conus and AK (look at dem files incoming. Bash variable)
        # we do not want to open it if we do not have too.

        orig_nodata = "0"  # FOR NOW

        # also check the dtype for the output flow file and slope file both conus and AK

        """
        Incoming Dem (as of Nov 2026): dtype = float32, nodata = -999999
        Out flow (as of Nov 2026): dtype = int32, nodata = -32768
        Out Slope (as of Nov 2026): dtype = float32, nodata = -1
            
        """
        # with rasterio.open(dem_path) as dem_src:
        #     dem = dem_src.read(1)
        #     dem_profile = dem_src.profile.copy()            

        # dem_nodata = -999999.0

        # Map Whitebox default (1-128) -> TauDEM (1-8)
        grid_mapping = {
            2: 1,  # East
            1: 2,  # Northeast
            128: 3,  # North
            64: 4,  # Northwest
            32: 5,  # West
            16: 6,  # Southwest
            8: 7,  # South
            4: 8,  # Southeast
        }

        tmp_pntr_path = Path(os.path.join(tmp_folder, f"d8_wbt_pntr_{tmp_file_name}"))
        tmp_pntr_path.unlink(missing_ok=True)  # In case residue exists

        # Can do either p (flow dir) or -sd8 slope or both
        # ====================
        # p (Flow Dir) file
        # if out_flow_dir_path is not None and out_flow_dir_path != "":

        # ===================
        # OPTION 1
        
        '''
        wbt.d8_pointer(
            dem=dem_path,
            output=out_p_path,
            esri_pntr=False,  # Set True for ESRI flow direction values
        )

        # 2. Verify output metadata and values
        with rasterio.open(out_p_path) as src:
            data = src.read(1)
            print(f"Dtype: {src.dtypes[0]}, NoData: {src.nodata}")
            print(f"Unique values: {np.unique(data)}")            

        print("aborting test")
        sys.exit(1)
        '''

        # ===================
        # OPTION 2
        # stage_dem_gm_f64 = Path(os.path.join(tmp_folder, f"stage_d8_f64_{tmp_file_name}"))
        # stage_dem_gm_f64.unlink(missing_ok=True)  # In case residue exists

        '''
        stage_dem_wbt = Path(os.path.join(tmp_folder, f"stage_d8_wbt_{tmp_file_name}"))
        stage_dem_wbt.unlink(missing_ok=True)  # In case residue exists

        wbt.d8_pointer(
            dem=dem_path,
            output=stage_dem_wbt,
            esri_pntr=False
        )

        # # 2. Enforce int32 dtype and -999999 NoData tag
        # # (WhiteboxTools outputs int16 with -32768 NoData by default)
        with rasterio.open(stage_dem_wbt) as src:
            data = src.read(1)
            profile = src.profile.copy()

        # Initialize output with TauDEM's default int16 NoData (-32768)
        # (This automatically handles Whitebox's 0s and -999999 NoData cells)
        taudem_arr = np.full(data.shape, -32768, dtype=np.int16)

        # Map Whitebox default (1-128) -> TauDEM (1-8)
        mapping = {
            2: 1,  # East
            1: 2,  # Northeast
            128: 3,  # North
            64: 4,  # Northwest
            32: 5,  # West
            16: 6,  # Southwest
            8: 7,  # South
            4: 8,  # Southeast
        }

        for wbt_val, td_val in mapping.items():
            taudem_arr[data == wbt_val] = td_val

        # 4. Write out the TauDEM-compatible GeoTIFF
        profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")

        with rasterio.open(out_p_path, "w", **profile) as dst:
            dst.write(taudem_arr, 1)

        '''
        '''
Value | Direction  |      Old Count |      New Count |       Diff
-------------------------------------------------------------------
-32768 | NoData     |      3,786,290 |      3,949,334 |   +163,044
    1 | East       |      1,153,282 |      1,127,476 |    -25,806
    2 | Northeast  |      1,046,690 |      1,031,271 |    -15,419
    3 | North      |      1,056,818 |      1,022,265 |    -34,553
    4 | Northwest  |      1,005,098 |        989,381 |    -15,717
    5 | West       |      1,154,769 |      1,132,189 |    -22,580
    6 | Southwest  |      1,142,737 |      1,124,048 |    -18,689
    7 | South      |      1,154,681 |      1,146,623 |     -8,058
    8 | Southeast  |      1,062,730 |      1,040,508 |    -22,222
----------------
Agreement on shared valid cells: 99.6461% (0 differing cells)
Old NoData / New Valid (likely 1-px border ring): 0
Old Valid / New NoData (likely Whitebox 0 sinks): 0
----------------
Total valid overlapping cells: 8,598,448
Cells with changed direction:  30,426 (0.3539%)
Valid diff range (excluding NoData): 0 to 6
{'is_match': True, 'does_data_match': False}


# Total valid overlapping cells: 8,598,448
# Cells with changed direction:  30,426 (0.3539%)
# Valid diff range (excluding NoData): 0 to 6
# Cells where one is valid and the other is NoData: 0
# Total NoData mismatches:    0
# Interior pit mismatches:    0
# Valid in f1 (prev), NoData in f2 (new): 0
# NoData in f1 (prev), Valid in f2 (new): 0
# {'is_match': True, 'does_data_match': False}
        '''

        # ===================
        # OPTION 3

        '''
        stage_dem_fixed_flats = Path(os.path.join(tmp_folder, f"stage_d8_fixed_flats_{tmp_file_name}"))
        stage_dem_fixed_flats.unlink(missing_ok=True)  # In case residue exists

        stage_dem_wbt = Path(os.path.join(tmp_folder, f"stage_d8_wbt_{tmp_file_name}"))
        stage_dem_wbt.unlink(missing_ok=True)  # In case residue exists

        # 1. Resolve any remaining flat areas and micro-sinks before D8 routing
        # flat_increment=0.0001 adds a tiny gradient across zero-slope cells
        wbt.fill_depressions(
            dem=dem_path, output=stage_dem_fixed_flats, fix_flats=True, flat_increment=0.0001
        )

        # 2. Run D8 pointer on the flat-resolved DEM
        wbt.d8_pointer(dem=stage_dem_fixed_flats, output=stage_dem_wbt, esri_pntr=False)

        # 3. Reclassify Whitebox (1-128) -> TauDEM (1-8) and set NoData to -32768

        with rasterio.open(stage_dem_wbt) as src:
            wbt_arr = src.read(1)
            profile = src.profile.copy()

        taudem_arr = np.full(wbt_arr.shape, -32768, dtype=np.int16)

        mapping = {
            2: 1,  # East
            1: 2,  # Northeast
            128: 3,  # North
            64: 4,  # Northwest
            32: 5,  # West
            16: 6,  # Southwest
            8: 7,  # South
            4: 8,  # Southeast
        }

        for wbt_val, td_val in mapping.items():
            taudem_arr[wbt_arr == wbt_val] = td_val

        profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")

        with rasterio.open(out_p_path, "w", **profile) as dst:
            dst.write(taudem_arr, 1)

        Value | Direction  |      Old Count |      New Count |       Diff
-------------------------------------------------------------------
-32768 | NoData     |      3,786,290 |      3,770,932 |    -15,358
    1 | East       |      1,153,282 |      1,143,334 |     -9,948
    2 | Northeast  |      1,046,690 |      1,041,153 |     -5,537
    3 | North      |      1,056,818 |      1,065,186 |     +8,368
    4 | Northwest  |      1,005,098 |        999,493 |     -5,605
    5 | West       |      1,154,769 |      1,163,388 |     +8,619
    6 | Southwest  |      1,142,737 |      1,135,178 |     -7,559
    7 | South      |      1,154,681 |      1,191,118 |    +36,437
    8 | Southeast  |      1,062,730 |      1,053,313 |     -9,417
----------------
Agreement on shared valid cells: 98.8576% (0 differing cells)
Old NoData / New Valid (likely 1-px border ring): 0
Old Valid / New NoData (likely Whitebox 0 sinks): 0
----------------
Total valid overlapping cells: 8,776,805
Cells with changed direction:  100,270 (1.1424%)
Valid diff range (excluding NoData): -7 to 7
{'is_match': True, 'does_data_match': False}
        
        '''
        # ===================
        # OPTION D
        '''
        # Struggles to finish on the while loop

        # stage_dem_wbt = Path(os.path.join(tmp_folder, f"stage_d8_wbt_{tmp_file_name}"))
        # stage_dem_wbt.unlink(missing_ok=True)  # In case residue exists

        # wbt.d8_pointer(dem=dem_path, output=stage_dem_wbt, esri_pntr=False)

        # with rasterio.open(dem_path) as src_dem, rasterio.open(stage_dem_wbt) as src_p:
        #     dem_arr = src_dem.read(1)
        #     wbt_arr = src_p.read(1)
        #     profile = src_p.profile.copy()

        # taudem_arr = np.full(wbt_arr.shape, -32768, dtype=np.int16)

        # mapping = {2: 1, 1: 2, 128: 3, 64: 4, 32: 5, 16: 6, 8: 7, 4: 8}
        # for wbt_val, td_val in mapping.items():
        #     taudem_arr[wbt_arr == wbt_val] = td_val

        # print("After mapping")
        # # 3. Patch ONLY valid DEM cells (dem != -999999) where Whitebox returned 0
        # # (Points unresolved flat/edge cells toward an adjacent already-routed neighbor)
        # valid_dem = dem_arr != -999999
        # unresolved = valid_dem & (taudem_arr == -32768)

        # # 8 neighbor offsets (dr, dc) paired with the TauDEM code pointing TO that neighbor
        # neighbors = [
        #     (0, 1, 1),  # East
        #     (-1, 1, 2),  # Northeast
        #     (-1, 0, 3),  # North
        #     (-1, -1, 4),  # Northwest
        #     (0, -1, 5),  # West
        #     (1, -1, 6),  # Southwest
        #     (1, 0, 7),  # South
        #     (1, 1, 8),  # Southeast
        # ]

        # # unresolved = (dem_arr != -999999) & (taudem_arr == -32768)
        # print(f"Starting unresolved cells: {np.sum(unresolved):,}")

        # # Iteratively propagate directions inward across any flat patches
        # while np.any(unresolved):
        #     changed = False
        #     padded_p = np.pad(taudem_arr, 1, constant_values=-32768)
        #     padded_dem = np.pad(dem_arr, 1, constant_values=-999999)

        #     # print("Before neighbours")
        #     for dr, dc, td_code in neighbors:
        #         nbr_p = padded_p[1 + dr : padded_p.shape[0] - 1 + dr, 1 + dc : padded_p.shape[1] - 1 + dc]
        #         nbr_dem = padded_dem[
        #             1 + dr : padded_dem.shape[0] - 1 + dr, 1 + dc : padded_dem.shape[1] - 1 + dc
        #         ]

        #         # Route unresolved cell to neighbor if neighbor has a valid flow direction and is <= elevation
        #         can_route = unresolved & (nbr_p != -32768) & (nbr_dem != -999999) & (nbr_dem <= dem_arr)
        #         if np.any(can_route):
        #             taudem_arr[can_route] = td_code
        #             unresolved[can_route] = False
        #             changed = True
        #     # print("after neighbours")

        #     if not changed:
        #         break  # Any remaining cells are true 1-pixel sinks or isolated border exits

        # # # Optional: Check if any interior cells are still 0 (excluding DEM NoData -999999)
        # # unresolved = (wbt_arr == 0) & (dem_arr != -999999)
        # # print(
        # #     f"Valid DEM cells assigned 0 by Whitebox (edge/flat): {np.sum(unresolved):,}"
        # # )
        # # Valid DEM cells assigned 0 by Whitebox (edge/flat): 178,996

        # profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")
        # with rasterio.open(out_p_path, "w", **profile) as dst:
        #     dst.write(taudem_arr, 1)
        '''
        '''
                    Value | Direction  |      Old Count |      New Count |       Diff
        -------------------------------------------------------------------
        -32768 | NoData     |      3,786,290 |      3,949,334 |   +163,044
            1 | East       |      1,153,282 |      1,127,476 |    -25,806
            2 | Northeast  |      1,046,690 |      1,031,271 |    -15,419
            3 | North      |      1,056,818 |      1,022,265 |    -34,553
            4 | Northwest  |      1,005,098 |        989,381 |    -15,717
            5 | West       |      1,154,769 |      1,132,189 |    -22,580
            6 | Southwest  |      1,142,737 |      1,124,048 |    -18,689
            7 | South      |      1,154,681 |      1,146,623 |     -8,058
            8 | Southeast  |      1,062,730 |      1,040,508 |    -22,222
        ----------------
        Agreement on shared valid cells: 99.6461% (0 differing cells)
        Old NoData / New Valid (likely 1-px border ring): 0
        Old Valid / New NoData (likely Whitebox 0 sinks): 0
        ----------------
        Total valid overlapping cells: 8,598,448
        Cells with changed direction:  30,426 (0.3539%)
        Valid diff range (excluding NoData): 0 to 6
        {'is_match': True, 'does_data_match': False}
        '''
        # Performance:  05030104  =      19020302 = 

        # ++++++++++++++++

        # Pre - option 1

        #     out_data = data.astype(np.int32)
        #     if src_nodata is not None:
        #         out_data[data == src_nodata] = target_nodata

        #     profile.update(
        #         dtype=rasterio.int32,
        #         nodata=target_nodata,
        #         compress="lzw"
        #     )

        #     with rasterio.open(wbt_final_out, "w", **profile) as dst:
        #         dst.write(out_data, 1)

        # # We have to do some touchup conditioning
        # stage_dem_cond_path = Path(os.path.join(tmp_folder, f"stage_d8_dem_cond_{tmp_file_name}"))
        # stage_dem_cond_path.unlink(missing_ok=True)  # In case residue exists        


        # =====================
        # 

        '''
        1. WhiteboxTools (d8_pointer) assigns 0 to flat/pit cells:
            • d8_pointer does not resolve flats. If a cell has no strictly lower neighbor (for instance, in a flat valley bottom, lake, or where saving as float32 truncated a microscopic breach/fill gradient to 0.0), Whitebox outputs 0.
            • Your lut then mapped all 178,265 of those 0 cells to NoData (-32768).
        2. TauDEM (D8FlowDir) resolves flats automatically:
            • TauDEM's D8FlowDir runs the Garbrecht & Martz flat-routing algorithm internally, assigning valid flow directions (1–8) across flat areas instead of turning them into NoData.
        '''
        '''
        # wbt.fill_depressions(
        #     dem=dem_path,
        #     output=stage_dem_cond_path,
        #     fix_flats=True,
        #     flat_increment=0.001,
        # )

        # # 2. Generate D8 flow direction pointer
        # # (Outputs int16 with NoData = -32768)
        # wbt.d8_pointer(
        #     dem=stage_dem_cond_path,
        #     output=out_p_path,
        #     esri_pntr=False,
        # )

        # # Remap ESRI D8 codes to TauDEM 1-8 codes
        # # Lookup table: WhiteboxTools (esri_pntr=False) -> TauDEM 1-8
        # lut = np.zeros(129, dtype=np.int16)
        # lut[1] = 2  # NE
        # lut[2] = 1  # E
        # lut[4] = 8  # SE
        # lut[8] = 7  # S
        # lut[16] = 6  # SW
        # lut[32] = 5  # W
        # lut[64] = 4  # NW
        # lut[128] = 3  # N
        # TAUDEM_NODATA = -32768

        # # Initialize output array filled with target NoData (-999999)
        # # Using int32 because -999999 exceeds int16/uint8 limits
        # out_data = np.full(data.shape, target_nodata, dtype=np.int32)


        # # Compute D8 pointer (using TauDEM power-of-1 codes)
        # wbt.d8_pointer(dem=dem_path, output=stage_p_path, esri_pntr=False)
        # # wbt.d8_pointer(dem=stage_dem_cond_path, output=stage_p_path, esri_pntr=False)
        
        # with rasterio.open(stage_p_path) as ptr_src:
        #     data = ptr_src.read(1)
        #     out_profile = ptr_src.profile.copy()
        #     # data = src.read(1)

        #     taudem_p = np.full(data.shape, -32768, dtype=np.int16)
        #     valid = (data > 0) & (data <= 128)
        #     if nodata is not None:
        #         valid &= data != nodata
        #     taudem_p[valid] = lut[data[valid].astype(np.int32)]

        #     profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")

            # profile.update(
            #     dtype=rasterio.int16,
            #     nodata=-32768,
            #     compress="zstd",
            #     predictor=2,
            #     zstd_level=6,
            #     tiled=True,
            #     blockxsize=256,
            #     blockysize=256,
            #     BIGTIFF="IF_SAFER",
            # )
        # with rasterio.open(out_p_path, "w", **profile) as dst:
        #     dst.write(taudem_p, 1)
        '''
        
        '''
        Why are we messing around with nodata and binary_dilation?
        • Identical Pixel Values: Both TauDEM (via GDAL) and WhiteboxTools (via its native GeoTIFF reader)
            decode scanline and tiled GeoTIFFs into the exact same 2D array of elevation values in memory before
            running D8 calculations.
        • No Effect on NoData Borders: Whether a GeoTIFF is striped (tiled: False) or tiled (tiled: True),
            the 1-pixel NoData border erosion in TauDEM vs. Whitebox's edge retention happens
            purely on the 2D array indices.
        '''

        '''
        # Build flexible NoData mask (checks header tag, NaNs, and common sentinel values)
        # Nov 2026: At this point, all of our dems are coming is as -999999
        # Build TauDEM's 1-pixel NoData border mask from the DEM (-999999)
        # Dilate NoData by 1 pixel in all 8 directions + outer raster frame
        # dem_is_nodata = (dem == -999999) | np.isnan(dem)
        # taudem_border_mask = binary_dilation(
        #     dem_is_nodata, structure=np.ones((3, 3), dtype=bool)
        # )
        # taudem_border_mask[0, :] = taudem_border_mask[-1, :] = True
        # taudem_border_mask[:, 0] = taudem_border_mask[:, -1] = True

        # #Initialize Int16 output array filled with TauDEM's NoData (-32768)
        # taudem_nodata = -32768
        # # out_p = np.full(wbt_p.shape, taudem_nodata, dtype=np.int16)

        # # Safely clip out-of-range NoData values to 0 (which maps to -32768 in lut) before indexing
        # safe_idx = np.where((wbt_p >= 1) & (wbt_p <= 128), wbt_p, 0).astype(np.int32)
        # out_p = lut[safe_idx]

        # # Apply TauDEM's 1-pixel NoData border mask
        # out_p[taudem_border_mask] = taudem_nodata

        # # Update profile metadata and write final TauDEM-ready flow direction raster
        # out_p_profile.update(
        #     dtype=rasterio.int16,
        #     nodata=taudem_nodata,
        #     compress="lzw",
        # )

        # ------------------

        # with rasterio.open(out_p_path, "w", **out_p_profile) as dst:
        #     dst.write(out_p, 1)

        # TAUDEM_NODATA = -32768
        # # Clip/mask any NoData values outside 0..128 to 0 (which maps to -32768 in lut)
        # safe_idx = np.where((wbt_arr >= 0) & (wbt_arr <= 128), wbt_arr, 0)
        # taudem_arr = lut[safe_idx]        

        # out_profile.update(dtype=rasterio.int16, nodata=TAUDEM_NODATA)
        # with rasterio.open(out_p_path, "w", **out_profile) as dst:
        #     dst.write(taudem_arr, 1)

        # ===================
        '''

        #This below made it quite a bit worse
        '''

        # 1. Load your original conditioned DEM as float64 (preserving exact flat plateaus)
        with rasterio.open(dem_path) as src:
            dem = src.read(1).astype(np.float64)
            profile = src.profile.copy()

            invalid = np.isnan(dem) | (dem <= -999990.0)
            if src.nodata is not None:
                invalid |= np.isclose(dem, src.nodata)

            valid = ~invalid
            dem[invalid] = float(TAUDEM_NODATA)

        # 2. Identify flat cells (cells with no strictly lower valid neighbor)
        # Shift 8 neighbors to find minimum neighbor elevation
        padded = np.pad(dem, 1, mode="constant", constant_values=np.inf)
        padded[~np.pad(valid, 1, mode="constant", constant_values=False)] = np.inf

        min_neighbor = np.minimum.reduce([
            padded[:-2, :-2],
            padded[:-2, 1:-1],
            padded[:-2, 2:],
            padded[1:-1, :-2],
            padded[1:-1, 2:],
            padded[2:, :-2],
            padded[2:, 1:-1],
            padded[2:, 2:],
        ])

        # Flats are valid cells where the lowest neighbor is >= the cell's own elevation
        is_flat = valid & (min_neighbor >= dem)

        # 3. Apply Garbrecht & Martz (1997) two-gradient flat routing in float64
        eps = 1e-5  # Safe in float64 without altering real hillslopes

        # Gradient A: Away from higher terrain (pushes flow away from valley walls)
        higher_adj = valid & ~is_flat & (dem > min_neighbor)
        grad_away = np.zeros_like(dem)
        mask = is_flat.copy()
        front = binary_dilation(higher_adj, structure=np.ones((3, 3))) & mask
        step = 1
        while np.any(front):
            grad_away[front] = step
            mask[front] = False
            front = binary_dilation(front, structure=np.ones((3, 3))) & mask
            step += 1
        grad_away[is_flat] = grad_away[is_flat].max() + 1 - grad_away[is_flat]

        # Gradient B: Toward lower terrain (routes flow toward flat outlets)
        lower_adj = valid & ~is_flat
        grad_toward = np.zeros_like(dem)
        mask = is_flat.copy()
        front = binary_dilation(lower_adj, structure=np.ones((3, 3))) & mask
        step = 1
        while np.any(front):
            grad_toward[front] = step
            mask[front] = False
            front = binary_dilation(front, structure=np.ones((3, 3))) & mask
            step += 1

        dem_gm = dem.copy()
        dem_gm[is_flat] += eps * (grad_away[is_flat] + 2.0 * grad_toward[is_flat])

        # Save float64 DEM for Whitebox
        profile.update(dtype=rasterio.float64, nodata=float(TAUDEM_NODATA))
        with rasterio.open(stage_dem_gm_f64, "w", **profile) as dst:
            dst.write(dem_gm, 1)

        # 4. Run Whitebox d8_pointer
        wbt.d8_pointer(dem=stage_dem_gm_f64, output=stage_dem_wbt_pntr, esri_pntr=False)

        # 5. Reclassify Whitebox pointer -> TauDEM format using your LUT
        lut = np.full(129, TAUDEM_NODATA, dtype=np.int16)
        lut[1] = 2  # NE
        lut[2] = 1  # E
        lut[4] = 8  # SE
        lut[8] = 7  # S
        lut[16] = 6  # SW
        lut[32] = 5  # W
        lut[64] = 4  # NW
        lut[128] = 3  # N

        with rasterio.open(stage_dem_wbt_pntr) as src:
            wbt_arr = src.read(1)
            out_profile = src.profile.copy()

        safe_idx = np.where((wbt_arr >= 0) & (wbt_arr <= 128), wbt_arr, 0)
        taudem_arr = lut[safe_idx]

        # 6. Write final int16 raster for TauDEM
        out_profile.update(dtype=rasterio.int16, nodata=TAUDEM_NODATA, compress="lzw")
        with rasterio.open(out_p_path, "w", **out_profile) as dst:
            dst.write(taudem_arr, 1)
        '''
        

        '''
        # +++++++++++++++++++++
        # Option 5 (test 5)
        # with depression filling first

        stage_dem_flat_fixed = Path(os.path.join(tmp_folder, f"stage_d8_dem_flat_fixed_{tmp_file_name}"))
        stage_dem_flat_fixed.unlink(missing_ok=True)  # In case residue exists

        stage_dem_wbt_ptr = Path(os.path.join(tmp_folder, f"stage_d8_wbt_ptr_{tmp_file_name}"))
        stage_dem_wbt_ptr.unlink(missing_ok=True)  # In case residue exists

        wbt.fill_depressions(
            dem=dem_path,
            output=stage_dem_flat_fixed,
            fix_flats=True,
            flat_increment=0.0001,
        )

        wbt.d8_pointer(
            dem=stage_dem_flat_fixed,
            output=stage_dem_wbt_ptr,
            esri_pntr=False,
        )
        # Read input DEM mask to verify zero interior data loss
        # with rasterio.open(dem_path) as dem_src:
        #     dem_arr = dem_src.read(1)
        #     dem_nodata = dem_src.nodata if dem_src.nodata is not None else dem_nodata
        #     valid_dem = ~np.isclose(dem_arr, dem_nodata) & ~np.isnan(dem_arr)

        # Remap Whitebox (1-128) -> TauDEM (1-8) and write compressed GeoTIFF
        with rasterio.open(stage_dem_wbt_ptr) as src:
            wbt_arr = src.read(1)
            final_profile = src.profile.copy()

            # Initialize output with TauDEM's default int16 NoData (-32768)
            # (This automatically handles Whitebox's 0s and -999999 NoData cells)
            taudem_arr = np.full(wbt_arr.shape, -32768, dtype=np.int16)

            for wbt_val, td_val in grid_mapping.items():
                taudem_arr[wbt_arr == wbt_val] = td_val

            # valid_wbt = (wbt_arr >= 1) & (wbt_arr <= 128)
            # td_arr = np.full(wbt_arr.shape, int16_nodata, dtype=np.int16)
            # td_arr[valid_wbt] = suv.LUT[wbt_arr[valid_wbt].astype(np.uint8)]

            # valid_wbt = (wbt_arr >= 1) & (wbt_arr <= 128)

            # Sanity check: warn if any valid DEM pixels still mapped to NoData (-32768)
            # dropped_cells = np.count_nonzero(valid_dem & (taudem_arr == -32768))
            # if dropped_cells > 0:
            #     print(f"[WARNING] {dem_path}: {dropped_cells} valid DEM cells mapped to NoData (-32768).")


            #     dtype=rasterio.int16,
            #     nodata=-32768,
            #     compress="zstd",
            #     predictor=2,
            #     zstd_level=6,
            #     tiled=True,
            #     blockxsize=256,
            #     blockysize=256,
            #     BIGTIFF="IF_SAFER",

            final_profile.update(
                dtype=rasterio.int16,
                nodata=-32768,
                compress="lzw",
                # tiled=True,
                # blockxsize=256,
                # blockysize=256
            )

            with rasterio.open(out_p_path, "w", **final_profile) as dst:
                dst.write(taudem_arr, 1)
        '''

        
        # +++++++++++++++++++++
        # Option 6 (test 6)
        # with depression filling first but do not change blocksize, tiled, etc
        

        tmp_dem_flat_fixed = Path(os.path.join(tmp_folder, f"d8_dem_flat_fixed_{tmp_file_name}"))
        tmp_dem_flat_fixed.unlink(missing_ok=True)  # In case residue exists

        wbt.fill_depressions(
            dem=dem_path,
            output=tmp_dem_flat_fixed,
            fix_flats=True,
            flat_increment=0.0001,
        )

        wbt.d8_pointer(
            dem=tmp_dem_flat_fixed,
            output=tmp_pntr_path,
            esri_pntr=False,
        )
        # Read input DEM mask to verify zero interior data loss
        # with rasterio.open(dem_path) as dem_src:
        #     dem_arr = dem_src.read(1)
        #     dem_nodata = dem_src.nodata if dem_src.nodata is not None else dem_nodata
        #     valid_dem = ~np.isclose(dem_arr, dem_nodata) & ~np.isnan(dem_arr)

        # Remap Whitebox (1-128) -> TauDEM (1-8) and write compressed GeoTIFF
        with rasterio.open(tmp_pntr_path) as p_src:
            pntr_arr = p_src.read(1)
            pntr_profile = p_src.profile.copy()

        # Initialize output with TauDEM's default int16 NoData (-32768)
        # (This automatically handles Whitebox's 0s and -999999 NoData cells)
        taudem_arr = np.full(pntr_arr.shape, -32768, dtype=np.int16)
        for wbt_val, td_val in grid_mapping.items():
            taudem_arr[pntr_arr == wbt_val] = td_val

        # valid_wbt = (wbt_arr >= 1) & (wbt_arr <= 128)
        # td_arr = np.full(wbt_arr.shape, int16_nodata, dtype=np.int16)
        # td_arr[valid_wbt] = suv.LUT[wbt_arr[valid_wbt].astype(np.uint8)]

        # valid_wbt = (wbt_arr >= 1) & (wbt_arr <= 128)

        # Sanity check: warn if any valid DEM pixels still mapped to NoData (-32768)
        # dropped_cells = np.count_nonzero(valid_dem & (taudem_arr == -32768))
        # if dropped_cells > 0:
        #     print(f"[WARNING] {dem_path}: {dropped_cells} valid DEM cells mapped to NoData (-32768).")

        if out_flow_dir_path != "":
            #     dtype=rasterio.int16,
            #     nodata=-32768,
            #     compress="zstd",
            #     predictor=2,
            #     zstd_level=6,
            #     tiled=True,
            #     blockxsize=256,
            #     blockysize=256,
            #     BIGTIFF="IF_SAFER",
            pntr_profile.update(
                dtype=rasterio.int16,
                nodata=-32768,
                compress="lzw",
                # tiled=True,
                # blockxsize=256,
                # blockysize=256
            )

            with rasterio.open(out_flow_dir_path, "w", **pntr_profile) as dst:
                dst.write(taudem_arr, 1)
        
        # ====================
        # sd8 (slope) file
        if out_d8_slope_path != "":

            tmp_dem_max_drop = Path(os.path.join(tmp_folder, f"d8_dem_max_drop_{tmp_file_name}"))
            tmp_dem_max_drop.unlink(missing_ok=True)  # In case residue exists

            wbt.max_downslope_elev_change(dem=dem_path, output=tmp_dem_max_drop)

            with rasterio.open(tmp_dem_max_drop) as md_src:
                drop_arr = md_src.read(1)
                dx, dy = md_src.res
                d_prof = md_src.profile.copy()

            # Even TauDEM codes (2, 4, 6, 8) are diagonal; odd codes (1, 3, 5, 7) are cardinal
            is_diag = (taudem_arr % 2 == 0) & (taudem_arr > 0)
            dist = np.where(is_diag, np.hypot(dx, dy), dx)

            sd8 = np.where(taudem_arr > 0, drop_arr / dist, -1.0).astype(np.float32)

            d_prof.update(dtype=rasterio.float32, nodata=-1.0)
            with rasterio.open(out_d8_slope_path, "w", **d_prof) as dst:
                dst.write(sd8, 1)

    except Exception:
        print(f"Error creating d8slopes based on {dem_path}", flush=True)
        print(traceback.format_exc(), flush=True)
        sys.exit(1)

if __name__ == '__main__':

    parser = ArgumentParser(description="Process d8flowdir including flow direction and slope."
                            " You can use -fd8 (flow dir), -sd8 (slope) or both.")

    parser.add_argument("-dem", "--dem-path", type=str, required=True, help="REQUIRED: Input filled DEM path")
    parser.add_argument("-fd8", "--out-flow-dir-path", type=str, required=False, default="",
                         help="OPTIONAL: Output flow direction path. BUT... you need either -fd, -sd8 or both")
    parser.add_argument("-sd8", "--out-d8-slope-path", type=str, required=False,  default="",
                        help="OPTIONAL: Output slope path")

    args = vars(parser.parse_args())

    run_d8flowdir(**args)