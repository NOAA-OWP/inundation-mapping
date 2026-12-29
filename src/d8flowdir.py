import os
import sys
import traceback
from argparse import ArgumentParser
from contextlib import ExitStack
from pathlib import Path

import numpy as np
import rasterio
from rasterio.windows import Window

import src.utils.wbt as wt

# Set wbt envs
# wbt = whitebox.WhiteboxTools()
wbt = None

def run_d8flowdir(dem_path, out_flow_dir_path, out_d8_slope_path, is_debug=False):
    """
    Using a conditioned DEM, create either a flow dir file (-fd8), a slope file (-sd) or both
    This is a far faster replacement for TauDEM d8flowdir.

    Incoming dem_burned_filled_ (as of Nov 2026): dtype = float32, nodata = -999999
    Out flow (as of Nov 2026): dtype = int32, nodata = -32768
    Out Slope (as of Nov 2026): dtype = float32, nodata = -1
    """


    # For both flowdir and slope, we need to do d8 calcs, its just a matter if we save the flowdir file,
    # slope file or both.
    working_folder, tmp_file_name = os.path.split(dem_path)

    try:

        # Set local wbt env
        wbt = wt.get_wbt(working_folder)

        tmp_pntr_path = Path(os.path.join(working_folder, f"wbt_dem_d8_pntr_{tmp_file_name}"))
        tmp_pntr_path.unlink(missing_ok=True)  # In case residue exists

        # ---------------------------------------------
        # Create the fill depression tif
        
        tmp_dem_flat_fixed = Path(os.path.join(working_folder, f"wbt_dem_d8_flat_fixed_{tmp_file_name}"))
        tmp_dem_flat_fixed.unlink(missing_ok=True)  # In case residue exists

        # Note: if we move to 5m, change the flat_increment=0.001 to 0.0005
        # Dec 2026: wbt.fill_depressions can high memory collisions even with various memory and thread
        # control management. AI suggested fill_depressions_wang_and_liu instead, should barely notice differences.
        # ret = wbt.fill_depressions(dem=dem_path, output=tmp_dem_flat_fixed, fix_flats=True, flat_increment=0.001,
        #                            callback=wbt_logs.append)
        wbt_logs = []
        exit_code = wbt.fill_depressions_wang_and_liu(dem=dem_path, output=tmp_dem_flat_fixed, fix_flats=True,
                                                flat_increment=0.001, callback=wbt_logs.append)
        wt.validate_wbt_output(exit_code, tmp_dem_flat_fixed, wbt_logs)

        # ---------------------------------------------
        # Create the d8 direction pointer tif
        wbt_logs = []
        exit_code = wbt.d8_pointer(dem=tmp_dem_flat_fixed, output=tmp_pntr_path, esri_pntr=False,
                             callback=wbt_logs.append)
        wt.validate_wbt_output(exit_code, tmp_pntr_path, wbt_logs)

        # Run Whitebox before loading full-size rasters into NumPy to limit peak memory.
        if out_d8_slope_path != "":
            tmp_dem_max_drop = Path(os.path.join(working_folder, f"wbt_dem_d8_max_drop_{tmp_file_name}"))
            tmp_dem_max_drop.unlink(missing_ok=True)  # In case residue exists

            '''
            Dec 2026: AI says

            I moved max_downslope_elev_change to run immediately after d8_pointer, before d8flowdir.py loads the full pointer raster and creates NumPy arrays. This should reduce peak memory during the Whitebox call. 

            This reduces memory overlap; it doesn’t lower Whitebox’s own memory needs. If the error persists, reduce -jh (and -jb if used) and check the detailed Whitebox log—the generic “Error creating d8slopes” message can refer to an earlier step too.
            '''

            wbt_logs = []
            exit_code = wbt.max_downslope_elev_change(
                dem=dem_path, output=tmp_dem_max_drop, callback=wbt_logs.append
            )
            wt.validate_wbt_output(exit_code, tmp_dem_max_drop, wbt_logs)

        # ---------------------------------------------
        # Convert and write in windows to avoid loading full rasters into memory.
        with rasterio.open(tmp_pntr_path) as p_src, ExitStack() as stack:
            flow_dst = None
            if out_flow_dir_path != "":
                flow_profile = p_src.profile.copy()
                flow_profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")
                flow_dst = stack.enter_context(
                    rasterio.open(out_flow_dir_path, "w", **flow_profile)
                )

            md_src = None
            slope_dst = None
            if out_d8_slope_path != "":
                md_src = stack.enter_context(rasterio.open(tmp_dem_max_drop))
                slope_profile = md_src.profile.copy()
                slope_profile.update(dtype=rasterio.float32, nodata=-1.0)
                slope_dst = stack.enter_context(
                    rasterio.open(out_d8_slope_path, "w", **slope_profile)
                )
                dx, dy = md_src.res
                diagonal_dist = np.float32(np.hypot(dx, dy))
                cardinal_dist = np.float32(dx)

            window_size = 512
            for row_off in range(0, p_src.height, window_size):
                height = min(window_size, p_src.height - row_off)
                for col_off in range(0, p_src.width, window_size):
                    width = min(window_size, p_src.width - col_off)
                    window = Window(col_off, row_off, width, height)
                    pntr_block = p_src.read(1, window=window)

                    # Whitebox 0s and NoData values remain TauDEM NoData (-32768).
                    taudem_block = np.full(pntr_block.shape, -32768, dtype=np.int16)
                    for wbt_val, td_val in wt.WHITEBOX_TO_TAUDEM_GRID_MAPPING.items():
                        taudem_block[pntr_block == wbt_val] = td_val

                    if flow_dst is not None:
                        flow_dst.write(taudem_block, 1, window=window)

                    if md_src is not None and slope_dst is not None:
                        drop_block = md_src.read(1, window=window)
                        valid = taudem_block > 0
                        is_diag = valid & (taudem_block % 2 == 0)
                        distances = np.where(is_diag, diagonal_dist, cardinal_dist)
                        slope_block = np.full(taudem_block.shape, -1.0, dtype=np.float32)
                        np.divide(drop_block, distances, out=slope_block, where=valid)
                        slope_dst.write(slope_block, 1, window=window)

    except Exception:
        print(f"Error creating d8slopes based on {dem_path}", flush=True)
        print(traceback.format_exc(), flush=True)
        sys.exit(1)
    finally:
        # if wbt is not None and is_debug is False:
        if wbt is not None and is_debug is False:
            wt.cleanup_wbt(wbt, working_folder)

if __name__ == '__main__':

    parser = ArgumentParser(
        description="Process d8flowdir including flow direction and slope."
        " You can use -fd8 (flow dir), -sd8 (slope) or both."
    )

    parser.add_argument("-dem", "--dem-path", type=str, required=True, help="REQUIRED: Input filled DEM path")
    parser.add_argument(
        "-fd8",
        "--out-flow-dir-path",
        type=str,
        required=False,
        default="",
        help="OPTIONAL: Output flow direction path. BUT... you need either -fd, -sd8 or both",
    )
    parser.add_argument(
        "-sd8",
        "--out-d8-slope-path",
        type=str,
        required=False,
        default="",
        help="OPTIONAL: Output slope path",
    )

    parser.add_argument(
        '-debug',
        '--is-debug',
        help='Optional flag: Use this to keep intermediate output files for debugging/testing',
        default=False,
        required=False,
        action='store_true',
    )

    args = vars(parser.parse_args())

    run_d8flowdir(**args)
