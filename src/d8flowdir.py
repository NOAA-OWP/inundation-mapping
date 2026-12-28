import os
import sys
import traceback
from argparse import ArgumentParser
from pathlib import Path

import numpy as np
import rasterio

import src.utils.wbt as wt


def run_d8flowdir(dem_path, out_flow_dir_path, out_d8_slope_path, is_debug=False):
    """
    Using a conditioned DEM, create either a flow dir file (-fd8), a slope file (-sd) or both
    This is a far faster replacement for TauDEM d8flowdir.

    Incoming dem_burned_filled_ (as of Nov 2026): dtype = float32, nodata = -999999
    Out flow (as of Nov 2026): dtype = int32, nodata = -32768
    Out Slope (as of Nov 2026): dtype = float32, nodata = -1
    """

    wbt = None

    # For both flowdir and slope, we need to do d8 calcs, its just a matter if we save the flowdir file,
    # slope file or both.
    tmp_folder, tmp_file_name = os.path.split(dem_path)

    try:

        # wbt.verbose = False  Defaults to True and leave it as True.
        # Set wbt envs
        wbt = wt.get_wbt(tmp_folder)

        tmp_pntr_path = Path(os.path.join(tmp_folder, f"wbt_dem_d8_pntr_{tmp_file_name}"))
        tmp_pntr_path.unlink(missing_ok=True)  # In case residue exists

        # ---------------------------------------------
        # Create the fill depression tif
        wbt_logs = []
        tmp_dem_flat_fixed = Path(os.path.join(tmp_folder, f"wbt_dem_d8_flat_fixed_{tmp_file_name}"))
        tmp_dem_flat_fixed.unlink(missing_ok=True)  # In case residue exists

        # Note: if we move to 5m, change the flat_increment=0.001 to 0.0005
        # Dec 2026: wbt.fill_depressions can high memory collisions even with various memory and thread
        # control management. AI suggested fill_depressions_wang_and_liu instead, should barely notice differences.
        # ret = wbt.fill_depressions(dem=dem_path, output=tmp_dem_flat_fixed, fix_flats=True, flat_increment=0.001,
        #                            callback=wbt_logs.append)
        ret = wbt.fill_depressions_wang_and_liu(dem=dem_path, output=tmp_dem_flat_fixed, fix_flats=True,
                                                flat_increment=0.001, callback=wbt_logs.append)
        if ret != 0 or not os.path.exists(tmp_dem_flat_fixed):
            raise RuntimeError(f"Whitebox failed while creating {tmp_dem_flat_fixed}."
                            f" (return code {ret}): {' '.join(wbt_logs)}")

        # ---------------------------------------------
        wbt_logs = []
        # Create the d8 direction pointer tif

        ret = wbt.d8_pointer(dem=tmp_dem_flat_fixed, output=tmp_pntr_path, esri_pntr=False,
                             callback=wbt_logs.append)
        if ret != 0 or  not os.path.exists(tmp_pntr_path):
            raise RuntimeError(f"Whitebox failed while creating {tmp_pntr_path}."
                               f" (return code {ret}): {' '.join(wbt_logs)}")

        # ---------------------------------------------
        # Reload temp pointer file, cleanup values and mapping and resave if applicable
        with rasterio.open(tmp_pntr_path) as p_src:
            pntr_arr = p_src.read(1)
            pntr_profile = p_src.profile.copy()

        # Initialize output with TauDEM's default int16 NoData (-32768)
        # (This automatically handles Whitebox's 0s and -999999 NoData cells)
        taudem_arr = np.full(pntr_arr.shape, -32768, dtype=np.int16)

        # remap from Whitebox grid values to TauDEM grid values for D8 values
        for wbt_val, td_val in wt.WHITEBOX_TO_TAUDEM_GRID_MAPPING.items():
            taudem_arr[pntr_arr == wbt_val] = td_val

        if out_flow_dir_path != "":  # depending on input args, we may/may not want to save the d8 flow file.
            # TODO Dec 2026: Can we change to tiled, managed block sizes and zstd? Saves on file size and data sizes
            # currently we are not tiled and block size, for 05030104, 'blockxsize': 3053, 'blockysize': 1
            #     dtype=rasterio.int16,
            #     nodata=-32768,
            #     compress="zstd",
            #     predictor=2,
            #     zstd_level=6,
            #     tiled=True,
            #     blockxsize=256,
            #     blockysize=256,
            #     BIGTIFF="IF_SAFER",
            pntr_profile.update(dtype=rasterio.int16, nodata=-32768, compress="lzw")

            with rasterio.open(out_flow_dir_path, "w", **pntr_profile) as dst:
                dst.write(taudem_arr, 1)

        # ====================
        # sd8 (slope) file. It does need a new d8 pointer file, even if we are only calc slopes.
        if out_d8_slope_path != "":

            tmp_dem_max_drop = Path(os.path.join(tmp_folder, f"wbt_dem_d8_max_drop_{tmp_file_name}"))
            tmp_dem_max_drop.unlink(missing_ok=True)  # In case residue exists

            wbt_logs = []
            ret = wbt.max_downslope_elev_change(dem=dem_path, output=tmp_dem_max_drop, callback=wbt_logs.append)

            if ret != 0:
                raise RuntimeError(f"Whitebox failed while creating {tmp_dem_max_drop}."
                                f" (return code {ret}): {' '.join(wbt_logs)}")

            if not os.path.exists(tmp_dem_max_drop):
                raise RuntimeError(f"Whitebox failed to generate {tmp_dem_max_drop}. Possible memory overload."
                                "Research required.")

            # ---------------------------------------------
            # Reload temp slope file, cleanup values and mapping and resave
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
    finally:
        if wbt is not None and is_debug is False:
            wt.cleanup_wbt(wbt, tmp_folder)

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
