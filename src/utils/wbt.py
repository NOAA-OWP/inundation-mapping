import os
import shutil
from pathlib import Path
from whitebox import WhiteboxTools

'''
Whitebox can be finicky.
These are tools to help manage and use Whitebox tools
'''

# Map Whitebox default (1-128) -> TauDEM (1-8)
WHITEBOX_TO_TAUDEM_GRID_MAPPING = {
    2: 1,  # East
    1: 2,  # Northeast
    128: 3,  # North
    64: 4,  # Northwest
    32: 5,  # West
    16: 6,  # Southwest
    8: 7,  # South
    4: 8,  # Southeast
}

def get_wbt(working_dir: str | Path) -> WhiteboxTools:
    """
    Whitebox by default shares a global folder at runtime. It uses its own temp files/folders
    and can collided in python or bash GNU parallization.

    This function creates a whitebox object for usages, but also creates its own temp dir
    that can be used for each branch temp folder, or similar, avoiding collisions.

    Note: It does not auto cleanup but the object or folders. 
    Ensure to call cleanup_wbt to cleanup up its temp folders and pointers.

    Returns a WhiteboxTools instance isolated to the given worker directory.
    """

    wbt = WhiteboxTools()

    # Silence any internal setup commands before anything runs
    wbt.set_default_callback(lambda _: None)

    # Technically we do not need this as it is covered at the system_optimization.sh
    # global level via RAYON_NUM_THREADS=1, but this just helps makes it more explicit.
    wbt.set_max_procs(1)
    
    local_wbt_dir = Path(os.path.join(working_dir, "wbt"))
    local_wbt_dir.mkdir(parents=True, exist_ok=True)

    exe_name = "whitebox_tools.exe" if os.name == "nt" else "whitebox_tools"
    src_bin = Path(os.path.join(wbt.exe_path, exe_name))
    dst_bin = Path(os.path.join(local_wbt_dir, exe_name))

    if not dst_bin.exists():
        dst_bin.symlink_to(src_bin)

    wbt.exe_path = str(local_wbt_dir)
    wbt.verbose = True  # we need this always to be True. See validate_wbt_output below
    return wbt


def validate_wbt_output(exit_code: int, expected_output_file: str | Path, wbt_logs: list) -> None:

    # Because we pre-create wbt_logs list object and ensure the wbt all has a callback value
    # (callback=wbt_logs.append), AND verbose=True, then we will always get the logs
    # but will only use them if it fails. This gives us the clear details on why it fails.

    has_log_error = any(
        line.lstrip().lower().startswith(("error", "thread '")) or "panicked at" in line.lower()
        for line in wbt_logs
    )

    err_details = " ".join(wbt_logs)
    if exit_code != 0 or has_log_error or not os.path.exists(expected_output_file):
        err_msg = f"Whitebox failed while creating {expected_output_file}; Details: {err_details}"
        print(err_msg, flush=True)
        raise Exception(err_msg)


def cleanup_wbt(wbt: WhiteboxTools | None, working_dir: str | Path) -> None:
    """
    See get_wbt.
    It creates and object and temp files/folders.
    This cleans up the folders and default object pathing.

    Note: it does not delete the object itself. Use "del wbt" after calling this function.
    """

    local_wbt_dir = Path(os.path.join(working_dir, "wbt"))

    if local_wbt_dir.is_dir():
        shutil.rmtree(local_wbt_dir, ignore_errors=True)

    if wbt is not None:
        wbt.exe_path = ""
