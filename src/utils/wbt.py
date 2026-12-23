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

def get_wbt(temp_dir: str | Path, verbose: bool = True) -> WhiteboxTools:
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
    
    local_wbt_dir = Path(os.path.join(temp_dir, "wbt"))
    local_wbt_dir.mkdir(parents=True, exist_ok=True)

    exe_name = "whitebox_tools.exe" if os.name == "nt" else "whitebox_tools"
    src_bin = Path(os.path.join(wbt.exe_path, exe_name))
    dst_bin = Path(os.path.join(local_wbt_dir, exe_name))

    if not dst_bin.exists():
        dst_bin.symlink_to(src_bin)

    wbt.exe_path = str(local_wbt_dir)
    wbt.verbose = verbose
    return wbt


def cleanup_wbt(wbt: WhiteboxTools | None, temp_dir: str | Path) -> None:
    """
    See get_wbt.
    It creates and object and temp files/folders.
    This cleans up the folders and default object pathing.

    Note: it does not delete the object itself. Use "del wbt" after calling this function.
    """

    local_wbt_dir = Path(os.path.join(temp_dir, "wbt"))

    if local_wbt_dir.is_dir():
        shutil.rmtree(local_wbt_dir, ignore_errors=True)

    if wbt is not None:
        wbt.exe_path = ""
