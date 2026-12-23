#!/usr/bin/env python3
"""Export Slot 0 (and/or Slot 1) from a HUC8 Q_thresh Zarr store to GeoTIFFs for QGIS."""

import argparse
from pathlib import Path

import numpy as np
import rasterio
import zarr
from rasterio.transform import Affine


NODATA_F32 = np.float32(-9999.0)


def export_qthresh_for_qgis(zarr_path: Path, out_dir: Path, slot: int = 0) -> None:
    root = zarr.open_group(str(zarr_path), mode="r")
    attrs = dict(root.attrs)

    q_slot = root["q_thresh"][slot, :, :]
    idx_slot = root["feature_idx"][slot, :, :]
    lut_fids = root["feature_ids"][:]

    valid = np.isfinite(q_slot) & (idx_slot > 0)
    q_clean = np.where(valid, q_slot, NODATA_F32).astype(np.float32)

    # Optional log10(Q + 0.01) band makes floodplain gradients pop immediately in QGIS
    q_log10 = np.where(valid, np.log10(np.maximum(q_slot, 1e-2)), NODATA_F32).astype(np.float32)

    # Decode local uint16 index back to real NWM feature_id (fits in int32 up to ~2.1B)
    fid_grid = lut_fids[idx_slot].astype(np.int32)

    out_dir.mkdir(parents=True, exist_ok=True)
    huc = attrs.get("huc8", zarr_path.stem)
    base_profile = {
        "driver": "GTiff",
        "height": int(attrs["height"]),
        "width": int(attrs["width"]),
        "crs": attrs["crs_wkt"],
        "transform": Affine(*attrs["transform"]),
        "tiled": True,
        "blockxsize": 512,
        "blockysize": 512,
        "compress": "zstd",
    }

    # 1. Write 2-band float32 Q_thresh + log10(Q_thresh)
    q_tif = out_dir / f"{huc}_slot{slot}_qthresh.tif"
    with rasterio.open(q_tif, "w", count=2, dtype="float32", nodata=float(NODATA_F32), **base_profile) as dst:
        dst.write(q_clean, 1)
        dst.set_band_description(1, f"q_thresh_cms_slot{slot}")
        dst.write(q_log10, 2)
        dst.set_band_description(2, f"log10_q_thresh_cms_slot{slot}")

    # 2. Write matching NWM feature_id raster for pixel-click inspection
    fid_tif = out_dir / f"{huc}_slot{slot}_feature_id.tif"
    with rasterio.open(fid_tif, "w", count=1, dtype="int32", nodata=0, **base_profile) as dst:
        dst.write(fid_grid, 1)
        dst.set_band_description(1, f"nwm_feature_id_slot{slot}")

    print(f"Exported QGIS rasters:\n  {q_tif}\n  {fid_tif}")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("-z", "--zarr", required=True, type=Path)
    p.add_argument("-o", "--out-dir", required=True, type=Path)
    p.add_argument(
        "-s", "--slot", type=int, default=0, help="0 = primary driver, 1 = secondary overlap driver"
    )
    args = p.parse_args()
    export_qthresh_for_qgis(args.zarr, args.out_dir, args.slot)
