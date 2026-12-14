#!/usr/bin/env python3

"""
Workflow orchestrator for North Alaska preprocessing.
Processes Fairbanks and Juneau regions across four discrete stages:
  1. DGGS IFSAR DEM extraction, mosaicing, and clipping
  2. Watershed Boundary Dataset (WBD) regional subsetting and projection
  3. NHDPlus hydrography vector ingestion, filtering, and headwater derivation
  4. FEMA NFHL hazard layer acquisition

------------------------

This script produces data for North Alaska and is part of the workflow for Alaska.
South Alaska includes the area surrounding Anchorage, and North Alaska adds Juneau
and Fairbanks.

Some of the data for this workflow must be obtained prior to running this script.
    1. The elevation data (IFSAR DTM) was manually downloaded for the Fairbanks
    and Juneau HUCs from https://elevation.alaska.gov/. The default download file
    (named `custom_download.zip`) was saved to respective folders, (for example,
    /data/inputs/dems/ifsar_dtm/Fairbanks/20261118/custom_download.zip and
    /data/inputs/dems/ifsar_dtm/Juneau/20261118/custom_download.zip).

    2. Hydrography data was derived from GEOGLOWS, obtained from OWP Hydrofabric.

This script can be run as follows:

    python3 /foss_fim/workflows/data/preprocess_NorthAlaska.py \
        -i /data/inputs \
        -c 3338 \
        -s /data/inputs/GEOGLOWS/ak_tests_BETA_AK_reference_fabric_fairbanks_juneau.gpkg \
        -e /data/inputs/dems/ifsar_dtm/10m_NorthAlaska \
        -d 20261118

Once this script has completed, create a DEM_Domain.parquet and VRTs for the raw
and pit-filled DEMs for all of Alaska (combining North Alaska with the existing South Alaska):

    python3 /foss_fim/src/utils/create_domain_vrt.py \
        -i /data/inputs/dems/3dep_dems/10m_SouthAlaska/20260619 \
           /data/inputs/dems/ifsar_dtm/10m_NorthAlaska/20261118 \
        -o /data/inputs/dems/vrt \
        -b hand_seamless_dems_10m \
        -s Alaska_3338_20261118 \
        -j 14 \
        -p

    python3 /foss_fim/src/utils/create_vrt_file.py \
        -s /data/inputs/dems/3dep_dems/10m_SouthAlaska/20260619/pit_fill \
           /data/inputs/dems/ifsar_dtm/10m_NorthAlaska/20261118/pit_fill \
        -o /data/inputs/dems/vrt \
        -n hand_seamless_pit_fills_10m.vrt \
        -x Alaska_3338_20261118

"""

import argparse
import os
import sys


PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from data.elevation.preprocess_dggs_ifsar import preprocess_dggs_ifsar
from data.hazards.get_fema_nfhl import fetch_nfhl_by_hucs
from data.hydrography.preprocess_nhdplus_NorthAlaska import preprocess_nhdplus
from data.watersheds.preprocess_wbd_ak import preprocess_wbd_ak


NORTH_ALASKA_REGIONS = {"Fairbanks": ["19080306", "19080307"], "Juneau": ["19010301"]}


def main():
    parser = argparse.ArgumentParser(
        description="Preprocess North Alaska DGGS IFSAR DEM, WBD boundaries, NHDPlus hydrography, and FEMA NFHL."
    )
    parser.add_argument(
        "-i",
        "--inputs_dir",
        type=str,
        required=True,
        help="Base directory containing inputs (e.g., /data/inputs)",
    )
    parser.add_argument(
        "-c",
        "--target_crs_number",
        type=str,
        required=False,
        default="3338",
        help="Target EPSG projection number (default: 3338)",
    )
    parser.add_argument(
        "-s",
        "--reference_fabric_file",
        type=str,
        required=True,
        help="Path to shared reference hydrofabric GPKG file",
    )
    parser.add_argument(
        "-e",
        "--output_dem_dir",
        type=str,
        required=True,
        help="Staging base directory for unzipping and intermediary DEM files",
    )
    parser.add_argument(
        "-d", "--date", type=str, required=True, help="Run identifier date string (e.g., 20261026)"
    )
    parser.add_argument(
        "--regions",
        nargs="+",
        choices=list(NORTH_ALASKA_REGIONS.keys()),
        default=list(NORTH_ALASKA_REGIONS.keys()),
        help="Regions to run. Defaults to running both Fairbanks and Juneau.",
    )
    parser.add_argument(
        "--skip-dem", action="store_true", default=False, help="Skip the DEM ingestion and processing step."
    )
    parser.add_argument(
        "--skip-wbd", action="store_true", default=False, help="Skip WBD subsetting and reprojection."
    )
    parser.add_argument(
        "--skip-hydro",
        action="store_true",
        default=False,
        help="Skip hydrography (e.g., flowlines and lakes) preprocessing.",
    )
    parser.add_argument(
        "--skip-nfhl",
        action="store_true",
        default=False,
        help="Skip downloading FEMA NFHL flood hazard data.",
    )

    args = parser.parse_args()

    if not os.path.exists(args.reference_fabric_file) and not args.skip_hydro:
        sys.exit(f"[ERROR] Shared reference fabric file not found: {args.reference_fabric_file}")

    print(f"Starting North Alaska preprocessing for regions: {args.regions}")

    output_dem_dir = os.path.join(args.output_dem_dir, args.date)

    for region in args.regions:
        hucs = NORTH_ALASKA_REGIONS[region]

        region_dem_zip = os.path.join(
            args.inputs_dir, "dems", "ifsar_dtm", region, args.date, "custom_download.zip"
        )
        print(f"region_dem_zip: {region_dem_zip}")
        region_staging_dir = os.path.join(output_dem_dir, region)

        print(f"\n{'='*70}")
        print(f"--> Processing Region: {region}")
        print(f"    Target HUCs: {hucs}")
        print(f"    Target CRS: EPSG:{args.target_crs_number}")
        print(f"    Staging Dir: {region_staging_dir}")
        print(f"    Output Dir: {output_dem_dir}")
        print(f"{'='*70}\n")

        # -------------------------------------------------------------------------
        # 1. DGGS IFSAR Elevation Preprocessing
        # -------------------------------------------------------------------------
        if not args.skip_dem:
            if not os.path.exists(region_dem_zip):
                print(f"[ERROR] DEM archive missing for {region} at: {region_dem_zip}", file=sys.stderr)
                sys.exit(1)

            print(f"[{region}] (1/4) Running DGGS IFSAR DEM preprocessing...")
            preprocess_dggs_ifsar(
                input_dem_zip_file=region_dem_zip,
                output_dem_dir=output_dem_dir,
                region=region,
                hucs=hucs,
                inputs_dir=args.inputs_dir,
                staging_dir=region_staging_dir,
                target_crs_number=args.target_crs_number,
            )
        else:
            print(f"[{region}] (1/4) Skipping DEM preprocessing (--skip-dem passed).")

        # -------------------------------------------------------------------------
        # 2. Watershed Boundaries (WBD) Preprocessing
        # -------------------------------------------------------------------------
        if not args.skip_wbd:
            print(f"[{region}] (2/4) Subsetting & projecting WBD boundaries...")
            preprocess_wbd_ak(
                region=region, target_crs_number=args.target_crs_number, inputs_dir=args.inputs_dir, hucs=hucs
            )
        else:
            print(f"[{region}] (2/4) Skipping WBD preprocessing (--skip-wbd passed).")

        # -------------------------------------------------------------------------
        # 3. FEMA NFHL Hazard Data Acquisition
        # -------------------------------------------------------------------------
        if not args.skip_nfhl:
            print(f"[{region}] (3/4) Fetching FEMA NFHL hazard data...")
            fetch_nfhl_by_hucs(region=region, hucs=hucs, inputs_dir=args.inputs_dir)
        else:
            print(f"[{region}] (3/4) Skipping FEMA NFHL download (--skip-nfhl passed).")

    # -------------------------------------------------------------------------
    # 4. Hydrography Vector Preprocessing (once, for all of North Alaska)
    #    Keeps the whole reference fabric so streams in the HUC buffers used by
    #    preclipping are not dropped. Writes the *_Alaska.gpkg files used by
    #    bash_variables.env.
    # -------------------------------------------------------------------------
    if not args.skip_hydro:
        print("(4/4) Running hydrography preprocessing for all North Alaska regions...")
        preprocess_nhdplus(
            region="Alaska",
            hucs=[huc for region_hucs in NORTH_ALASKA_REGIONS.values() for huc in region_hucs],
            target_crs_number=args.target_crs_number,
            inputs_dir=args.inputs_dir,
            reference_fabric_file=args.reference_fabric_file,
            date=args.date,
            subset_to_region=False,
        )
    else:
        print("(4/4) Skipping hydrography preprocessing (--skip-hydro passed).")

    print("\nNorth Alaska preprocessing completed successfully for all specified regions.")


if __name__ == "__main__":
    main()
