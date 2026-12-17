#!/usr/bin/env python3
"""
Precomputes a list of HUC8s intersecting the U.S. international land borders (Canada and Mexico).

The U.S. outline is built by dissolving the state boundaries. Only the parts of that outline that lie
within a buffer of the neighboring countries are kept, so coastlines and open-lake shorelines far from
Canada/Mexico are excluded.

Usage:
python3 /foss_fim/data/wbd/filter_international_huc8s.py \
    -w /data/inputs/wbd/WBD_National_HUC8.gpkg \
    -b /data/inputs/USGS_State_Boundaries/s_11au16.shp \
    -c /data/inputs/Natural_Earth/ne_10m_admin_0_countries.shp \
    -o /data/inputs/huc_lists/international_huc8s_<YYYYMMDD>.lst
"""

import argparse

import geopandas as gpd


NEIGHBOR_COUNTRIES = ["Canada", "Mexico"]
DEFAULT_BUFFER_M = 2000  # absorbs misalignment between the states and countries datasets
PROJECTED_CRS = "EPSG:5070"  # meters, needed for the buffer


def generate_international_border_hucs(
    wbd_path, boundary_path, countries_path, output_file, buffer_m=DEFAULT_BUFFER_M
):
    """
    Writes a sorted list of HUC8s that intersect the U.S.-Canada and U.S.-Mexico land borders.

    Parameters
    ----------
    wbd_path : str
        Path to WBD HUC8 layer (must contain a HUC8 column).
    boundary_path : str
        Path to state boundary polygons (e.g. s_11au16.shp).
    countries_path : str
        Path to Natural Earth admin_0 countries polygons (uses the ADMIN column).
    output_file : str
        Output text file, one HUC8 per line.
    buffer_m : float
        Buffer (meters) applied to neighbor-country polygons before intersecting with the U.S. outline.
    """
    print(f"Loading boundary layer: {boundary_path}")
    us = gpd.read_file(boundary_path).to_crs(PROJECTED_CRS)

    print("Dissolving state polygons into a unified national boundary...")
    us = us.dissolve()
    us["geometry"] = us.geometry.make_valid()
    us_perimeter = us.boundary.iloc[0]

    print(f"Loading countries layer: {countries_path}")
    countries = gpd.read_file(countries_path)
    neighbors = countries[countries["ADMIN"].isin(NEIGHBOR_COUNTRIES)]
    missing = set(NEIGHBOR_COUNTRIES) - set(neighbors["ADMIN"])
    if missing:
        raise ValueError(f"Countries not found in {countries_path}: {sorted(missing)}")
    neighbors = neighbors.to_crs(PROJECTED_CRS)

    print(f"Buffering {', '.join(NEIGHBOR_COUNTRIES)} by {buffer_m} m...")
    neighbor_zone = neighbors.geometry.make_valid().buffer(buffer_m).union_all()

    # Keep only the part of the U.S. outline that lies against Canada/Mexico (drops coastlines)
    border_line = us_perimeter.intersection(neighbor_zone)
    if border_line.is_empty:
        raise ValueError("International border line is empty; check inputs and CRS.")
    print(f"International border length: {border_line.length / 1000:,.0f} km")

    print(f"Loading WBD HUC8 layer: {wbd_path}")
    wbd = gpd.read_file(wbd_path).to_crs(PROJECTED_CRS)

    print("Identifying HUC8s intersecting the international land border...")
    border = gpd.GeoDataFrame(geometry=[border_line], crs=PROJECTED_CRS)
    border_hucs = gpd.sjoin(wbd, border, predicate="intersects")

    # Extract clean, sorted 8-digit HUC strings (preserving leading zeros)
    border_huc_list = sorted({str(huc).zfill(8) for huc in border_hucs["HUC8"]})

    print(f"\nFound {len(border_huc_list)} international border HUC8s.")

    with open(output_file, "w") as f:
        for huc in border_huc_list:
            f.write(f"{huc}\n")

    print(f"Saved border HUC8 list to text file: {output_file}")


def main():
    parser = argparse.ArgumentParser(
        description="Extract HUC8 IDs intersecting the U.S.-Canada and U.S.-Mexico land borders."
    )
    parser.add_argument("-w", "--wbd", required=True, help="Path to WBD National HUC8 layer.")
    parser.add_argument(
        "-b", "--boundary", required=True, help="Path to state boundary shapefile (e.g. s_11au16.shp)."
    )
    parser.add_argument(
        "-c",
        "--countries",
        required=True,
        help="Path to Natural Earth admin_0 countries (e.g. ne_10m_admin_0_countries.shp).",
    )
    parser.add_argument("-o", "--output_file", required=True, help="Output filename.")
    parser.add_argument(
        "-d",
        "--buffer_m",
        type=float,
        default=DEFAULT_BUFFER_M,
        help=f"Buffer (m) around neighbor countries. Default {DEFAULT_BUFFER_M}.",
    )

    args = parser.parse_args()
    generate_international_border_hucs(
        args.wbd, args.boundary, args.countries, args.output_file, args.buffer_m
    )


if __name__ == "__main__":
    main()
