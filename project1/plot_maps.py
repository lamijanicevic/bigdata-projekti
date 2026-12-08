#!/usr/bin/env python3
"""Projekat 1 - dve mape Srbije iz podataka: mreža puteva i gustina zgrada po ćelijama.

Mapa puteva crta centar svakog pravog puta iz roads.csv.
Toplotna mapa crta rezultat komande:
  spark_app.py --dataset buildings --out <dir> stats --attrs levels,area_m2 --group-by grid
"""

import argparse
import glob
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap, LogNorm

BG = "#140D2B"
MAJOR = {"motorway", "trunk", "primary", "secondary",
         "motorway_link", "trunk_link", "primary_link", "secondary_link"}


def roads_map(path, out):
    df = pd.read_csv(path, usecols=["id", "highway", "lat", "lon"], low_memory=False)
    df = df[df.id > 0]
    major = df.highway.isin(MAJOR)
    fig = plt.figure(figsize=(9, 12), dpi=200, facecolor=BG)
    ax = fig.add_axes([0, 0, 1, 1], facecolor=BG)
    ax.scatter(df.lon[~major], df.lat[~major], s=0.15, c="#8F7BF0", alpha=0.35, linewidths=0)
    ax.scatter(df.lon[major], df.lat[major], s=0.6, c="#F0B8E8", alpha=0.9, linewidths=0)
    ax.set_aspect(1 / np.cos(np.radians(44)))
    ax.axis("off")
    fig.savefig(out, facecolor=BG)
    plt.close(fig)
    print(f"{len(df):,} puteva ({major.sum():,} glavnih) -> {out}")


def density_map(spark_out, out, grid):
    files = glob.glob(os.path.join(spark_out, "part-*.csv"))
    if not files:
        raise SystemExit(f"Nema rezultata u {spark_out}")
    df = pd.concat(pd.read_csv(f) for f in files)
    lats = np.arange(df.cell_lat.min(), df.cell_lat.max() + grid, grid)
    lons = np.arange(df.cell_lon.min(), df.cell_lon.max() + grid, grid)
    z = np.full((len(lats), len(lons)), np.nan)
    i = np.round((df.cell_lat - lats[0]) / grid).astype(int)
    j = np.round((df.cell_lon - lons[0]) / grid).astype(int)
    z[i, j] = df.n_rows
    cmap = LinearSegmentedColormap.from_list("hc", ["#2B1D63", "#6E5BB8", "#B8A4FF", "#F0B8E8", "#FFF4FB"])
    cmap.set_bad(BG)
    fig = plt.figure(figsize=(9, 12), dpi=200, facecolor=BG)
    ax = fig.add_axes([0, 0, 1, 1], facecolor=BG)
    ax.pcolormesh(lons, lats, np.ma.masked_invalid(z), cmap=cmap, norm=LogNorm(vmin=30, vmax=np.nanmax(z)),
                  shading="nearest")
    ax.set_aspect(1 / np.cos(np.radians(44)))
    ax.axis("off")
    fig.savefig(out, facecolor=BG)
    plt.close(fig)
    top = df.sort_values("n_rows", ascending=False).head(5)
    print(f"{len(df)} ćelija -> {out}\nNajgušće ćelije:\n{top[['cell_lat', 'cell_lon', 'n_rows']].to_string(index=False)}")


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--roads", default="/data/osm/roads.csv")
    p.add_argument("--grid-result", default="/opt/results/p1_grid_buildings")
    p.add_argument("--grid", type=float, default=0.05)
    p.add_argument("--out", default="/opt/results")
    a = p.parse_args()
    roads_map(a.roads, os.path.join(a.out, "p1_map_roads.png"))
    density_map(a.grid_result, os.path.join(a.out, "p1_map_buildings.png"), a.grid)


if __name__ == "__main__":
    main()
