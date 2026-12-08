#!/usr/bin/env python3
"""Dopuna skupa podataka sintetičkim redovima do zadate veličine."""

import argparse
import os

import numpy as np
import pandas as pd

NOISE_COLS = {"length_m": 0.15, "area_m2": 0.15, "height": 0.10}
INT_COLS = ["id", "maxspeed", "lanes", "oneway", "lit", "bridge", "tunnel", "levels", "n_nodes",
            "version", "changeset", "uid", "year", "n_tags", "has_opening_hours"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("csv")
    p.add_argument("--target-mb", type=float, required=True)
    p.add_argument("--chunk", type=int, default=200_000)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()

    rng = np.random.default_rng(a.seed)
    target = a.target_mb * 1e6
    rnd = 0
    while os.path.getsize(a.csv) < target:
        rnd += 1
        for chunk in pd.read_csv(a.csv, chunksize=a.chunk, low_memory=False,
                                 dtype={c: "Int64" for c in INT_COLS}):
            chunk = chunk[chunk["id"] > 0].copy()
            if chunk.empty:
                continue
            n = len(chunk)
            chunk["id"] = -(chunk["id"].abs() * 1000 + rnd)  # do 999 rundi bez sudara id-eva
            chunk["lat"] = (chunk["lat"] + rng.normal(0, 0.002, n)).round(7)
            chunk["lon"] = (chunk["lon"] + rng.normal(0, 0.002, n)).round(7)
            for col, rel in NOISE_COLS.items():
                if col in chunk:
                    chunk[col] = (chunk[col] * (1 + rng.normal(0, rel, n))).clip(lower=0).round(2)
            chunk.to_csv(a.csv, mode="a", header=False, index=False)
            if os.path.getsize(a.csv) >= target:
                break
        print(f"runda {rnd}: {os.path.getsize(a.csv) / 1e6:.0f} MB")
    print("Gotovo.")


if __name__ == "__main__":
    main()
