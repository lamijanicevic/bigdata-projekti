#!/usr/bin/env python3
"""Projekat 1 - ista analiza kao spark_app.py, ali u pandas-u (za poređenje performansi)."""

import argparse
import csv
import os
import sys
import time
from datetime import datetime

import re

import numpy as np
import pandas as pd

COND_RE = re.compile(r"^\s*([A-Za-z_][\w]*)\s*(!=|>=|<=|=|>|<|~)\s*(.*?)\s*$")


def parse_conditions(where):
    conds = []
    for part in (where or "").split(","):
        if part.strip():
            m = COND_RE.match(part)
            if not m:
                sys.exit(f"Neispravan uslov: '{part}'")
            conds.append(m.groups())
    return conds

DTYPES = {"name": "string", "surface": "string", "wheelchair": "string", "building": "string",
          "highway": "string", "category": "string", "type": "string"}


def filter_chunk(df, a):
    for col, op, val in parse_conditions(a.where):
        if op in ("=", "!="):
            vals = val.split("|")
            if pd.api.types.is_numeric_dtype(df[col]):
                # kolone sa praznim poljima pandas cita kao float, pa bi "50" != "50.0"
                m = df[col].isin(pd.to_numeric(pd.Series(vals), errors="coerce").dropna())
            else:
                m = df[col].astype("string").isin(vals)
            df = df[m if op == "=" else ~m]
        elif op == "~":
            df = df[df[col].astype("string").str.lower().str.contains(val.lower(), na=False)]
        else:
            v = float(val)
            s = pd.to_numeric(df[col], errors="coerce")
            df = df[{">": s > v, "<": s < v, ">=": s >= v, "<=": s <= v}[op]]
    if a.bbox:
        minlon, minlat, maxlon, maxlat = map(float, a.bbox.split(","))
        df = df[df.lon.between(minlon, maxlon) & df.lat.between(minlat, maxlat)]
    if a.date_from:
        df = df[df.timestamp >= a.date_from]
    if a.date_to:
        df = df[df.timestamp < a.date_to]
    if a.only_real:
        df = df[df.id > 0]
    return df


def add_groups(df, group_by, grid):
    cols = []
    for g in group_by.split(","):
        g = g.strip()
        if g == "grid":
            df = df.assign(cell_lat=(np.floor(df.lat / grid) * grid).round(4),
                           cell_lon=(np.floor(df.lon / grid) * grid).round(4))
            cols += ["cell_lat", "cell_lon"]
        elif g == "decade":
            df = df.assign(decade=(df.year // 10) * 10)
            cols.append("decade")
        else:
            cols.append(g)
    return df, cols


def run(a):
    path = os.path.join(a.input, f"{a.dataset}.csv")
    reader = pd.read_csv(path, chunksize=a.chunk, dtype=DTYPES, low_memory=False)

    if a.cmd == "filter" and not a.count_by:
        parts = [filter_chunk(c, a) for c in reader]
        res = pd.concat(parts) if parts else pd.DataFrame()
        if a.columns:
            res = res[[c.strip() for c in a.columns.split(",")]]
        if a.sort_by:
            res = res.sort_values(a.sort_by.split(","), ascending=not a.desc)
        return res

    if a.cmd == "filter":
        acc = None
        for c in reader:
            c, cols = add_groups(filter_chunk(c, a), a.count_by, a.grid)
            part = c.groupby(cols, dropna=False).size()
            acc = part if acc is None else acc.add(part, fill_value=0)
        return acc.astype(int).rename("count").reset_index().sort_values("count", ascending=False)

    attrs = [x.strip() for x in a.attrs.split(",")]
    partials = []
    values = []  # za medijanu su potrebne same vrednosti, ne moze iz parcijalnih suma
    for c in reader:
        c = filter_chunk(c, a)
        if a.group_by:
            c, cols = add_groups(c, a.group_by, a.grid)
        else:
            c, cols = c.assign(_all="all"), ["_all"]
        for at in attrs:
            c[at] = pd.to_numeric(c[at], errors="coerce")
        values.append(c[cols + attrs])
        for at in attrs:
            c[f"{at}__sq"] = c[at] ** 2
        g = c.groupby(cols, dropna=False)
        agg = {"n_rows": g.size()}
        for at in attrs:
            agg[f"{at}_count"] = g[at].count()
            agg[f"{at}_sum"] = g[at].sum()
            agg[f"{at}__sq"] = g[f"{at}__sq"].sum()
            agg[f"{at}_min"] = g[at].min()
            agg[f"{at}_max"] = g[at].max()
        partials.append(pd.DataFrame(agg))
    allp = pd.concat(partials)
    gb = allp.groupby(level=list(range(allp.index.nlevels)), dropna=False)
    out = pd.DataFrame({"n_rows": gb["n_rows"].sum()})
    medians = pd.concat(values).groupby(cols, dropna=False)[attrs].median()
    for at in attrs:
        n, s, sq = gb[f"{at}_count"].sum(), gb[f"{at}_sum"].sum(), gb[f"{at}__sq"].sum()
        mean = s / n.replace(0, np.nan)
        var = (sq - n * mean ** 2) / (n - 1).replace(0, np.nan)
        out[f"{at}_count"] = n
        out[f"{at}_min"] = gb[f"{at}_min"].min()
        out[f"{at}_max"] = gb[f"{at}_max"].max()
        out[f"{at}_mean"] = mean.round(3)
        out[f"{at}_std"] = np.sqrt(var.clip(lower=0)).round(3)
        out[f"{at}_median"] = medians[at]
        out[f"{at}_sum"] = s.round(2)
    out = out.reset_index()
    if a.group_by:
        out = out[out.n_rows >= a.min_count]
        order = a.order_by or "n_rows"
        asc = order.startswith("+")
        out = out.sort_values(order.lstrip("+"), ascending=asc)
    else:
        out = out.drop(columns=["_all"])
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default="data/osm")
    p.add_argument("--dataset", choices=["pois", "roads", "buildings"], required=True)
    p.add_argument("--where")
    p.add_argument("--bbox")
    p.add_argument("--from", dest="date_from")
    p.add_argument("--to", dest="date_to")
    p.add_argument("--only-real", action="store_true")
    p.add_argument("--grid", type=float, default=0.05)
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--chunk", type=int, default=500_000)
    p.add_argument("--out")
    p.add_argument("--timings", default="results/p1_timings.csv")
    p.add_argument("--tag", default="standalone")
    sub = p.add_subparsers(dest="cmd", required=True)
    f = sub.add_parser("filter")
    f.add_argument("--grid", type=float, default=argparse.SUPPRESS, help="veličina ćelije (stepeni)")
    f.add_argument("--sort-by")
    f.add_argument("--desc", action="store_true")
    f.add_argument("--columns")
    f.add_argument("--count-by")
    s = sub.add_parser("stats")
    s.add_argument("--grid", type=float, default=argparse.SUPPRESS, help="veličina ćelije (stepeni)")
    s.add_argument("--attrs", required=True)
    s.add_argument("--group-by")
    s.add_argument("--order-by")
    s.add_argument("--min-count", type=int, default=1)
    a = p.parse_args()

    t0 = time.time()
    res = run(a)
    elapsed = time.time() - t0
    pd.set_option("display.width", 200, "display.max_columns", 30)
    print(f"\nBroj redova rezultata: {len(res)}   |   vreme: {elapsed:.2f}s")
    print(res.head(a.limit).to_string(index=False))
    if a.out:
        res.to_csv(a.out, index=False)
    os.makedirs(os.path.dirname(a.timings) or ".", exist_ok=True)
    new = not os.path.exists(a.timings)
    with open(a.timings, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["time", "engine", "tag", "executors", "dataset", "cmd", "args", "seconds", "result_rows"])
        w.writerow([datetime.now().isoformat(timespec="seconds"), "python", a.tag, 0, a.dataset, a.cmd,
                    f"where={a.where} bbox={a.bbox} " +
                    (f"attrs={a.attrs} group_by={a.group_by}" if a.cmd == "stats" else f"count_by={a.count_by} sort={a.sort_by}"),
                    round(elapsed, 3), len(res)])


if __name__ == "__main__":
    main()
