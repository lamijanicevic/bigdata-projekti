#!/usr/bin/env python3
"""SUMO FCD / emission XML -> CSV."""

import argparse
import csv
import os
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta

FCD_COLS = ["ts", "sim_time", "vehicle_id", "vtype", "lon", "lat", "speed", "angle", "edge", "lane",
            "street", "pos"]
EM_COLS = ["ts", "sim_time", "vehicle_id", "eclass", "lon", "lat", "speed", "edge", "lane", "street",
           "CO2", "CO", "HC", "NOx", "PMx", "fuel", "noise", "waiting"]


def load_street_names(net_path):
    names = {}
    for _, el in ET.iterparse(net_path, events=("end",)):
        if el.tag == "edge":
            eid = el.get("id")
            if eid and not eid.startswith(":"):
                names[eid] = el.get("name", "")
        if el.tag in ("edge", "junction", "connection"):
            el.clear()
    return names


def edge_of(lane):
    return lane.rsplit("_", 1)[0] if lane else ""


def convert(xml_path, out_path, kind, start, names):
    cols = FCD_COLS if kind == "fcd" else EM_COLS
    n = 0
    t0 = time.time()
    with open(out_path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(cols)
        sim_t, ts = 0.0, start
        for ev, el in ET.iterparse(xml_path, events=("start", "end")):
            if ev == "start" and el.tag == "timestep":
                sim_t = float(el.get("time"))
                ts = (start + timedelta(seconds=sim_t)).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            elif ev == "end" and el.tag == "vehicle":
                lane = el.get("lane", "")
                edge = edge_of(lane)
                g = el.get
                if kind == "fcd":
                    w.writerow([ts, sim_t, g("id"), g("type"), g("x"), g("y"), g("speed"), g("angle"),
                                edge, lane, names.get(edge, ""), g("pos")])
                else:
                    w.writerow([ts, sim_t, g("id"), g("eclass"), g("x"), g("y"), g("speed"), edge, lane,
                                names.get(edge, ""), g("CO2"), g("CO"), g("HC"), g("NOx"), g("PMx"),
                                g("fuel"), g("noise"), g("waiting")])
                n += 1
                el.clear()
            elif ev == "end" and el.tag == "timestep":
                el.clear()
    print(f"  {kind}: {n} zapisa, {os.path.getsize(out_path) / 1e6:.0f} MB, {time.time() - t0:.0f}s -> {out_path}")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--net", required=True)
    p.add_argument("--fcd")
    p.add_argument("--emission")
    p.add_argument("--start", default="2026-12-08 07:00:00", help="realno vreme početka simulacije")
    p.add_argument("--out", default="data/sumo")
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    start = datetime.strptime(a.start, "%Y-%m-%d %H:%M:%S")
    names = load_street_names(a.net)
    print(f"Mreža: {len(names)} ulica (edge), {sum(1 for v in names.values() if v)} sa nazivom")
    if a.fcd:
        convert(a.fcd, os.path.join(a.out, "fcd.csv"), "fcd", start, names)
    if a.emission:
        convert(a.emission, os.path.join(a.out, "emission.csv"), "emission", start, names)


if __name__ == "__main__":
    main()
