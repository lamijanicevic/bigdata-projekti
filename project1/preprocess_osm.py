#!/usr/bin/env python3
"""Konverzija Geofabrik .osm.pbf fajlova u CSV (pois, roads, buildings).

Može da primi više fajlova koji se upisuju u iste tabele. Tako se Srbija pravi od dva
Geofabrik ekstrakta: europe/serbia i europe/kosovo (Geofabrik Kosovo i Metohiju daje kao
poseban fajl). Elementi na granici postoje u oba fajla, pa se svaki id upisuje samo jednom.
"""

import argparse
import csv
import math
import os
import re
import time

import osmium

POI_KEYS = ["amenity", "shop", "tourism", "leisure", "healthcare", "office",
            "public_transport", "railway", "historic", "craft", "sport", "place"]

POI_COLS = ["id", "lat", "lon", "category", "type", "name", "n_tags", "has_opening_hours",
            "wheelchair", "version", "changeset", "uid", "timestamp", "year"]
ROAD_COLS = ["id", "highway", "name", "maxspeed", "lanes", "oneway", "surface", "lit",
             "bridge", "tunnel", "n_nodes", "length_m", "lat", "lon",
             "version", "changeset", "uid", "timestamp", "year"]
BUILDING_COLS = ["id", "building", "levels", "height", "area_m2", "n_nodes", "lat", "lon",
                 "version", "changeset", "uid", "timestamp", "year"]

NUM_RE = re.compile(r"^\s*(\d+(?:[.,]\d+)?)")
EARTH_R = 6371008.8

# Implicitna ograničenja po Zakonu o bezbednosti saobraćaja (OSM wiki: Default speed limits, RS)
MAXSPEED_ZONES = {"RS:urban": 50, "RS:rural": 80, "RS:trunk": 100, "RS:motorway": 130,
                  "RS:living_street": 10}


def maxspeed(v):
    if v is None:
        return ""
    if v.strip() in MAXSPEED_ZONES:
        return MAXSPEED_ZONES[v.strip()]
    return to_num(v, True)


def to_num(v, as_int=False):
    if v is None:
        return ""
    m = NUM_RE.match(v)
    if not m:
        return ""
    x = float(m.group(1).replace(",", "."))
    if "mph" in v:
        x *= 1.609344
    return int(round(x)) if as_int else round(x, 2)


def yes_no(v):
    if v is None:
        return ""
    return 1 if v.lower() in ("yes", "true", "1", "-1", "viaduct", "building_passage", "culvert") else 0


def ts(obj):
    t = obj.timestamp
    return t.strftime("%Y-%m-%d %H:%M:%S"), t.year


def polygon_area_m2(coords):
    if len(coords) < 4:
        return 0.0
    lat0 = math.radians(sum(c[1] for c in coords) / len(coords))
    pts = [(math.radians(lon) * EARTH_R * math.cos(lat0), math.radians(lat) * EARTH_R)
           for lon, lat in coords]
    s = 0.0
    for (x1, y1), (x2, y2) in zip(pts, pts[1:]):
        s += x1 * y2 - x2 * y1
    return abs(s) / 2.0


class OsmToCsv(osmium.SimpleHandler):
    def __init__(self, out_dir):
        super().__init__()
        os.makedirs(out_dir, exist_ok=True)
        self.files = {}
        self.writers = {}
        for name, cols in (("pois", POI_COLS), ("roads", ROAD_COLS), ("buildings", BUILDING_COLS)):
            f = open(os.path.join(out_dir, f"{name}.csv"), "w", newline="", encoding="utf-8")
            w = csv.writer(f, quoting=csv.QUOTE_MINIMAL)
            w.writerow(cols)
            self.files[name], self.writers[name] = f, w
        self.counts = {"pois": 0, "roads": 0, "buildings": 0}
        self.seen_nodes, self.seen_ways = set(), set()

    def close(self):
        for f in self.files.values():
            f.close()

    def node(self, n):
        if not n.tags or n.id in self.seen_nodes:
            return
        for key in POI_KEYS:
            val = n.tags.get(key)
            if val:
                t, y = ts(n)
                self.seen_nodes.add(n.id)
                self.writers["pois"].writerow([
                    n.id, round(n.location.lat, 7), round(n.location.lon, 7), key, val,
                    n.tags.get("name", ""), len(n.tags), int("opening_hours" in n.tags),
                    n.tags.get("wheelchair", ""), n.version, n.changeset, n.uid, t, y])
                self.counts["pois"] += 1
                return

    def way(self, w):
        hw = w.tags.get("highway")
        bld = w.tags.get("building")
        if (not hw and not bld) or w.id in self.seen_ways:
            return
        coords = []
        for nd in w.nodes:
            if nd.location.valid():
                coords.append((nd.location.lon, nd.location.lat))
        if len(coords) < 2:
            return
        lat = round(sum(c[1] for c in coords) / len(coords), 7)
        lon = round(sum(c[0] for c in coords) / len(coords), 7)
        t, y = ts(w)
        self.seen_ways.add(w.id)
        if hw:
            try:
                length = osmium.geom.haversine_distance(w.nodes)
            except Exception:
                length = 0.0
            self.writers["roads"].writerow([
                w.id, hw, w.tags.get("name", ""), maxspeed(w.tags.get("maxspeed")),
                to_num(w.tags.get("lanes"), True), yes_no(w.tags.get("oneway")),
                w.tags.get("surface", ""), yes_no(w.tags.get("lit")),
                yes_no(w.tags.get("bridge")), yes_no(w.tags.get("tunnel")),
                len(coords), round(length, 2), lat, lon, w.version, w.changeset, w.uid, t, y])
            self.counts["roads"] += 1
        elif bld:
            self.writers["buildings"].writerow([
                w.id, bld, to_num(w.tags.get("building:levels"), True),
                to_num(w.tags.get("height")), round(polygon_area_m2(coords), 2),
                len(coords), lat, lon, w.version, w.changeset, w.uid, t, y])
            self.counts["buildings"] += 1


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("input", nargs="+", help="putanja do .osm.pbf (ili .osm) fajla; može ih biti više")
    p.add_argument("--out", default="data/osm", help="izlazni direktorijum za CSV fajlove")
    a = p.parse_args()

    start = time.time()
    h = OsmToCsv(a.out)
    for path in a.input:
        h.apply_file(path, locations=True, idx="flex_mem")
        print(f"  {os.path.basename(path)}: {h.counts}")
    h.close()
    print(f"Gotovo za {time.time() - start:.1f}s: {h.counts}")
    for name in h.counts:
        path = os.path.join(a.out, f"{name}.csv")
        print(f"  {path}: {os.path.getsize(path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
