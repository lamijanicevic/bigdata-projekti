#!/usr/bin/env python3
"""Preuzimanje značajnih objekata u gradu sa OSM-a (Overpass API)."""

import argparse
import csv
import json
import os
import urllib.parse
import urllib.request

OVERPASS = "https://overpass-api.de/api/interpreter"
SELECT = {
    "amenity": ["hospital", "clinic", "school", "kindergarten", "university", "college",
                "bus_station", "marketplace", "townhall", "place_of_worship", "fuel", "library"],
    "leisure": ["park", "stadium", "sports_centre"],
    "shop": ["mall", "supermarket"],
    "tourism": ["museum", "hotel"],
}


def from_overpass(bbox, limit):
    w, s, e, n = bbox.split(",")
    parts = []
    for key, vals in SELECT.items():
        rx = "|".join(vals)
        parts.append(f'nwr["{key}"~"^({rx})$"]["name"]({s},{w},{n},{e});')
    q = f"[out:json][timeout:90];({''.join(parts)});out center tags;"
    data = urllib.parse.urlencode({"data": q}).encode()
    req = urllib.request.Request(OVERPASS, data=data, headers={"User-Agent": "bigdata-student-project"})
    with urllib.request.urlopen(req, timeout=120) as r:
        els = json.load(r)["elements"]
    rows = []
    for el in els:
        tags = el.get("tags", {})
        lat = el.get("lat") or el.get("center", {}).get("lat")
        lon = el.get("lon") or el.get("center", {}).get("lon")
        typ = next((f"{k}={tags[k]}" for k in SELECT if tags.get(k) in SELECT[k]), None)
        if lat and lon and typ:
            rows.append({"poi_id": f"{el['type'][0]}{el['id']}", "name": tags.get("name"), "type": typ,
                         "lat": round(lat, 7), "lon": round(lon, 7)})
    return rows[:limit]


def from_csv(path, bbox, limit):
    w, s, e, n = map(float, bbox.split(","))
    rows = []
    with open(path, encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            if r["category"] in SELECT and r["type"] in SELECT[r["category"]] and r["name"]:
                lat, lon = float(r["lat"]), float(r["lon"])
                if s <= lat <= n and w <= lon <= e:
                    rows.append({"poi_id": f"n{r['id']}", "name": r["name"],
                                 "type": f"{r['category']}={r['type']}", "lat": lat, "lon": lon})
    return rows[:limit]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--bbox", default="20.4700,43.1150,20.5600,43.1650", help="west,south,east,north")
    p.add_argument("--from-csv", help="pois.csv iz Projekta 1 (umesto Overpass API-ja)")
    p.add_argument("--limit", type=int, default=200)
    p.add_argument("--out", default="data/sumo/pois.csv")
    a = p.parse_args()
    rows = from_csv(a.from_csv, a.bbox, a.limit) if a.from_csv else from_overpass(a.bbox, a.limit)
    seen, uniq = set(), []
    for r in rows:
        k = (r["name"], r["type"])
        if k not in seen:
            seen.add(k)
            uniq.append(r)
    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["poi_id", "name", "type", "lat", "lon"])
        w.writeheader()
        w.writerows(uniq)
    print(f"{len(uniq)} entiteta -> {a.out}")
    for r in uniq[:15]:
        print(f"  {r['type']:<28} {r['name']}")


if __name__ == "__main__":
    main()
