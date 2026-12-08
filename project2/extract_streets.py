#!/usr/bin/env python3
"""Iz OSM isečka grada izdvaja ulice kao GeoJSON, da mapa ima podlogu i bez interneta.

Folium mapa inače vuče podlogu sa OpenStreetMap servera, a oni ne služe stranice
otvorene direktno sa diska (file://). Sa ovim slojem ulice se vide uvek.

    python3 project2/extract_streets.py data/sumo/work/novipazar_bbox.osm.xml data/sumo/streets.geojson
"""

import json
import sys
import xml.etree.ElementTree as ET

ROADS = {"motorway", "trunk", "primary", "secondary", "tertiary", "unclassified", "residential",
         "living_street", "service", "motorway_link", "trunk_link", "primary_link", "secondary_link",
         "tertiary_link", "pedestrian", "road"}
MAJOR = {"motorway", "trunk", "primary", "secondary", "motorway_link", "trunk_link", "primary_link",
         "secondary_link"}


def main(src, dst):
    nodes, feats = {}, []
    for _, el in ET.iterparse(src, events=("end",)):
        if el.tag == "node":
            nodes[el.get("id")] = (round(float(el.get("lon")), 5), round(float(el.get("lat")), 5))
            el.clear()
        elif el.tag == "way":
            tags = {t.get("k"): t.get("v") for t in el.findall("tag")}
            hw = tags.get("highway")
            if hw in ROADS:
                pts = [nodes[n.get("ref")] for n in el.findall("nd") if n.get("ref") in nodes]
                if len(pts) >= 2:
                    feats.append({"type": "Feature",
                                  "properties": {"name": tags.get("name", ""), "highway": hw,
                                                 "major": hw in MAJOR},
                                  "geometry": {"type": "LineString", "coordinates": pts}})
            el.clear()
    with open(dst, "w", encoding="utf-8") as f:
        json.dump({"type": "FeatureCollection", "features": feats}, f, ensure_ascii=False,
                  separators=(",", ":"))
    print(f"{len(feats)} ulica -> {dst}")


if __name__ == "__main__":
    main(*(sys.argv[1:3] if len(sys.argv) > 2 else
           ("data/sumo/work/novipazar_bbox.osm.xml", "data/sumo/streets.geojson")))
