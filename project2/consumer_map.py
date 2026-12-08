#!/usr/bin/env python3
"""Čita rezultate analize sa Kafke i crta Folium mapu."""

import argparse
import json
import os
import time
from collections import defaultdict

import folium
from branca.colormap import LinearColormap
from kafka import KafkaConsumer


def draw(latest, a):
    pts = [(v["lat"], v["lon"]) for v in latest.values() if v.get("lat") is not None]
    if not pts:
        return
    center = [sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)]
    # Podloga: ulice iz OSM isečka (rade i kad se mapa otvori direktno sa diska).
    # OpenStreetMap pločice ostaju kao dodatni sloj; one rade samo preko web servera.
    m = folium.Map(location=center, zoom_start=14, tiles=None)
    m.get_root().header.add_child(folium.Element("<style>.leaflet-container{background:#F4F2F8}</style>"))
    folium.TileLayer("OpenStreetMap", name="OSM karta (samo preko servera)", overlay=True, show=False).add_to(m)
    if a.streets and os.path.exists(a.streets):
        with open(a.streets, encoding="utf-8") as f:
            streets = json.load(f)
        folium.GeoJson(streets, name="Ulice (OpenStreetMap)",
                       style_function=lambda ft: {"color": "#8C86A8" if ft["properties"]["major"] else "#BDB8D0",
                                                  "weight": 4 if ft["properties"]["major"] else 2,
                                                  "opacity": 0.9},
                       tooltip=folium.GeoJsonTooltip(fields=["name", "highway"], aliases=["ulica", "tip"])
                       ).add_to(m)
    layers = {}
    for eng in sorted({k[0] for k in latest}):
        for typ in ("pollution", "traffic", "traffic_poi"):
            layers[(eng, typ)] = folium.FeatureGroup(name=f"{eng}: {typ}", show=(typ != "traffic_poi"))

    pol = [v.get(a.metric) for k, v in latest.items() if k[1] == "pollution" and v.get(a.metric) is not None]
    lo, hi = (min(pol), max(pol)) if pol else (0, 1)
    if hi <= lo:
        hi = lo + 1
    cmap = LinearColormap(["green", "yellow", "red"], vmin=lo, vmax=hi,
                          caption=f"{a.metric} (poslednji prozor)") if pol else None
    max_veh = max([v.get("vehicles", 1) for k, v in latest.items() if k[1] == "traffic"] or [1])

    for (eng, typ, _), v in latest.items():
        if v.get("lat") is None:
            continue
        info = "<br>".join(f"<b>{k}</b>: {val}" for k, val in v.items() if k not in ("lat", "lon"))
        popup = folium.Popup(info, max_width=380)
        if typ == "pollution" and cmap:
            val = v.get(a.metric)
            folium.Circle([v["lat"], v["lon"]], radius=a.radius, color=cmap(val), fill=True, fill_opacity=0.45,
                          popup=popup, tooltip=f"{v['entity_name']}: {a.metric}={val}").add_to(layers[(eng, typ)])
        elif typ == "traffic":
            r = 3 + 15 * (v.get("vehicles", 0) / max_veh)
            folium.CircleMarker([v["lat"], v["lon"]], radius=r, color="#3366cc", fill=True, fill_opacity=0.6,
                                popup=popup, tooltip=f"{v.get('entity_name') or v['entity_id']}: "
                                                     f"{v.get('vehicles')} vozila").add_to(layers[(eng, typ)])
        elif typ == "traffic_poi":
            folium.Marker([v["lat"], v["lon"]], popup=popup,
                          tooltip=f"{v['entity_name']}: {v.get('vehicles')} vozila u blizini",
                          icon=folium.Icon(color="purple", icon="info-sign")).add_to(layers[(eng, typ)])
    for fg in layers.values():
        fg.add_to(m)
    if cmap:
        cmap.add_to(m)
    folium.LayerControl(collapsed=False).add_to(m)
    m.save(a.map)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--topics", default="analytics-spark,analytics-flink")
    p.add_argument("--metric", default="avg_CO2", help="npr. avg_CO2, avg_NOx, avg_PMx, avg_noise")
    p.add_argument("--radius", type=float, default=300)
    p.add_argument("--every", type=int, default=10, help="osveži mapu na svakih N sekundi")
    p.add_argument("--map", default="results/p2_map.html")
    p.add_argument("--streets", default="data/sumo/streets.geojson",
                   help="GeoJSON ulica za podlogu (project2/extract_streets.py)")
    p.add_argument("--from-beginning", action="store_true")
    p.add_argument("--top", type=int, default=8)
    a = p.parse_args()

    os.makedirs(os.path.dirname(a.map) or ".", exist_ok=True)
    topics = a.topics.split(",")
    cons = KafkaConsumer(*topics, bootstrap_servers=a.bootstrap,
                         auto_offset_reset="earliest" if a.from_beginning else "latest",
                         group_id=None, value_deserializer=lambda b: json.loads(b.decode()))
    logs = {t: open(os.path.join(os.path.dirname(a.map) or ".", f"p2_results_{t}.jsonl"), "a") for t in topics}
    latest = {}
    count = defaultdict(int)
    last_draw = time.time()
    print(f"Slušam {topics} ... (Ctrl+C za kraj)")
    try:
        while True:
            batch = cons.poll(timeout_ms=1000)
            for tp, msgs in batch.items():
                for msg in msgs:
                    v = msg.value
                    logs[tp.topic].write(json.dumps(v, ensure_ascii=False) + "\n")
                    key = (v.get("engine"), v.get("type"), v.get("entity_id"))
                    old = latest.get(key)
                    if old is None or v["window_end"] >= old["window_end"]:
                        latest[key] = v
                    count[(v.get("engine"), v.get("type"))] += 1
            if time.time() - last_draw >= a.every and latest:
                last_draw = time.time()
                for f in logs.values():
                    f.flush()
                print("\n" + "=" * 90)
                print("Primljeno:", dict(count))
                for eng in sorted({k[0] for k in latest}):
                    pol = sorted((v for k, v in latest.items() if k[0] == eng and k[1] == "pollution"),
                                 key=lambda v: -(v.get(a.metric) or 0))[:a.top]
                    if pol:
                        print(f"[{eng}] Zagađenje ({a.metric}) - prozor {pol[0]['window_start']} - {pol[0]['window_end']}")
                        for v in pol:
                            print(f"   {v['entity_name'][:35]:<35} {v.get(a.metric)!s:>10}  vozila={v.get('vehicles')}")
                    tr = sorted((v for k, v in latest.items() if k[0] == eng and k[1] == "traffic"),
                                key=lambda v: -v.get("vehicles", 0))[:a.top]
                    if tr:
                        print(f"[{eng}] Najprometnije ulice (poslednji prozor)")
                        for v in tr:
                            print(f"   {(v.get('entity_name') or v['entity_id'])[:35]:<35} {v['vehicles']:>5} vozila"
                                  f"  {v.get('avg_speed_kmh')} km/h  [{v['window_start'][11:]}-{v['window_end'][11:]}]")
                draw(latest, a)
                print(f"Mapa osvežena: {a.map}")
    except KeyboardInterrupt:
        pass
    finally:
        draw(latest, a)
        for f in logs.values():
            f.close()


if __name__ == "__main__":
    main()
