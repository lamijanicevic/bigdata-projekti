#!/usr/bin/env python3
"""Projekat 2 - ista analiza u Flink-u (PyFlink Table API)."""

import argparse
import csv
import math

from pyflink.table import DataTypes, EnvironmentSettings, TableEnvironment
from pyflink.table.udf import TableFunction, udtf

POLLUTANTS = ["CO2", "CO", "HC", "NOx", "PMx", "noise"]
EARTH_R = 6371000.0


class NearPois(TableFunction):

    def __init__(self, pois, radius):
        self.pois = pois
        self.radius = radius
        self.deg = radius / 111_000.0 * 1.5

    def eval(self, lat, lon):
        if lat is None or lon is None:
            return
        for pid, name, typ, plat, plon in self.pois:
            if abs(lat - plat) > self.deg or abs(lon - plon) > self.deg * 1.5:
                continue
            dlat, dlon = math.radians(plat - lat), math.radians(plon - lon)
            h = (math.sin(dlat / 2) ** 2 +
                 math.cos(math.radians(lat)) * math.cos(math.radians(plat)) * math.sin(dlon / 2) ** 2)
            if 2 * EARTH_R * math.asin(math.sqrt(h)) <= self.radius:
                yield pid, name, typ, plat, plon


def kafka_source(name, topic, cols, a):
    col_sql = ",\n  ".join(f"`{c}` {t}" for c, t in cols)
    return f"""
CREATE TABLE {name} (
  {col_sql},
  event_time AS TO_TIMESTAMP(`ts`, 'yyyy-MM-dd HH:mm:ss.SSS'),
  WATERMARK FOR event_time AS event_time - INTERVAL '{a.watermark}' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = '{topic}',
  'properties.bootstrap.servers' = '{a.bootstrap}',
  'properties.group.id' = 'flink-p2-{name}',
  'scan.startup.mode' = '{a.starting_offsets}-offset',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true',
  'json.fail-on-missing-field' = 'false'
)"""


def window_tvf(table, a):
    if a.window_type == "sliding":
        return (f"TABLE(HOP(TABLE {table}, DESCRIPTOR(event_time), "
                f"INTERVAL '{a.slide}' SECOND, INTERVAL '{a.window}' SECOND))")
    return f"TABLE(TUMBLE(TABLE {table}, DESCRIPTOR(event_time), INTERVAL '{a.window}' SECOND))"


def json_obj(pairs):
    return "JSON_OBJECT(" + ", ".join(f"'{k}' VALUE {v}" for k, v in pairs) + ")"


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--fcd-topic", default="sumo-fcd")
    p.add_argument("--emission-topic", default="sumo-emission")
    p.add_argument("--output-topic", default="analytics-flink")
    p.add_argument("--pois", default="/data/sumo/pois.csv")
    p.add_argument("--window", type=int, default=60)
    p.add_argument("--window-type", choices=["tumbling", "sliding"], default="tumbling")
    p.add_argument("--slide", type=int, default=20)
    p.add_argument("--attrs", default="CO2,CO,HC,NOx,PMx,noise")
    p.add_argument("--radius", type=float, default=300)
    p.add_argument("--min-vehicles", type=int, default=1)
    p.add_argument("--watermark", type=int, default=30)
    p.add_argument("--starting-offsets", choices=["latest", "earliest"], default="latest")
    p.add_argument("--parallelism", type=int, default=2)
    p.add_argument("--queries", default="pollution,traffic,traffic_poi")
    p.add_argument("--print", action="store_true", help="umesto u Kafku, ispiši rezultate (stdout TM-a)")
    p.add_argument("--wait", action="store_true", help="klijent čeka završetak posla")
    a = p.parse_args()

    attrs = [x.strip() for x in a.attrs.split(",") if x.strip()]
    if set(attrs) - set(POLLUTANTS):
        raise SystemExit(f"Dozvoljeni atributi: {POLLUTANTS}")

    with open(a.pois, encoding="utf-8") as fh:
        pois = [(r["poi_id"], r["name"], r["type"], float(r["lat"]), float(r["lon"])) for r in csv.DictReader(fh)]
    print(f"Prostorni entiteti: {len(pois)} | prozor: {a.window_type} {a.window}s | radijus {a.radius} m")

    t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())
    conf = t_env.get_config()
    conf.set("parallelism.default", str(a.parallelism))
    conf.set("pipeline.name", f"P2-Flink-{a.window_type}-{a.window}s")
    conf.set("python.executable", "python3")
    conf.set("python.fn-execution.bundle.size", "5000")
    conf.set("table.exec.source.idle-timeout", "10 s")
    conf.set("table.exec.mini-batch.enabled", "true")
    conf.set("table.exec.mini-batch.allow-latency", "2 s")
    conf.set("table.exec.mini-batch.size", "5000")

    fcd_cols = [("ts", "STRING"), ("sim_time", "DOUBLE"), ("vehicle_id", "STRING"), ("vtype", "STRING"),
                ("lon", "DOUBLE"), ("lat", "DOUBLE"), ("speed", "DOUBLE"), ("angle", "DOUBLE"),
                ("edge", "STRING"), ("lane", "STRING"), ("street", "STRING"), ("pos", "DOUBLE")]
    em_cols = [("ts", "STRING"), ("sim_time", "DOUBLE"), ("vehicle_id", "STRING"), ("eclass", "STRING"),
               ("lon", "DOUBLE"), ("lat", "DOUBLE"), ("speed", "DOUBLE"), ("edge", "STRING"),
               ("lane", "STRING"), ("street", "STRING")] + [(c, "DOUBLE") for c in POLLUTANTS + ["fuel", "waiting"]]
    t_env.execute_sql(kafka_source("fcd", a.fcd_topic, fcd_cols, a))
    t_env.execute_sql(kafka_source("emission", a.emission_topic, em_cols, a))

    near = udtf(NearPois(pois, a.radius),
                result_types=[DataTypes.STRING(), DataTypes.STRING(), DataTypes.STRING(),
                              DataTypes.DOUBLE(), DataTypes.DOUBLE()])
    t_env.create_temporary_function("near_pois", near)

    for src in ("emission", "fcd"):
        t_env.execute_sql(f"""
CREATE TEMPORARY VIEW {src}_poi AS
SELECT s.*, p.poi_id, p.poi_name, p.poi_type, p.poi_lat, p.poi_lon
FROM {src} AS s, LATERAL TABLE(near_pois(s.lat, s.lon)) AS p(poi_id, poi_name, poi_type, poi_lat, poi_lon)""")

    if a.print:
        t_env.execute_sql("CREATE TABLE results (`key` STRING, `value` STRING) WITH ('connector' = 'print')")
    else:
        t_env.execute_sql(f"""
CREATE TABLE results (`key` STRING, `value` STRING) WITH (
  'connector' = 'kafka', 'topic' = '{a.output_topic}',
  'properties.bootstrap.servers' = '{a.bootstrap}',
  'key.format' = 'raw', 'key.fields' = 'key',
  'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY'
)""")

    win = [("engine", "'flink'"),
           ("window_start", "DATE_FORMAT(window_start, 'yyyy-MM-dd HH:mm:ss')"),
           ("window_end", "DATE_FORMAT(window_end, 'yyyy-MM-dd HH:mm:ss')")]
    poi_fields = [("entity_id", "poi_id"), ("entity_name", "poi_name"), ("entity_type", "poi_type"),
                  ("lat", "poi_lat"), ("lon", "poi_lon")]
    poi_group = "window_start, window_end, poi_id, poi_name, poi_type, poi_lat, poi_lon"

    pol_aggs = ([("records", "COUNT(*)"), ("vehicles", "COUNT(DISTINCT vehicle_id)")] +
                [(f"avg_{c}", f"ROUND(AVG(`{c}`), 3)") for c in attrs] +
                [(f"max_{c}", f"ROUND(MAX(`{c}`), 3)") for c in attrs] +
                [(f"sum_{c}", f"ROUND(SUM(`{c}`), 2)") for c in attrs if c != "noise"])
    sql = {
        "pollution": f"""
INSERT INTO results
SELECT poi_id, {json_obj(win[:1] + [("type", "'pollution'")] + win[1:] + poi_fields + pol_aggs)}
FROM {window_tvf('emission_poi', a)}
GROUP BY {poi_group}""",
        "traffic": f"""
INSERT INTO results
SELECT edge, {json_obj(win[:1] + [("type", "'traffic'")] + win[1:] + [
            ("entity_id", "edge"), ("entity_name", "street"), ("entity_type", "'street'"),
            ("vehicles", "COUNT(DISTINCT vehicle_id)"), ("records", "COUNT(*)"),
            ("avg_speed_kmh", "ROUND(AVG(speed) * 3.6, 2)"),
            ("lat", "ROUND(AVG(lat), 6)"), ("lon", "ROUND(AVG(lon), 6)")])}
FROM {window_tvf('fcd', a)}
WHERE edge NOT LIKE ':%'
GROUP BY window_start, window_end, edge, street
HAVING COUNT(DISTINCT vehicle_id) >= {a.min_vehicles}""",
        "traffic_poi": f"""
INSERT INTO results
SELECT poi_id, {json_obj(win[:1] + [("type", "'traffic_poi'")] + win[1:] + poi_fields + [
            ("vehicles", "COUNT(DISTINCT vehicle_id)"), ("records", "COUNT(*)"),
            ("avg_speed_kmh", "ROUND(AVG(speed) * 3.6, 2)")])}
FROM {window_tvf('fcd_poi', a)}
GROUP BY {poi_group}""",
    }

    stmt = t_env.create_statement_set()
    for name in a.queries.split(","):
        print(f"--- {name} ---{sql[name]}")
        stmt.add_insert_sql(sql[name])
    res = stmt.execute()
    jid = res.get_job_client().get_job_id() if res.get_job_client() else "?"
    print(f"Flink posao poslat: job id = {jid}  (UI: http://localhost:8081)")
    if a.wait:
        res.wait()


if __name__ == "__main__":
    main()
