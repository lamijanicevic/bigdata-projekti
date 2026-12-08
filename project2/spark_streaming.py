#!/usr/bin/env python3
"""Projekat 2 - Spark Structured Streaming analiza zagađenja i saobraćaja."""

import argparse
import csv
import os
import time
import uuid
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

EARTH_R = 6371000.0
POLLUTANTS = ["CO2", "CO", "HC", "NOx", "PMx", "noise"]

FCD_SCHEMA = StructType([StructField(c, DoubleType() if c in ("sim_time", "lon", "lat", "speed", "angle", "pos")
                                     else StringType())
                         for c in ["ts", "sim_time", "vehicle_id", "vtype", "lon", "lat", "speed",
                                   "angle", "edge", "lane", "street", "pos"]])
EM_SCHEMA = StructType([StructField(c, StringType() if c in ("ts", "vehicle_id", "eclass", "edge", "lane", "street")
                                    else DoubleType())
                        for c in ["ts", "sim_time", "vehicle_id", "eclass", "lon", "lat", "speed", "edge",
                                  "lane", "street", "CO2", "CO", "HC", "NOx", "PMx", "fuel", "noise", "waiting"]])


def read_topic(spark, a, topic, schema):
    if a.source_dir:
        raw = spark.readStream.schema(schema).json(f"{a.source_dir}/{topic}")
        return (raw.withColumn("event_time", F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss.SSS"))
                .withWatermark("event_time", f"{a.watermark} seconds"))
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", topic)
           .option("startingOffsets", a.starting_offsets)
           .option("maxOffsetsPerTrigger", a.max_offsets)
           .option("failOnDataLoss", "false")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("r")).select("r.*")
            .withColumn("event_time", F.to_timestamp("ts", "yyyy-MM-dd HH:mm:ss.SSS"))
            .withWatermark("event_time", f"{a.watermark} seconds"))


def distance_m(lat1, lon1, lat2, lon2):
    dlat = F.radians(lat2 - lat1)
    dlon = F.radians(lon2 - lon1)
    h = (F.sin(dlat / 2) ** 2 +
         F.cos(F.radians(lat1)) * F.cos(F.radians(lat2)) * F.sin(dlon / 2) ** 2)
    return 2 * EARTH_R * F.asin(F.sqrt(h))


def near_pois(stream, pois, radius):
    deg = radius / 111_000.0 * 1.5
    cond = ((F.abs(stream.lat - pois.poi_lat) < deg) & (F.abs(stream.lon - pois.poi_lon) < deg * 1.5) &
            (distance_m(stream.lat, stream.lon, pois.poi_lat, pois.poi_lon) <= radius))
    return stream.join(F.broadcast(pois), cond, "inner")


def window_col(a):
    w = f"{a.window} seconds"
    if a.window_type == "sliding":
        return F.window("event_time", w, f"{a.slide} seconds")
    return F.window("event_time", w)


def to_output(df, kind):
    cols = {
        "engine": F.lit("spark"), "type": F.lit(kind),
        "window_start": F.date_format("window.start", "yyyy-MM-dd HH:mm:ss"),
        "window_end": F.date_format("window.end", "yyyy-MM-dd HH:mm:ss"),
    }
    out = df.select(*[v.alias(k) for k, v in cols.items()], *[c for c in df.columns if c != "window"])
    return out.select(F.col("entity_id").cast("string").alias("key"),
                      F.to_json(F.struct(*out.columns)).alias("value"))


def build_queries(spark, a):
    pois = (spark.read.option("header", True).option("inferSchema", True).csv(a.pois)
            .select(F.col("poi_id").cast("string"), F.col("name").alias("poi_name"),
                    F.col("type").alias("poi_type"), F.col("lat").cast("double").alias("poi_lat"),
                    F.col("lon").cast("double").alias("poi_lon")))
    print(f"Prostorni entiteti: {pois.count()}")
    attrs = [x.strip() for x in a.attrs.split(",") if x.strip()]
    bad = set(attrs) - set(POLLUTANTS)
    if bad:
        raise SystemExit(f"Nepoznati atributi {bad}; dozvoljeno: {POLLUTANTS}")

    em = read_topic(spark, a, a.emission_topic, EM_SCHEMA)
    fcd = read_topic(spark, a, a.fcd_topic, FCD_SCHEMA)
    win = window_col(a)

    pol = (near_pois(em, pois, a.radius)
           .groupBy(win, "poi_id", "poi_name", "poi_type", "poi_lat", "poi_lon")
           .agg(F.count(F.lit(1)).alias("records"),
                F.approx_count_distinct("vehicle_id").alias("vehicles"),
                *[F.round(F.avg(c), 3).alias(f"avg_{c}") for c in attrs],
                *[F.round(F.max(c), 3).alias(f"max_{c}") for c in attrs],
                *[F.round(F.sum(c), 2).alias(f"sum_{c}") for c in attrs if c != "noise"])
           .withColumnRenamed("poi_id", "entity_id").withColumnRenamed("poi_name", "entity_name")
           .withColumnRenamed("poi_type", "entity_type").withColumnRenamed("poi_lat", "lat")
           .withColumnRenamed("poi_lon", "lon"))

    traffic = (fcd.filter(~F.col("edge").startswith(":"))
               .groupBy(win, "edge", "street")
               .agg(F.approx_count_distinct("vehicle_id").alias("vehicles"),
                    F.count(F.lit(1)).alias("records"),
                    F.round(F.avg("speed") * 3.6, 2).alias("avg_speed_kmh"),
                    F.round(F.avg("lat"), 6).alias("lat"), F.round(F.avg("lon"), 6).alias("lon"))
               .filter(F.col("vehicles") >= a.min_vehicles)
               .withColumnRenamed("edge", "entity_id").withColumnRenamed("street", "entity_name")
               .withColumn("entity_type", F.lit("street")))

    traffic_poi = (near_pois(fcd, pois, a.radius)
                   .groupBy(win, "poi_id", "poi_name", "poi_type", "poi_lat", "poi_lon")
                   .agg(F.approx_count_distinct("vehicle_id").alias("vehicles"),
                        F.count(F.lit(1)).alias("records"),
                        F.round(F.avg("speed") * 3.6, 2).alias("avg_speed_kmh"))
                   .withColumnRenamed("poi_id", "entity_id").withColumnRenamed("poi_name", "entity_name")
                   .withColumnRenamed("poi_type", "entity_type").withColumnRenamed("poi_lat", "lat")
                   .withColumnRenamed("poi_lon", "lon"))
    return {"pollution": pol, "traffic": traffic, "traffic_poi": traffic_poi}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--bootstrap", default="kafka:9092")
    p.add_argument("--fcd-topic", default="sumo-fcd")
    p.add_argument("--emission-topic", default="sumo-emission")
    p.add_argument("--output-topic", default="analytics-spark")
    p.add_argument("--pois", default="file:///data/sumo/pois.csv")
    p.add_argument("--window", type=int, default=60, help="veličina prozora [s]")
    p.add_argument("--window-type", choices=["tumbling", "sliding"], default="tumbling")
    p.add_argument("--slide", type=int, default=20, help="korak sliding prozora [s]")
    p.add_argument("--attrs", default="CO2,CO,HC,NOx,PMx,noise", help="atributi zagađenja")
    p.add_argument("--radius", type=float, default=300, help="radijus oko entiteta [m]")
    p.add_argument("--min-vehicles", type=int, default=1, help="prikaži ulice sa bar N vozila")
    p.add_argument("--watermark", type=int, default=30, help="dozvoljeno kašnjenje događaja [s]")
    p.add_argument("--trigger", type=int, default=10, help="mikro-batch na svakih N sekundi")
    p.add_argument("--output-mode", choices=["update", "append"], default="update")
    p.add_argument("--starting-offsets", default="latest", choices=["latest", "earliest"])
    p.add_argument("--max-offsets", type=int, default=500_000, help="max poruka po mikro-batch-u")
    p.add_argument("--queries", default="pollution,traffic,traffic_poi")
    p.add_argument("--console", action="store_true", help="ispiši rezultate i na konzolu")
    p.add_argument("--checkpoint", default="hdfs://namenode:9000/checkpoints/p2-spark")
    p.add_argument("--metrics", default="/opt/results/p2_spark_metrics.csv")
    p.add_argument("--sink", choices=["kafka", "console"], default="kafka")
    p.add_argument("--source-dir", help="(test) čitaj JSON fajlove iz <dir>/<topic>/ umesto iz Kafke")
    p.add_argument("--tag", default="")
    p.add_argument("--duration", type=int, default=0, help="zaustavi posle N sekundi (0 = beskonačno)")
    a = p.parse_args()

    spark = (SparkSession.builder.appName(f"P2-Spark-Streaming-{a.window_type}-{a.window}s")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.sql.streaming.metricsEnabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    run_id = uuid.uuid4().hex[:8]
    print(f"Prozor: {a.window_type} {a.window}s" + (f" / korak {a.slide}s" if a.window_type == "sliding" else "")
          + f" | atributi: {a.attrs} | radijus: {a.radius} m | run={run_id}")

    queries = []
    for name, df in build_queries(spark, a).items():
        if name not in a.queries.split(","):
            continue
        writer = to_output(df, name).writeStream
        if a.sink == "kafka":
            writer = (writer.format("kafka").option("kafka.bootstrap.servers", a.bootstrap)
                      .option("topic", a.output_topic))
        else:
            writer = writer.format("console").option("truncate", False).option("numRows", 10)
        q = (writer
             .option("checkpointLocation", f"{a.checkpoint}/{run_id}/{name}")
             .outputMode(a.output_mode).trigger(processingTime=f"{a.trigger} seconds")
             .queryName(name).start())
        queries.append(q)
        if a.console:
            queries.append(df.writeStream.format("console").option("truncate", False).option("numRows", 15)
                           .outputMode(a.output_mode).trigger(processingTime=f"{a.trigger} seconds")
                           .queryName(f"{name}_console").start())

    os.makedirs(os.path.dirname(a.metrics), exist_ok=True)
    new = not os.path.exists(a.metrics)
    seen = {}
    t_end = time.time() + a.duration if a.duration else None
    executors = max(len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0)
    with open(a.metrics, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["wall_time", "run", "tag", "executors", "window", "window_type", "query", "batch",
                        "input_rows", "input_rows_per_s", "processed_rows_per_s", "batch_ms", "state_rows"])
        try:
            while any(q.isActive for q in queries):
                for q in queries:
                    if q.name.endswith("_console"):
                        continue
                    for lp in q.recentProgress:
                        if lp["batchId"] <= seen.get(q.name, -1):
                            continue
                        seen[q.name] = lp["batchId"]
                        state = sum(s.get("numRowsTotal", 0) for s in lp.get("stateOperators", []))
                        row = [datetime.now().isoformat(timespec="seconds"), run_id, a.tag, executors,
                               a.window, a.window_type, q.name, lp["batchId"], lp["numInputRows"],
                               round(lp.get("inputRowsPerSecond") or 0, 1),
                               round(lp.get("processedRowsPerSecond") or 0, 1),
                               lp["durationMs"].get("triggerExecution", 0), state]
                        w.writerow(row)
                        fh.flush()
                        if lp["numInputRows"]:
                            print(f"[{q.name}] batch {lp['batchId']}: {lp['numInputRows']} redova, "
                                  f"{row[10]:,.0f} red/s obrađeno, {row[11]} ms")
                if t_end and time.time() > t_end:
                    break
                time.sleep(2)
        except KeyboardInterrupt:
            pass
    for q in queries:
        q.stop()
    spark.stop()


if __name__ == "__main__":
    main()
