#!/usr/bin/env python3
"""Projekat 1 - Spark aplikacija za filtriranje, prebrojavanje i statistiku nad OSM podacima."""

import argparse
import csv
import os
import re
import time
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (StructType, StructField, LongType, DoubleType, IntegerType,
                               StringType, TimestampType)

SCHEMAS = {
    "pois": StructType([
        StructField("id", LongType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
        StructField("category", StringType()), StructField("type", StringType()),
        StructField("name", StringType()), StructField("n_tags", IntegerType()),
        StructField("has_opening_hours", IntegerType()), StructField("wheelchair", StringType()),
        StructField("version", IntegerType()), StructField("changeset", LongType()),
        StructField("uid", LongType()), StructField("timestamp", TimestampType()),
        StructField("year", IntegerType())]),
    "roads": StructType([
        StructField("id", LongType()), StructField("highway", StringType()), StructField("name", StringType()),
        StructField("maxspeed", IntegerType()), StructField("lanes", IntegerType()),
        StructField("oneway", IntegerType()), StructField("surface", StringType()),
        StructField("lit", IntegerType()), StructField("bridge", IntegerType()),
        StructField("tunnel", IntegerType()), StructField("n_nodes", IntegerType()),
        StructField("length_m", DoubleType()), StructField("lat", DoubleType()), StructField("lon", DoubleType()),
        StructField("version", IntegerType()), StructField("changeset", LongType()),
        StructField("uid", LongType()), StructField("timestamp", TimestampType()),
        StructField("year", IntegerType())]),
    "buildings": StructType([
        StructField("id", LongType()), StructField("building", StringType()),
        StructField("levels", IntegerType()), StructField("height", DoubleType()),
        StructField("area_m2", DoubleType()), StructField("n_nodes", IntegerType()),
        StructField("lat", DoubleType()), StructField("lon", DoubleType()),
        StructField("version", IntegerType()), StructField("changeset", LongType()),
        StructField("uid", LongType()), StructField("timestamp", TimestampType()),
        StructField("year", IntegerType())]),
}

COND_RE = re.compile(r"^\s*([A-Za-z_][\w]*)\s*(!=|>=|<=|=|>|<|~)\s*(.*?)\s*$")


def load(spark, base, dataset, fmt):
    path = f"{base.rstrip('/')}/{dataset}.csv" if fmt == "csv" else f"{base.rstrip('/')}/{dataset}.parquet"
    if fmt == "csv":
        return (spark.read.option("header", True).option("escape", '"').option("multiLine", False)
                .option("timestampFormat", "yyyy-MM-dd HH:mm:ss").schema(SCHEMAS[dataset]).csv(path))
    return spark.read.parquet(path)


def parse_conditions(where):
    conds = []
    if not where:
        return conds
    for part in where.split(","):
        if not part.strip():
            continue
        m = COND_RE.match(part)
        if not m:
            raise SystemExit(f"Neispravan uslov: '{part}'. Format: kolona(=,!=,>,<,>=,<=,~)vrednost")
        conds.append(m.groups())
    return conds


def apply_filters(df, a):
    for col, op, val in parse_conditions(a.where):
        c = F.col(col)
        if op in ("=", "!="):
            vals = val.split("|")
            expr = c.isin(vals) if len(vals) > 1 else (c == vals[0])
            df = df.filter(expr if op == "=" else ~expr)
        elif op == "~":
            df = df.filter(F.lower(c).contains(val.lower()))
        else:
            v = float(val)
            df = df.filter({">": c > v, "<": c < v, ">=": c >= v, "<=": c <= v}[op])
    if a.bbox:
        minlon, minlat, maxlon, maxlat = map(float, a.bbox.split(","))
        df = df.filter(F.col("lon").between(minlon, maxlon) & F.col("lat").between(minlat, maxlat))
    if a.date_from:
        df = df.filter(F.col("timestamp") >= F.to_timestamp(F.lit(a.date_from)))
    if a.date_to:
        df = df.filter(F.col("timestamp") < F.to_timestamp(F.lit(a.date_to)))
    if a.only_real:
        df = df.filter(F.col("id") > 0)
    return df


def add_group_columns(df, group_by, grid):
    cols = []
    for g in group_by.split(","):
        g = g.strip()
        if g == "grid":
            df = (df.withColumn("cell_lat", F.round(F.floor(F.col("lat") / grid) * grid, 4))
                    .withColumn("cell_lon", F.round(F.floor(F.col("lon") / grid) * grid, 4)))
            cols += ["cell_lat", "cell_lon"]
        elif g == "decade":
            df = df.withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
            cols.append("decade")
        else:
            cols.append(g)
    return df, cols


def cmd_filter(df, a):
    if a.count_by:
        df, cols = add_group_columns(df, a.count_by, a.grid)
        res = df.groupBy(*cols).count().orderBy(F.desc("count"))
        return res, f"Prebrojavanje po {cols}"
    if a.columns:
        df = df.select(*[c.strip() for c in a.columns.split(",")])
    if a.sort_by:
        orders = [F.desc(c) if a.desc else F.asc(c) for c in a.sort_by.split(",")]
        df = df.orderBy(*orders)
    return df, "Filtrirani zapisi"


def cmd_stats(df, a):
    df, gcols = add_group_columns(df, a.group_by, a.grid) if a.group_by else (df, [])
    aggs = [F.count(F.lit(1)).alias("n_rows")]
    for at in [x.strip() for x in a.attrs.split(",")]:
        c = F.col(at)
        aggs += [F.count(c).alias(f"{at}_count"),
                 F.min(c).alias(f"{at}_min"), F.max(c).alias(f"{at}_max"),
                 F.round(F.avg(c), 3).alias(f"{at}_mean"),
                 F.round(F.stddev_samp(c), 3).alias(f"{at}_std"),
                 F.percentile_approx(c, 0.5, 1000).alias(f"{at}_median"),
                 F.round(F.sum(c), 2).alias(f"{at}_sum")]
    res = df.groupBy(*gcols).agg(*aggs) if gcols else df.agg(*aggs)
    if gcols:
        res = res.filter(F.col("n_rows") >= a.min_count)
        order = a.order_by or "n_rows"
        res = res.orderBy(F.desc(order) if not order.startswith("+") else F.asc(order[1:]))
    return res, f"Statistika za {a.attrs} grupisano po {gcols or 'celom skupu'}"


def build_parser():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--input", default=os.environ.get("HDFS", "hdfs://namenode:9000") + "/osm",
                   help="HDFS direktorijum sa pois.csv/roads.csv/buildings.csv")
    p.add_argument("--format", choices=["csv", "parquet"], default="csv")
    p.add_argument("--dataset", choices=list(SCHEMAS), required=True)
    p.add_argument("--where", help="uslovi, npr. 'highway=primary|secondary,maxspeed>=60,name~bulevar'")
    p.add_argument("--bbox", help="minLon,minLat,maxLon,maxLat (prostorni filter)")
    p.add_argument("--from", dest="date_from", help="vremenski filter od (timestamp poslednje izmene)")
    p.add_argument("--to", dest="date_to", help="vremenski filter do")
    p.add_argument("--only-real", action="store_true", help="izbaci sintetičke (dopunjene) redove")
    p.add_argument("--grid", type=float, default=0.05, help="veličina prostorne ćelije u stepenima (~5km)")
    p.add_argument("--limit", type=int, default=20, help="koliko redova prikazati")
    p.add_argument("--out", help="putanja (HDFS ili lokalno) za upis rezultata kao CSV")
    p.add_argument("--timings", default="/opt/results/p1_timings.csv", help="CSV za merenja vremena")
    p.add_argument("--tag", default="", help="oznaka eksperimenta (npr. '3 workera')")
    sub = p.add_subparsers(dest="cmd", required=True)

    f = sub.add_parser("filter", help="filtriranje, sortiranje, prebrojavanje")
    f.add_argument("--grid", type=float, default=argparse.SUPPRESS, help="veličina ćelije (stepeni)")
    f.add_argument("--sort-by", help="kolona(e) za sortiranje")
    f.add_argument("--desc", action="store_true")
    f.add_argument("--columns", help="koje kolone prikazati")
    f.add_argument("--count-by", help="prebroj po koloni(ama); podržano i 'grid', 'decade'")

    s = sub.add_parser("stats", help="statistički parametri atributa grupisani po atributu")
    s.add_argument("--grid", type=float, default=argparse.SUPPRESS, help="veličina ćelije (stepeni)")
    s.add_argument("--attrs", required=True, help="numerički atributi, npr. maxspeed,lanes,length_m")
    s.add_argument("--group-by", help="kolona(e) za grupisanje; podržano i 'grid', 'decade'")
    s.add_argument("--order-by", help="kolona za sortiranje rezultata (prefiks + za rastuće)")
    s.add_argument("--min-count", type=int, default=1, help="izbaci grupe sa manje redova")
    return p


def log_timing(a, spark, seconds, rows):
    try:
        os.makedirs(os.path.dirname(a.timings), exist_ok=True)
        new = not os.path.exists(a.timings)
        sc = spark.sparkContext
        executors = max(len(sc._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0)
        with open(a.timings, "a", newline="") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["time", "engine", "tag", "executors", "dataset", "cmd", "args", "seconds", "result_rows"])
            w.writerow([datetime.now().isoformat(timespec="seconds"), "spark", a.tag, executors, a.dataset,
                        a.cmd, f"where={a.where} bbox={a.bbox} " +
                        (f"attrs={a.attrs} group_by={a.group_by}" if a.cmd == "stats" else f"count_by={a.count_by} sort={a.sort_by}"),
                        round(seconds, 3), rows])
    except OSError as e:
        print("Upozorenje: ne mogu da upišem merenje:", e)


def main():
    a = build_parser().parse_args()
    spark = SparkSession.builder.appName(f"P1-OSM-{a.dataset}-{a.cmd}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    df = apply_filters(load(spark, a.input, a.dataset, a.format), a)
    res, title = cmd_filter(df, a) if a.cmd == "filter" else cmd_stats(df, a)
    res = res.cache()
    total = res.count()
    elapsed = time.time() - t0

    print("\n" + "=" * 100)
    print(f"{title}  |  dataset={a.dataset}  where={a.where}  bbox={a.bbox}  od={a.date_from} do={a.date_to}")
    print(f"Broj redova rezultata: {total}   |   vreme: {elapsed:.2f}s")
    print("=" * 100)
    res.show(a.limit, truncate=40)
    if a.out:
        res.coalesce(1).write.mode("overwrite").option("header", True).csv(a.out)
        print("Rezultat upisan u", a.out)
    log_timing(a, spark, elapsed, total)
    spark.stop()


if __name__ == "__main__":
    main()
