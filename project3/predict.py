#!/usr/bin/env python3
"""Projekat 3 - predikcija nad podacima koji nisu korišćeni za trening."""

import argparse
import csv
import json
import os
import time
from datetime import datetime

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

from features import load_roads, prepare


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    hdfs = os.environ.get("HDFS", "hdfs://namenode:9000")
    p.add_argument("--input", default=f"{hdfs}/osm")
    p.add_argument("--task", choices=["regression", "classification"], default="regression")
    p.add_argument("--models", default="rf,gbt")
    p.add_argument("--model-dir", default=f"{hdfs}/models")
    p.add_argument("--train-pct", type=int, default=60, help="mora biti isti kao pri treningu")
    p.add_argument("--target", choices=["holdout", "unlabeled", "all"], default="holdout")
    p.add_argument("--bbox", help="minLon,minLat,maxLon,maxLat")
    p.add_argument("--from", dest="date_from", help="od (timestamp poslednje izmene)")
    p.add_argument("--to", dest="date_to", help="do")
    p.add_argument("--highway", help="tipovi puta, npr. primary|secondary|residential")
    p.add_argument("--min-length", type=float, default=0, help="minimalna dužina puta [m]")
    p.add_argument("--out", default="/opt/results/p3_predictions",
                   help="izlazni direktorijum (lokalno ili hdfs://) -> csv/ i json/")
    p.add_argument("--results", default="/opt/results")
    p.add_argument("--tag", default="")
    a = p.parse_args()

    spark = SparkSession.builder.appName(f"P3-predict-{a.task}-{a.target}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = prepare(load_roads(spark, a.input), a.task)
    if a.target == "holdout":
        df = df.filter((F.col("bucket") >= a.train_pct) & F.col("label").isNotNull())
    elif a.target == "unlabeled":
        if a.task != "regression":
            raise SystemExit("--target unlabeled ima smisla samo za regression")
        df = df.filter(F.col("label").isNull())
    else:
        df = df.filter((F.col("bucket") >= a.train_pct) | F.col("label").isNull())

    if a.bbox:
        x1, y1, x2, y2 = map(float, a.bbox.split(","))
        df = df.filter(F.col("lon").between(x1, x2) & F.col("lat").between(y1, y2))
    if a.date_from:
        df = df.filter(F.col("timestamp") >= F.to_timestamp(F.lit(a.date_from)))
    if a.date_to:
        df = df.filter(F.col("timestamp") < F.to_timestamp(F.lit(a.date_to)))
    if a.highway:
        df = df.filter(F.col("highway").isin(a.highway.split("|")))
    if a.min_length:
        df = df.filter(F.col("length_m") >= a.min_length)
    df = df.cache()
    n = df.count()
    print(f"\n>>> Broj zapisa za predikciju: {n}")
    if n == 0:
        raise SystemExit("Nema podataka za zadate parametre.")

    base_cols = ["id", "highway", "name", "surface", "lanes", "length_m", "lat", "lon", "timestamp", "label"]
    result = df.select(*base_cols)
    for name in [m.strip() for m in a.models.split(",")]:
        path = f"{a.model_dir.rstrip('/')}/{a.task}/{name}"
        model = PipelineModel.load(path)
        pr = model.transform(df)
        cols = [F.col("id"), F.col("prediction").alias(f"pred_{name}")]
        if a.task == "classification":
            cols.append(F.round(vector_to_array("probability")[1], 4).alias(f"prob_{name}"))
        else:
            cols[1] = F.round(F.col("prediction"), 1).alias(f"pred_{name}")
        result = result.join(pr.select(*cols), on="id", how="left")
    if a.task == "regression":
        result = result.withColumn("pred_rounded_10", F.round(F.col(f"pred_{a.models.split(',')[0].strip()}") / 10) * 10)

    t0 = time.time()
    result = result.withColumn("timestamp", F.date_format("timestamp", "yyyy-MM-dd HH:mm:ss")).cache()
    total = result.count()
    elapsed = time.time() - t0

    metrics = {}
    labeled = result.filter(F.col("label").isNotNull())
    if labeled.limit(1).count():
        for name in [m.strip() for m in a.models.split(",")]:
            c = F.col(f"pred_{name}")
            if a.task == "regression":
                row = labeled.select(F.sqrt(F.avg((c - F.col("label")) ** 2)).alias("rmse"),
                                     F.avg(F.abs(c - F.col("label"))).alias("mae")).first()
                metrics[name] = {"rmse": round(row.rmse, 3), "mae": round(row.mae, 3)}
            else:
                acc = labeled.select(F.avg((c == F.col("label")).cast("double"))).first()[0]
                metrics[name] = {"accuracy": round(acc, 4)}
        print("Metrike na novim (neviđenim) podacima:", metrics)

    print(f"Predikcija završena: {total} zapisa za {elapsed:.2f}s")
    result.orderBy("id").show(15, truncate=25)

    out = a.out.rstrip("/")
    result.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{out}/csv")
    result.coalesce(1).write.mode("overwrite").json(f"{out}/json")
    print(f"Rezultati: {out}/csv  i  {out}/json")

    summary = {"time": datetime.now().isoformat(timespec="seconds"), "task": a.task, "target": a.target,
               "bbox": a.bbox, "from": a.date_from, "to": a.date_to, "highway": a.highway,
               "rows": total, "seconds": round(elapsed, 2), "metrics": metrics}
    os.makedirs(a.results, exist_ok=True)
    with open(os.path.join(a.results, "p3_predict_runs.jsonl"), "a") as fh:
        fh.write(json.dumps(summary, ensure_ascii=False) + "\n")
    executors = max(len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0)
    tpath = os.path.join(a.results, "p3_timings.csv")
    new = not os.path.exists(tpath)
    with open(tpath, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["time", "phase", "task", "model", "tag", "executors", "rows", "seconds"])
        w.writerow([summary["time"], "predict", a.task, a.models, a.tag, executors, total, round(elapsed, 2)])
    spark.stop()


if __name__ == "__main__":
    main()
