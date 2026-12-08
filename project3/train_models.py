#!/usr/bin/env python3
"""Projekat 3 - trening RF i GBT modela i čuvanje na HDFS."""

import argparse
import csv
import json
import os
import time
from datetime import datetime

from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import (BinaryClassificationEvaluator, MulticlassClassificationEvaluator,
                                   RegressionEvaluator)
from pyspark.ml.regression import GBTRegressor, RandomForestRegressor
from pyspark.ml.tuning import ParamGridBuilder, TrainValidationSplit
from pyspark.sql import SparkSession, functions as F

from features import build_pipeline, feature_names, load_roads, prepare


def estimators(task, quick, seed):
    if task == "regression":
        rf = RandomForestRegressor(labelCol="label", featuresCol="features", seed=seed,
                                   subsamplingRate=0.8, maxBins=64)
        gbt = GBTRegressor(labelCol="label", featuresCol="features", seed=seed, maxBins=64,
                           stepSize=0.1, subsamplingRate=0.8)
    else:
        rf = RandomForestClassifier(labelCol="label", featuresCol="features", seed=seed,
                                    subsamplingRate=0.8, maxBins=64, weightCol="weight")
        gbt = GBTClassifier(labelCol="label", featuresCol="features", seed=seed, maxBins=64,
                            stepSize=0.1, subsamplingRate=0.8, weightCol="weight")
    if quick:
        grid_rf = ParamGridBuilder().addGrid(rf.numTrees, [30]).addGrid(rf.maxDepth, [8]).build()
        grid_gbt = ParamGridBuilder().addGrid(gbt.maxIter, [20]).addGrid(gbt.maxDepth, [5]).build()
    else:
        grid_rf = (ParamGridBuilder().addGrid(rf.numTrees, [50, 100])
                   .addGrid(rf.maxDepth, [8, 12]).build())
        grid_gbt = (ParamGridBuilder().addGrid(gbt.maxIter, [30, 60])
                    .addGrid(gbt.maxDepth, [5, 8]).build())
    return {"rf": (rf, grid_rf), "gbt": (gbt, grid_gbt)}


def evaluate(pred, task):
    if task == "regression":
        ev = RegressionEvaluator(labelCol="label", predictionCol="prediction")
        return {m: round(ev.evaluate(pred, {ev.metricName: m}), 4) for m in ("rmse", "mae", "r2")}
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction")
    mc = MulticlassClassificationEvaluator(labelCol="label", predictionCol="prediction")
    res = {"auc_roc": round(auc.evaluate(pred, {auc.metricName: "areaUnderROC"}), 4),
           "auc_pr": round(auc.evaluate(pred, {auc.metricName: "areaUnderPR"}), 4)}
    for m in ("accuracy", "f1", "weightedPrecision", "weightedRecall"):
        res[m] = round(mc.evaluate(pred, {mc.metricName: m}), 4)
    cm = pred.groupBy("label", "prediction").count().collect()
    res["confusion_matrix"] = {f"true={int(r['label'])}_pred={int(r['prediction'])}": r["count"] for r in cm}
    return res


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    hdfs = os.environ.get("HDFS", "hdfs://namenode:9000")
    p.add_argument("--input", default=f"{hdfs}/osm")
    p.add_argument("--task", choices=["regression", "classification"], default="regression")
    p.add_argument("--models", default="rf,gbt")
    p.add_argument("--model-dir", default=f"{hdfs}/models")
    p.add_argument("--train-pct", type=int, default=60,
                   help="procenat skupa (po hešu id-a) koji se koristi za trening/validaciju/test")
    p.add_argument("--sample", type=float, default=1.0, help="dodatno uzorkovanje (0-1) radi brzine")
    p.add_argument("--train-bbox", help="opciono: trening samo nad oblašću minLon,minLat,maxLon,maxLat")
    p.add_argument("--quick", action="store_true", help="mala mreža hiperparametara (brže)")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--results", default="/opt/results")
    p.add_argument("--tag", default="")
    a = p.parse_args()

    spark = SparkSession.builder.appName(f"P3-train-{a.task}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    os.makedirs(a.results, exist_ok=True)

    df = prepare(load_roads(spark, a.input), a.task)
    df = df.filter((F.col("bucket") < a.train_pct) & F.col("label").isNotNull())
    if a.train_bbox:
        x1, y1, x2, y2 = map(float, a.train_bbox.split(","))
        df = df.filter(F.col("lon").between(x1, x2) & F.col("lat").between(y1, y2))
    if a.sample < 1:
        df = df.sample(fraction=a.sample, seed=a.seed)

    if a.task == "classification":
        pos = df.filter("label = 1").count()
        tot = df.count()
        w1 = (tot - pos) / max(pos, 1)
        df = df.withColumn("weight", F.when(F.col("label") == 1, F.lit(w1)).otherwise(F.lit(1.0)))

    train, test = df.randomSplit([0.7, 0.3], seed=a.seed)
    train, test = train.cache(), test.cache()
    n_train, n_test = train.count(), test.count()
    print(f"\n>>> Zadatak: {a.task} | trening: {n_train} | test: {n_test}")
    if a.task == "regression":
        train.select(F.mean("label").alias("mean_maxspeed"), F.stddev("label").alias("std")).show()
    else:
        train.groupBy("label").count().show()

    evaluator = (RegressionEvaluator(labelCol="label", metricName="rmse") if a.task == "regression"
                 else BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC"))

    summary = {"task": a.task, "train_rows": n_train, "test_rows": n_test, "train_pct": a.train_pct,
               "time": datetime.now().isoformat(timespec="seconds"), "models": {}}
    ests = estimators(a.task, a.quick, a.seed)
    for name in [m.strip() for m in a.models.split(",")]:
        est, grid = ests[name]
        pipe = build_pipeline(a.task, est)
        tvs = TrainValidationSplit(estimator=pipe, estimatorParamMaps=grid, evaluator=evaluator,
                                   trainRatio=0.8, seed=a.seed, parallelism=2)
        t0 = time.time()
        tvs_model = tvs.fit(train)
        t_train = time.time() - t0
        best = tvs_model.bestModel

        t0 = time.time()
        pred = best.transform(test).cache()
        metrics = evaluate(pred, a.task)
        t_test = time.time() - t0

        model_stage = best.stages[-1]
        params = {k.name: v for k, v in model_stage.extractParamMap().items()
                  if k.name in ("numTrees", "maxDepth", "maxIter", "stepSize", "maxBins")}
        if hasattr(model_stage, "getNumTrees"):
            params["numTrees"] = model_stage.getNumTrees
        names = feature_names(best, a.task)
        imp = model_stage.featureImportances.toArray().tolist()
        top = sorted(zip(names, imp), key=lambda x: -x[1])[:20]
        validation = [{"params": {k.name: v for k, v in pm.items()}, "metric": round(m, 4)}
                      for pm, m in zip(grid, tvs_model.validationMetrics)]

        path = f"{a.model_dir.rstrip('/')}/{a.task}/{name}"
        best.write().overwrite().save(path)

        print(f"\n=== {name.upper()} ({a.task}) ===")
        print("Validacija (grid):", validation)
        print("Najbolji parametri:", params)
        print("Test metrike:", {k: v for k, v in metrics.items() if k != 'confusion_matrix'})
        print(f"Vreme treninga: {t_train:.1f}s | evaluacije: {t_test:.1f}s | model: {path}")
        print("Top feature-i:", [(n, round(v, 3)) for n, v in top[:8]])

        summary["models"][name] = {"path": path, "best_params": params, "validation": validation,
                                   "test_metrics": metrics, "train_seconds": round(t_train, 2),
                                   "eval_seconds": round(t_test, 2),
                                   "feature_importance": [[n, round(v, 5)] for n, v in top]}
        keep = ["id", "highway", "lat", "lon", "label", "prediction"]
        (pred.select(*keep).limit(50000).toPandas()
             .to_csv(os.path.join(a.results, f"p3_test_{a.task}_{name}.csv"), index=False))
        executors = max(len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1, 0)
        tpath = os.path.join(a.results, "p3_timings.csv")
        new = not os.path.exists(tpath)
        with open(tpath, "a", newline="") as fh:
            w = csv.writer(fh)
            if new:
                w.writerow(["time", "phase", "task", "model", "tag", "executors", "rows", "seconds"])
            w.writerow([summary["time"], "train", a.task, name, a.tag, executors, n_train, round(t_train, 2)])

    with open(os.path.join(a.results, f"p3_metrics_{a.task}.json"), "w") as fh:
        json.dump(summary, fh, indent=2, ensure_ascii=False)
    print(f"\nMetrike sačuvane u {a.results}/p3_metrics_{a.task}.json")
    spark.stop()


if __name__ == "__main__":
    main()
