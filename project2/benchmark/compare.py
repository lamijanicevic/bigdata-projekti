#!/usr/bin/env python3
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

spark_csv = sys.argv[1] if len(sys.argv) > 1 else "results/p2_spark_metrics.csv"
flink_csv = sys.argv[2] if len(sys.argv) > 2 else "results/p2_flink_metrics.csv"
out = sys.argv[3] if len(sys.argv) > 3 else "results/p2_benchmark.png"

rows = []
try:
    s = pd.read_csv(spark_csv)
    s = s[s.input_rows > 0].fillna({"tag": ""})
    q = s.groupby(["tag", "run", "query"]).processed_rows_per_s.median().unstack("query").fillna(0)
    fcd_cols = [c for c in ("traffic", "traffic_poi") if c in q]
    g = q.get("pollution", pd.Series(0.0, index=q.index)) + (q[fcd_cols].max(axis=1) if fcd_cols else 0)
    lat = s.groupby(["tag", "run"]).batch_ms.median()
    for (tag, run), thr in g.items():
        rows.append({"engine": "Spark", "config": tag or str(run), "throughput": thr, "latency_ms": lat[(tag, run)]})
except FileNotFoundError:
    print("Nema Spark metrika")
try:
    f = pd.read_csv(flink_csv)
    src = f[f.vertex.str.contains("Source")]
    src = src[src.records_out_per_s > 0].fillna({"tag": ""})
    g = src.groupby(["tag", "job", "wall_time"]).records_out_per_s.sum().groupby(["tag", "job"]).median()
    for (tag, job), thr in g.items():
        rows.append({"engine": "Flink", "config": tag or job[:8], "throughput": thr, "latency_ms": None})
except FileNotFoundError:
    print("Nema Flink metrika")

df = pd.DataFrame(rows)
if df.empty:
    raise SystemExit("Nema podataka.")
print(df.round(1).to_string(index=False))
df["label"] = df.engine + "\n" + df.config.astype(str)
fig, ax = plt.subplots(figsize=(11, 5))
colors = ["#e25a1c" if e == "Spark" else "#5aa1e2" for e in df.engine]
ax.bar(df.label, df.throughput, color=colors)
for i, v in enumerate(df.throughput):
    ax.text(i, v, f"{v:,.0f}", ha="center", va="bottom", fontsize=8)
ax.set_ylabel("obrađeno zapisa / s (medijana)")
ax.set_title("Projekat 2 - propusna moć: Spark Structured Streaming vs Flink (veće je bolje)")
plt.xticks(fontsize=8)
plt.tight_layout()
plt.savefig(out, dpi=130)
print("Sačuvano:", out)
