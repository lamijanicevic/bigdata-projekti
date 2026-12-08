#!/usr/bin/env python3
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

src = sys.argv[1] if len(sys.argv) > 1 else "results/p1_timings.csv"
dst = sys.argv[2] if len(sys.argv) > 2 else "results/p1_benchmark.png"

df = pd.read_csv(src)
df["config"] = df.apply(lambda r: "Python (1 proces)" if r.engine == "python" else f"Spark {r.tag}".strip(), axis=1)
df["upit"] = df.dataset + " / " + df.cmd + "\n" + df.args.str.slice(0, 45)
pivot = df.groupby(["upit", "config"]).seconds.mean().unstack("config")
order = ["Python (1 proces)"] + sorted(c for c in pivot.columns if c != "Python (1 proces)")
pivot = pivot[[c for c in order if c in pivot.columns]]

ax = pivot.plot(kind="bar", figsize=(13, 6), width=0.8)
ax.set_ylabel("prosečno vreme izvršavanja [s]")
ax.set_xlabel("")
ax.set_title("Projekat 1 - poređenje performansi (manje je bolje)")
plt.xticks(rotation=0, fontsize=8)
plt.tight_layout()
plt.savefig(dst, dpi=130)
print(pivot.round(2).to_string())
print("Sačuvano:", dst)
