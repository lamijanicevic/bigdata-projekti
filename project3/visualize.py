#!/usr/bin/env python3
"""Grafici i mapa rezultata predikcije."""

import argparse
import glob
import json
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns

sns.set_theme(style="whitegrid")


def read_spark_csv(path):
    files = glob.glob(os.path.join(path, "csv", "part-*.csv")) or glob.glob(os.path.join(path, "part-*.csv"))
    if not files and path.endswith(".csv"):
        files = [path]
    if not files:
        raise SystemExit(f"Nema CSV fajlova u {path}")
    return pd.concat(pd.read_csv(f) for f in files)


def save(fig, out, name):
    p = os.path.join(out, name)
    fig.tight_layout()
    fig.savefig(p, dpi=130)
    plt.close(fig)
    print("  ->", p)


def regression_plots(df, out, models, prefix):
    lab = df.dropna(subset=["label"])
    if len(lab):
        fig, axes = plt.subplots(1, len(models), figsize=(6 * len(models), 5), squeeze=False)
        for ax, m in zip(axes[0], models):
            s = lab.sample(min(len(lab), 20000), random_state=1)
            ax.scatter(s.label, s[f"pred_{m}"], s=6, alpha=0.3)
            lim = [0, max(s.label.max(), s[f"pred_{m}"].max()) + 5]
            ax.plot(lim, lim, "r--", lw=1)
            rmse = np.sqrt(((lab[f"pred_{m}"] - lab.label) ** 2).mean())
            ax.set(title=f"{m.upper()}: stvarno vs predviđeno (RMSE={rmse:.2f})",
                   xlabel="stvarno ograničenje [km/h]", ylabel="predviđeno [km/h]")
        save(fig, out, f"{prefix}_true_vs_pred.png")

        fig, ax = plt.subplots(figsize=(8, 5))
        for m in models:
            sns.histplot(lab[f"pred_{m}"] - lab.label, bins=60, kde=True, ax=ax, label=m.upper(),
                         stat="density", alpha=0.4)
        ax.set(title="Raspodela greške (predviđeno - stvarno)", xlabel="greška [km/h]")
        ax.legend()
        save(fig, out, f"{prefix}_error_hist.png")

        fig, ax = plt.subplots(figsize=(11, 5))
        err = lab.assign(**{f"abs_err_{m}": (lab[f"pred_{m}"] - lab.label).abs() for m in models})
        e = err.groupby("highway")[[f"abs_err_{m}" for m in models]].mean().sort_values(f"abs_err_{models[0]}")
        e.columns = [m.upper() for m in models]
        e.plot(kind="bar", ax=ax)
        ax.set(title="Srednja apsolutna greška po tipu puta", ylabel="MAE [km/h]", xlabel="")
        save(fig, out, f"{prefix}_mae_by_highway.png")

    m = models[0]
    order = df.groupby("highway")[f"pred_{m}"].median().sort_values(ascending=False).index
    fig, ax = plt.subplots(figsize=(12, 5))
    sns.boxplot(data=df, x="highway", y=f"pred_{m}", order=order, ax=ax, showfliers=False)
    ax.set(title=f"Predviđeno ograničenje brzine po tipu puta ({m.upper()})", ylabel="km/h", xlabel="")
    plt.setp(ax.get_xticklabels(), rotation=30, ha="right")
    save(fig, out, f"{prefix}_pred_by_highway.png")


def roc_points(y, score):
    order = np.argsort(-np.asarray(score))
    y = np.asarray(y)[order]
    tps, fps = np.cumsum(y == 1), np.cumsum(y == 0)
    tpr = np.r_[0, tps / max(tps[-1], 1)]
    fpr = np.r_[0, fps / max(fps[-1], 1)]
    return fpr, tpr, float(np.sum((fpr[1:] - fpr[:-1]) * (tpr[1:] + tpr[:-1]) / 2))


def classification_plots(df, out, models, prefix):
    lab = df.dropna(subset=["label"])
    if not len(lab):
        return
    fig, ax = plt.subplots(figsize=(6, 6))
    for m in models:
        fpr, tpr, auc = roc_points(lab.label.values, lab[f"prob_{m}"].values)
        ax.plot(fpr, tpr, label=f"{m.upper()} (AUC={auc:.3f})")
    ax.plot([0, 1], [0, 1], "k--", lw=1)
    ax.set(title="ROC kriva - glavni vs ostali putevi", xlabel="FPR", ylabel="TPR")
    ax.legend()
    save(fig, out, f"{prefix}_roc.png")

    fig, axes = plt.subplots(1, len(models), figsize=(5 * len(models), 4), squeeze=False)
    for ax, m in zip(axes[0], models):
        cm = pd.crosstab(lab.label.astype(int), lab[f"pred_{m}"].astype(int),
                         rownames=["stvarno"], colnames=["predviđeno"])
        sns.heatmap(cm, annot=True, fmt="d", cmap="Blues", ax=ax)
        ax.set_title(f"Confusion matrix - {m.upper()}")
    save(fig, out, f"{prefix}_confusion.png")

    fig, ax = plt.subplots(figsize=(8, 5))
    for m in models:
        sns.kdeplot(data=lab, x=f"prob_{m}", hue="label", ax=ax, common_norm=False, fill=True, alpha=0.2)
    ax.set(title="Raspodela verovatnoće klase 'glavni put'", xlabel="P(glavni)")
    save(fig, out, f"{prefix}_prob_dist.png")


def map_plot(df, out, models, task, prefix):
    try:
        import plotly.express as px
    except ImportError:
        return
    m = models[0]
    col = f"pred_{m}" if task == "regression" else f"prob_{m}"
    s = df.sample(min(len(df), 30000), random_state=1)
    new_api = hasattr(px, "scatter_map")
    scatter = px.scatter_map if new_api else px.scatter_mapbox
    fig = scatter(s, lat="lat", lon="lon", color=col, hover_name="name",
                            hover_data=["highway", "label"] + [f"pred_{x}" for x in models],
                            color_continuous_scale="Turbo", zoom=7, height=750,
                            title=f"Predikcije ({m.upper()}) - {task}")
    fig.update_layout(margin=dict(l=0, r=0, t=40, b=0),
                      **({"map_style": "open-street-map"} if new_api else {"mapbox_style": "open-street-map"}))
    p = os.path.join(out, f"{prefix}_map.html")
    fig.write_html(p, include_plotlyjs="cdn")
    print("  ->", p)


def metrics_plots(results, out, task):
    path = os.path.join(results, f"p3_metrics_{task}.json")
    if not os.path.exists(path):
        return
    met = json.load(open(path))
    models = list(met["models"])
    keys = ["rmse", "mae", "r2"] if task == "regression" else ["auc_roc", "auc_pr", "accuracy", "f1"]
    tbl = pd.DataFrame({m.upper(): {k: met["models"][m]["test_metrics"][k] for k in keys} for m in models})
    fig, ax = plt.subplots(figsize=(8, 4.5))
    tbl.plot(kind="bar", ax=ax)
    ax.set(title=f"Test metrike RF vs GBT ({task})", xlabel="")
    plt.setp(ax.get_xticklabels(), rotation=0)
    for c in ax.containers:
        ax.bar_label(c, fmt="%.3f", fontsize=8)
    save(fig, out, f"{task}_metrics.png")

    fig, axes = plt.subplots(1, len(models), figsize=(7 * len(models), 6), squeeze=False)
    for ax, m in zip(axes[0], models):
        fi = pd.DataFrame(met["models"][m]["feature_importance"][:15], columns=["feature", "imp"])
        sns.barplot(data=fi, y="feature", x="imp", ax=ax)
        ax.set(title=f"Važnost feature-a - {m.upper()}", xlabel="važnost", ylabel="")
    save(fig, out, f"{task}_feature_importance.png")

    rows = []
    for m in models:
        for v in met["models"][m]["validation"]:
            rows.append({"model": m.upper(), "params": ", ".join(f"{k}={x}" for k, x in v["params"].items()),
                         "metric": v["metric"]})
    if rows:
        vd = pd.DataFrame(rows)
        fig, ax = plt.subplots(figsize=(10, 4))
        sns.barplot(data=vd, x="metric", y="params", hue="model", ax=ax)
        ax.set(title="Validacija hiperparametara (" + ("RMSE, manje je bolje" if task == "regression"
                                                      else "AUC, veće je bolje") + ")", ylabel="")
        save(fig, out, f"{task}_validation.png")

    for m in models:
        t = os.path.join(results, f"p3_test_{task}_{m}.csv")
        if os.path.exists(t) and task == "regression":
            d = pd.read_csv(t)
            fig, ax = plt.subplots(figsize=(6, 5))
            sns.histplot(data=d, x="label", y="prediction", bins=40, ax=ax, cmap="viridis")
            ax.set(title=f"Test skup - {m.upper()}", xlabel="stvarno", ylabel="predviđeno")
            save(fig, out, f"{task}_test_density_{m}.png")


def timing_plot(results, out):
    t = os.path.join(results, "p3_timings.csv")
    if not os.path.exists(t):
        return
    d = pd.read_csv(t)
    d["konfiguracija"] = d.executors.astype(str) + " executor(a)"
    g = d.groupby(["phase", "task", "model", "konfiguracija"]).seconds.mean().reset_index()
    g["posao"] = g.phase + " / " + g.task + " / " + g.model
    fig, ax = plt.subplots(figsize=(11, 5))
    sns.barplot(data=g, x="posao", y="seconds", hue="konfiguracija", ax=ax)
    ax.set(title="Vreme izvršavanja po broju executor-a", ylabel="s", xlabel="")
    plt.setp(ax.get_xticklabels(), rotation=20, ha="right")
    save(fig, out, "timings.png")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--pred", help="direktorijum sa rezultatom predict.py (sadrži csv/)")
    p.add_argument("--task", choices=["regression", "classification"], default="regression")
    p.add_argument("--models", default="rf,gbt")
    p.add_argument("--results", default="results")
    p.add_argument("--out", default="results/p3_plots")
    a = p.parse_args()
    os.makedirs(a.out, exist_ok=True)
    models = [m.strip() for m in a.models.split(",")]

    metrics_plots(a.results, a.out, a.task)
    timing_plot(a.results, a.out)
    if a.pred:
        df = read_spark_csv(a.pred)
        prefix = f"{a.task}_{os.path.basename(a.pred.rstrip('/'))}"
        print(f"Učitano {len(df)} predikcija iz {a.pred}")
        print(df.describe().T.round(2).to_string())
        if a.task == "regression":
            regression_plots(df, a.out, models, prefix)
        else:
            classification_plots(df, a.out, models, prefix)
        map_plot(df, a.out, models, a.task, prefix)


if __name__ == "__main__":
    main()
