#!/usr/bin/env python3
"""Metrike Flink posla preko REST API-ja."""

import argparse
import csv
import os
import time
from datetime import datetime

import requests


def get(base, path):
    r = requests.get(base + path, timeout=10)
    r.raise_for_status()
    return r.json()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--rest", default="http://flink-jobmanager:8081")
    p.add_argument("--job", help="job id (podrazumevano: prvi RUNNING)")
    p.add_argument("--duration", type=int, default=180)
    p.add_argument("--interval", type=int, default=5)
    p.add_argument("--tag", default="")
    p.add_argument("--out", default="/opt/results/p2_flink_metrics.csv")
    a = p.parse_args()

    jid = a.job
    for _ in range(30):
        if jid:
            break
        running = [j["id"] for j in get(a.rest, "/jobs")["jobs"] if j["status"] == "RUNNING"]
        jid = running[0] if running else None
        if not jid:
            time.sleep(2)
    if not jid:
        raise SystemExit("Nema pokrenutog Flink posla.")
    job = get(a.rest, f"/jobs/{jid}")
    print(f"Pratim posao {job['name']} ({jid})")

    os.makedirs(os.path.dirname(a.out), exist_ok=True)
    new = not os.path.exists(a.out)
    end = time.time() + a.duration
    with open(a.out, "a", newline="") as fh:
        w = csv.writer(fh)
        if new:
            w.writerow(["wall_time", "job", "tag", "vertex", "parallelism", "records_in_per_s",
                        "records_out_per_s", "busy_ms_per_s", "backpressured_ms_per_s"])
        while time.time() < end:
            for v in get(a.rest, f"/jobs/{jid}")["vertices"]:
                ms = get(a.rest, f"/jobs/{jid}/vertices/{v['id']}/subtasks/metrics"
                                 "?get=numRecordsInPerSecond,numRecordsOutPerSecond,busyTimeMsPerSecond,"
                                 "backPressuredTimeMsPerSecond&agg=sum,avg")
                m = {x["id"]: x for x in ms}
                row = [datetime.now().isoformat(timespec="seconds"), jid, a.tag, v["name"][:80], v["parallelism"],
                       round(m.get("numRecordsInPerSecond", {}).get("sum", 0), 1),
                       round(m.get("numRecordsOutPerSecond", {}).get("sum", 0), 1),
                       round(m.get("busyTimeMsPerSecond", {}).get("avg", 0), 1),
                       round(m.get("backPressuredTimeMsPerSecond", {}).get("avg", 0), 1)]
                w.writerow(row)
                if "Source" in v["name"]:
                    print(f"{row[0]}  {v['name'][:50]:<50} out={row[6]:>10,.0f} rec/s  busy={row[7]} ms/s")
            fh.flush()
            time.sleep(a.interval)


if __name__ == "__main__":
    main()
