#!/usr/bin/env python3
"""Čita CSV slog po slog i šalje poruke na Kafka topic."""

import argparse
import csv
import json
import time
from datetime import datetime, timedelta

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

NUMERIC = {"sim_time", "lon", "lat", "speed", "angle", "pos", "CO2", "CO", "HC", "NOx", "PMx",
           "fuel", "noise", "waiting"}
FMT = "%Y-%m-%d %H:%M:%S.%f"


def ensure_topic(bootstrap, topic, partitions):
    try:
        adm = KafkaAdminClient(bootstrap_servers=bootstrap)
        adm.create_topics([NewTopic(topic, num_partitions=partitions, replication_factor=1)])
        print(f"Kreiran topic {topic} ({partitions} particija)")
    except TopicAlreadyExistsError:
        pass
    except Exception as e:
        print("Napomena (topic):", e)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--file", required=True)
    p.add_argument("--topic", required=True)
    p.add_argument("--bootstrap", default="kafka:9092", help="sa hosta: localhost:9094")
    p.add_argument("--partitions", type=int, default=4)
    p.add_argument("--speedup", type=float, default=0, help="0 = bez čekanja")
    p.add_argument("--rate", type=float, default=0, help="max poruka/s (0 = neograničeno)")
    p.add_argument("--limit", type=int, default=0, help="pošalji najviše N slogova")
    p.add_argument("--rebase", action="store_true", help="pomeri vremena tako da počinju od sada")
    p.add_argument("--loop", action="store_true", help="kad stigne do kraja fajla, kreni ispočetka")
    a = p.parse_args()

    ensure_topic(a.bootstrap, a.topic, a.partitions)
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, linger_ms=20, batch_size=64 * 1024,
                         acks=1, compression_type="gzip",
                         key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v, separators=(",", ":")).encode())
    sent, t_start = 0, time.time()
    shift = timedelta(0)
    first_sim, first_wall = None, None
    last_report = time.time()
    try:
        while True:
            with open(a.file, newline="") as fh:
                for row in csv.DictReader(fh):
                    rec = {k: (float(v) if k in NUMERIC and v not in ("", None) else (v or None))
                           for k, v in row.items()}
                    if a.rebase:
                        ts = datetime.strptime(row["ts"], FMT)
                        if sent == 0:
                            shift = datetime.now() - ts
                        rec["ts"] = (ts + shift).strftime(FMT)[:-3]
                    if a.speedup:
                        if first_sim is None:
                            first_sim, first_wall = rec["sim_time"], time.time()
                        wait = (rec["sim_time"] - first_sim) / a.speedup - (time.time() - first_wall)
                        if wait > 0:
                            time.sleep(wait)
                    elif a.rate:
                        wait = sent / a.rate - (time.time() - t_start)
                        if wait > 0:
                            time.sleep(wait)
                    prod.send(a.topic, key=rec["vehicle_id"] or "x", value=rec)
                    sent += 1
                    if time.time() - last_report >= 5:
                        el = time.time() - t_start
                        print(f"[{a.topic}] poslato {sent:,} slogova | {sent / el:,.0f} msg/s | ts={rec['ts']}")
                        last_report = time.time()
                    if a.limit and sent >= a.limit:
                        raise StopIteration
            if not a.loop:
                break
            first_sim = None
            if a.rebase:
                shift += timedelta(seconds=rec["sim_time"] + 1)
    except (StopIteration, KeyboardInterrupt):
        pass
    finally:
        prod.flush()
        el = time.time() - t_start
        print(f"Gotovo: {sent:,} slogova za {el:.1f}s ({sent / max(el, 1e-9):,.0f} msg/s)")


if __name__ == "__main__":
    main()
