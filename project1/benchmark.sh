#!/usr/bin/env bash
set -uo pipefail
WORKERS="${1:-1 2 3}"
REPEAT="${REPEAT:-3}"
mkdir -p results
# na 8 GB RAM-a ne mogu istovremeno Spark i Flink
docker compose stop flink-taskmanager flink-jobmanager kafka >/dev/null 2>&1 || true

QUERIES=(
  "--dataset roads --where 'highway=motorway|trunk|primary|secondary' stats --attrs maxspeed,lanes,length_m --group-by highway"
  "--dataset buildings stats --attrs levels,area_m2,height --group-by grid --grid 0.05 --min-count 50"
  "--dataset pois --where category=amenity filter --count-by type"
  "--dataset roads --bbox 20.35,44.75,20.55,44.87 filter --sort-by length_m --desc --columns id,highway,name,length_m"
)

run_submit() { docker compose run --rm -T submit "$1"; }

echo "===== Samostalna Python aplikacija ====="
for q in "${QUERIES[@]}"; do
  for r in $(seq "$REPEAT"); do
    run_submit "python3 project1/standalone_app.py --input /data/osm --timings /opt/results/p1_timings.csv --tag standalone $q" \
      | grep -E "vreme" || true
  done
done

for n in $WORKERS; do
  echo "===== Spark: $n worker(a) ====="
  docker compose up -d --scale spark-worker="$n" spark-master spark-worker
  sleep 15
  for q in "${QUERIES[@]}"; do
    for r in $(seq "$REPEAT"); do
      run_submit "spark-submit --master spark://spark-master:7077 --executor-memory 768m \
        project1/spark_app.py --input hdfs://namenode:9000/osm --tag '${n} worker' \
        --timings /opt/results/p1_timings.csv $q" | grep -E "vreme" || true
    done
  done
done

docker compose run --rm -T submit "python3 project1/plot_benchmark.py results/p1_timings.csv results/p1_benchmark.png"
echo "Grafikon: results/p1_benchmark.png"
