#!/usr/bin/env bash
set -uo pipefail
N="${N:-2000000}"
DURATION="${DURATION:-150}"
SPARK_WORKERS="${SPARK_WORKERS:-1 2 3}"
FLINK_PAR="${FLINK_PAR:-1 2 4}"
WIN_ARGS="${WIN_ARGS:---window 60 --window-type sliding --slide 20 --attrs CO2,NOx,PMx,noise --radius 300}"
SUFFIX="$(date +%H%M%S)"
FCD="bench-fcd-$SUFFIX"; EM="bench-emission-$SUFFIX"

docker compose up -d kafka namenode datanode spark-master flink-jobmanager
docker compose up -d --scale flink-taskmanager=0 flink-taskmanager  # Flink ne radi dok se meri Spark
sleep 10

echo ">> Punim Kafka topic-e ($N slogova)"
docker compose run --rm -T flink-client "python3 project2/producer.py --file /data/sumo/fcd.csv --topic $FCD --limit $N" &
docker compose run --rm -T flink-client "python3 project2/producer.py --file /data/sumo/emission.csv --topic $EM --limit $N"
wait

for n in $SPARK_WORKERS; do
  echo ">> Spark sa $n worker-a"
  docker compose up -d --scale spark-worker="$n" spark-worker
  sleep 15
  docker compose run --rm -T submit "spark-submit --master spark://spark-master:7077 --executor-memory 768m \
    project2/spark_streaming.py --fcd-topic $FCD --emission-topic $EM --output-topic bench-out-spark \
    --starting-offsets earliest --max-offsets 300000 --trigger 5 $WIN_ARGS \
    --duration $DURATION --tag 'Spark ${n} worker'"
done
docker compose up -d --scale spark-worker=0 spark-worker

for par in $FLINK_PAR; do
  TMS=$(( (par + 1) / 2 )); [ "$TMS" -lt 1 ] && TMS=1
  echo ">> Flink paralelizam $par ($TMS taskmanager-a)"
  docker compose up -d --scale flink-taskmanager="$TMS" flink-taskmanager
  sleep 15
  docker compose run --rm -T flink-client "flink run -d -m flink-jobmanager:8081 -py project2/flink_job.py -- \
    --fcd-topic $FCD --emission-topic $EM --output-topic bench-out-flink --starting-offsets earliest \
    --parallelism $par $WIN_ARGS"
  docker compose run --rm -T flink-client "python3 project2/benchmark/flink_metrics.py --duration $DURATION \
    --tag 'Flink p=${par}'"
  docker compose run --rm -T flink-client "python3 -c \"
import requests
b='http://flink-jobmanager:8081'
for j in requests.get(b+'/jobs').json()['jobs']:
    if j['status']=='RUNNING': requests.patch(b+'/jobs/'+j['id']+'?mode=cancel'); print('otkazan', j['id'])\""
done

docker compose run --rm -T submit "python3 project2/benchmark/compare.py results/p2_spark_metrics.csv results/p2_flink_metrics.csv results/p2_benchmark.png"
echo "Grafikon: results/p2_benchmark.png"
