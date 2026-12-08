#!/usr/bin/env bash
set -euo pipefail
WORKERS="${WORKERS:-1 2 3}"
QUICK_FLAG=""; [ "${QUICK:-0}" = "1" ] && QUICK_FLAG="--quick"
SAMPLE="${SAMPLE:-1.0}"
BBOX_BG="20.35,44.75,20.55,44.87"
BBOX_NS="19.78,45.22,19.90,45.29"
mkdir -p results
# na 8 GB RAM-a ne mogu istovremeno Spark i Flink
docker compose stop flink-taskmanager flink-jobmanager kafka >/dev/null 2>&1 || true

SUBMIT="spark-submit --master spark://spark-master:7077 --executor-memory 768m --driver-memory 1g \
  --py-files project3/features.py"
run() { docker compose run --rm -T submit "$1"; }

for n in $WORKERS; do
  echo "################ $n worker(a) ################"
  docker compose up -d --scale spark-worker="$n" spark-master spark-worker
  sleep 15
  for task in regression classification; do
    run "$SUBMIT project3/train_models.py --task $task --sample $SAMPLE $QUICK_FLAG --tag '${n} worker'"
  done
  run "$SUBMIT project3/predict.py --task regression --target holdout --tag '${n} worker' --out /opt/results/p3_pred_reg_holdout"
  run "$SUBMIT project3/predict.py --task regression --target unlabeled --bbox $BBOX_BG --tag '${n} worker' --out /opt/results/p3_pred_reg_bg_unlabeled"
  run "$SUBMIT project3/predict.py --task regression --target holdout --bbox $BBOX_NS --from 2022-01-01 --tag '${n} worker' --out /opt/results/p3_pred_reg_ns_2022"
  run "$SUBMIT project3/predict.py --task regression --target holdout --highway 'residential|tertiary' --to 2018-01-01 --tag '${n} worker' --out /opt/results/p3_pred_reg_res_old"
  run "$SUBMIT project3/predict.py --task classification --target holdout --tag '${n} worker' --out /opt/results/p3_pred_cls_holdout"
  run "$SUBMIT project3/predict.py --task classification --target holdout --bbox $BBOX_BG --tag '${n} worker' --out /opt/results/p3_pred_cls_bg"
done

echo "################ Vizuelizacija ################"
for d in p3_pred_reg_holdout p3_pred_reg_bg_unlabeled p3_pred_reg_ns_2022 p3_pred_reg_res_old; do
  run "python3 project3/visualize.py --task regression --pred results/$d --results results --out results/p3_plots"
done
for d in p3_pred_cls_holdout p3_pred_cls_bg; do
  run "python3 project3/visualize.py --task classification --pred results/$d --results results --out results/p3_plots"
done
echo "Grafici: results/p3_plots/"
