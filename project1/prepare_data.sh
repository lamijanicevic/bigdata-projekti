#!/usr/bin/env bash
set -euo pipefail
REGION="${1:-europe/serbia}"
NAME="$(basename "$REGION")"
TARGET_MB="${TARGET_MB:-1000}"

mkdir -p data/osm
# Srbija = Geofabrik europe/serbia + europe/kosovo (Kosovo i Metohija su tamo poseban fajl)
PBFS=()
for R in "$REGION" europe/kosovo; do
  N="$(basename "$R")"
  if [ ! -f "data/${N}-latest.osm.pbf" ]; then
    echo ">> Preuzimam https://download.geofabrik.de/${R}-latest.osm.pbf"
    curl -L -o "data/${N}-latest.osm.pbf" "https://download.geofabrik.de/${R}-latest.osm.pbf"
  fi
  PBFS+=("data/${N}-latest.osm.pbf")
done

echo ">> Preprocesiranje (pyosmium) -> data/osm/*.csv"
pip install -q osmium pandas numpy 2>/dev/null || true
python3 project1/preprocess_osm.py "${PBFS[@]}" --out data/osm

TOTAL=$(du -cm data/osm/*.csv | tail -1 | cut -f1)
echo ">> Ukupno: ${TOTAL} MB"
if [ "$TOTAL" -lt "$TARGET_MB" ]; then
  MISSING=$((TARGET_MB - TOTAL))
  ROADS=$(du -m data/osm/roads.csv | cut -f1)
  echo ">> Dopuna: generišem još ~${MISSING} MB sintetičkih puteva (negativan id)"
  python3 project1/augment.py data/osm/roads.csv --target-mb $((ROADS + MISSING))
fi
du -sh data/osm/*.csv

echo ">> Postavljam na HDFS (/osm)"
docker exec namenode hdfs dfs -mkdir -p /osm
docker exec namenode hdfs dfs -put -f /data/osm/pois.csv /data/osm/roads.csv /data/osm/buildings.csv /osm/
docker exec namenode hdfs dfs -ls -h /osm
