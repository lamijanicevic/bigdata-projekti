#!/usr/bin/env bash
set -euo pipefail

CITY="${CITY:-novipazar}"
BBOX="${BBOX:-20.4700,43.1150,20.5600,43.1650}"
END="${END:-5400}"
PERIOD="${PERIOD:-0.25}"
START_TIME="${START_TIME:-2026-12-08 07:00:00}"
SEED="${SEED:-42}"

if [ -z "${SUMO_HOME:-}" ]; then
  SUMO_HOME="$(python3 -c 'import sumo; print(sumo.SUMO_HOME)' 2>/dev/null || true)"
fi
[ -z "$SUMO_HOME" ] && { echo "Postavi SUMO_HOME ili: pip install eclipse-sumo"; exit 1; }
export SUMO_HOME
TOOLS="$SUMO_HOME/tools"
OUT="data/sumo"; WORK="$OUT/work"
mkdir -p "$WORK"
cd "$WORK"

if [ ! -f "${CITY}_bbox.osm.xml" ]; then
  echo ">> 1) OSM mapa za bbox $BBOX"
  python3 "$TOOLS/osmGet.py" --bbox "$BBOX" --prefix "$CITY" || true
  if [ ! -s "${CITY}_bbox.osm.xml" ]; then
    # OSM API ponekad odbija veće bbox-ove; Overpass vraća isti XML (putevi + njihovi čvorovi)
    echo ">> osmGet nije uspeo, preuzimam preko Overpass API-ja"
    IFS=, read -r W S E N <<< "$BBOX"
    curl -sS --fail -A "bigdata-student-project" -o "${CITY}_bbox.osm.xml" \
      --data-urlencode "data=[out:xml][timeout:180];(way[\"highway\"]($S,$W,$N,$E);way[\"railway\"]($S,$W,$N,$E););(._;>;);out meta;" \
      https://overpass-api.de/api/interpreter
  fi
fi

echo ">> 2) netconvert"
netconvert --osm-files "${CITY}_bbox.osm.xml" -o "${CITY}.net.xml" \
  --geometry.remove --ramps.guess --junctions.join --tls.guess-signals --tls.discard-simple \
  --tls.join --tls.default-type actuated --remove-edges.isolated --keep-edges.by-vclass passenger \
  --output.street-names --output.original-names --no-warnings

echo ">> 3) randomTrips (end=$END, period=$PERIOD)"
python3 "$TOOLS/randomTrips.py" -n "${CITY}.net.xml" -o "${CITY}.trips.xml" -r "${CITY}.rou.xml" \
  -b 0 -e "$END" -p "$PERIOD" --fringe-factor 5 --min-distance 300 --seed "$SEED" \
  --validate --trip-attributes 'departLane="best" departSpeed="max"' \
  --vehicle-class passenger

echo ">> 4) SUMO simulacija"
sumo -n "${CITY}.net.xml" -r "${CITY}.rou.xml" -b 0 -e "$END" --seed "$SEED" \
  --fcd-output fcd.xml --fcd-output.geo \
  --emission-output emission.xml --emission-output.geo --device.emissions.probability 1 \
  --time-to-teleport 120 --ignore-route-errors --no-step-log --no-warnings \
  --duration-log.statistics

echo ">> 5) Konverzija u CSV"
cd - >/dev/null
python3 project2/sumo/sumo_to_csv.py --net "$WORK/${CITY}.net.xml" --fcd "$WORK/fcd.xml" \
  --emission "$WORK/emission.xml" --start "$START_TIME" --out "$OUT"
du -sh "$OUT"/*.csv

echo ">> 6) Ulice za podlogu mape"
python3 project2/extract_streets.py "$WORK/${CITY}_bbox.osm.xml" "$OUT/streets.geojson"
