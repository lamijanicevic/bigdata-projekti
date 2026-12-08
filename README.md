# Sistemi za obradu i analizu velikih podataka

Projekti iz predmeta, školska 2025/26.

- **Projekat 1** – batch analiza OpenStreetMap podataka za Srbiju (HDFS, Spark)
- **Projekat 2** – analiza tokova podataka o kretanju vozila u Novom Pazaru (SUMO, Kafka, Spark Structured Streaming, Flink)
- **Projekat 3** – Random Forest i GBT modeli nad podacima iz prvog projekta (Spark MLlib)

## Klaster

Sve se pokreće preko `docker-compose.yml`: HDFS (namenode + datanode), Spark master i workeri, Kafka (KRaft) i Flink (jobmanager + taskmanageri). Aplikacije se pokreću iz posebnih kontejnera `submit` (Spark) i `flink-client` (Flink, producer, consumer) koji su u istoj mreži `bigdata`.

```bash
docker compose build
docker compose up -d namenode datanode spark-master kafka flink-jobmanager
docker compose up -d --scale spark-worker=2 spark-worker
docker compose up -d --scale flink-taskmanager=2 flink-taskmanager
```

- HDFS: http://localhost:9870
- Spark: http://localhost:8080
- Flink: http://localhost:8081

Mašina na kojoj je testirano ima 8 GB RAM-a i 4 jezgra, pa je memorija podešena skromno (Spark worker 1g, executor 768m, Flink taskmanager 1280m, Kafka 512m). Docker Desktop-u treba dati oko 6 GB. Spark i Flink se ne drže upaljeni istovremeno, benchmark skripte same gase ono što im ne treba. Sa 3 workera se traži 6 jezgara, a ima ih 4, pa treći worker ne donosi mnogo ubrzanja.

## Projekat 1

Dataset: Srbija iz Geofabrik ekstrakata `europe/serbia` i `europe/kosovo` (Geofabrik Kosovo i Metohiju daje kao poseban fajl, pa `preprocess_osm.py` čita oba u iste tabele i svaki element na granici upisuje jednom). `preprocess_osm.py` ga prebacuje u tri CSV fajla: `pois.csv`, `roads.csv` i `buildings.csv`. Ako je ukupno manje od ~1GB, `augment.py` dodaje sintetičke redove (imaju negativan id).

```bash
bash project1/prepare_data.sh
```

Aplikacija ima dve komande:

- `filter` – filtriranje (`--where`, `--bbox`, `--from`, `--to`), sortiranje i prebrojavanje (`--count-by`)
- `stats` – min, max, srednja vrednost, std, medijana i suma za `--attrs`, grupisano po `--group-by` (kolona, `grid` ili `decade`)

```bash
docker compose run --rm submit "spark-submit --master spark://spark-master:7077 project1/spark_app.py \
  --dataset pois --bbox 20.38,44.77,20.53,44.85 --where 'type=restaurant|cafe' filter --count-by type"

docker compose run --rm submit "spark-submit --master spark://spark-master:7077 project1/spark_app.py \
  --dataset roads --where 'highway=motorway|trunk|primary|secondary' stats --attrs maxspeed,lanes,length_m --group-by highway"

docker compose run --rm submit "spark-submit --master spark://spark-master:7077 project1/spark_app.py \
  --dataset buildings stats --attrs levels,area_m2 --group-by grid --grid 0.05 --min-count 100"
```

`standalone_app.py` radi isto u pandas-u (čita fajl u delovima od 500 000 redova, pa spaja parcijalne rezultate). Poređenje performansi (Python vs Spark sa 1, 2 i 3 workera):

```bash
bash project1/benchmark.sh "1 2 3"
```

## Projekat 2

Grad: Novi Pazar.

```bash
pip install eclipse-sumo
bash project2/sumo/generate.sh          # mreža, rute, simulacija, CSV (~1GB)
python3 project2/extract_pois.py        # bolnice, škole, parkovi... -> data/sumo/pois.csv
```

Spark i Flink aplikacija rade istu analizu u tumbling ili sliding prozorima:

- zagađenje (CO2, CO, HC, NOx, PMx, buka) u okolini izabranih objekata
- broj vozila po ulicama i u blizini objekata

Rezultati idu na topic `analytics-spark`, odnosno `analytics-flink`, a `consumer_map.py` ih čita i crta mapu `results/p2_map.html`.

Mapa se otvara dvoklikom na `results/p2_map.html`. Ulice su ucrtane u samu mapu iz OSM isečka grada (`project2/extract_streets.py` → `data/sumo/streets.geojson`), pa podloga radi i bez web servera. OpenStreetMap pločice postoje kao dodatni sloj „OSM karta“, ali one rade samo kad se mapa otvori preko servera (`python3 -m http.server 8765 -d results`, pa `http://127.0.0.1:8765/p2_map.html`), jer OSM ne služi stranice otvorene sa diska (`file://`).

```bash
docker compose run --rm submit "spark-submit --master spark://spark-master:7077 project2/spark_streaming.py \
  --window 60 --window-type sliding --slide 20 --attrs CO2,NOx,PMx,noise --radius 300"

docker compose run --rm flink-client "flink run -d -m flink-jobmanager:8081 -py project2/flink_job.py -- \
  --window 60 --window-type tumbling --attrs CO2,NOx,PMx,noise --radius 300"

docker compose run --rm flink-client "python3 project2/consumer_map.py --metric avg_NOx"

# oba producer-a pokrenuti istovremeno, da vremena u oba toka krenu od istog trenutka
docker compose run --rm flink-client "python3 project2/producer.py --file /data/sumo/fcd.csv --topic sumo-fcd --speedup 60 --rebase" &
docker compose run --rm flink-client "python3 project2/producer.py --file /data/sumo/emission.csv --topic sumo-emission --speedup 60 --rebase"
```

Napomena: Spark broji različita vozila približno (`approx_count_distinct`, jer tačan `COUNT DISTINCT` nije podržan u streaming agregaciji), a Flink tačno, pa se broj vozila može razlikovati za par procenata.

Performanse: `bash project2/benchmark/benchmark.sh` (Spark sa 1/2/3 workera, Flink sa paralelizmom 1/2/4).

## Projekat 3

Podaci: putevi iz prvog projekta, samo pravi OSM putevi (sintetički redovi sa negativnim id-em se izbacuju, jer su kopije pravih puteva i završili bi i u treningu i u testu). Za trening se koristi 60% skupa (po hešu id-a), ostatak je za predikciju. Oznake tipa `RS:urban` / `RS:rural` se pri preprocesiranju prevode u 50 / 80 km/h.

- regresija: ograničenje brzine (`maxspeed`)
- klasifikacija: da li je put glavni (motorway, trunk, primary, secondary)

Hiperparametri se biraju preko `TrainValidationSplit`, a najbolji modeli se čuvaju na HDFS-u (`/models/<task>/<rf|gbt>`). `predict.py` učitava modele i radi nad ostatkom podataka i nad putevima bez upisanog ograničenja, uz parametre `--bbox`, `--from`, `--to`, `--highway`. Rezultati se čuvaju kao CSV i JSON, a `visualize.py` od njih pravi grafike.

```bash
QUICK=1 WORKERS="2" bash project3/run.sh
bash project3/run.sh
```
