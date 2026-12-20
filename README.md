# Vietnamese Air Quality Big Data

## Defense demo on the prepared WSL host

Use one mode at a time. The release contains source code and test evidence. It depends on the team's local data, runtime, images and persistent volumes. After extraction, run commands from the directory containing this README. On Windows, extract inside WSL with `unzip` to preserve executable permissions.

- **Streaming** · Follow the [three-node guide](k8s/trio/README.md). The form on loopback port 18502 sends synthetic Hanoi measurements through Kafka, a validator, Spark and MongoDB. Use **Auto stream** for six readings or **Replay** for consumer recovery. Stop the form and the cluster before opening History.
- **History and forecasts** · Set `AIR_QUALITY_WORKSPACE` to the parent directory of `big-data-project`, `openaq_lake` and `kaggle-aqi`. Run `bash scripts/history/check.sh serve` and open http://127.0.0.1:18934. The eight English pages use existing Gold, a saved latest-readings snapshot and historical forecasts for 42 stations. Press Ctrl+C to close. Run `bash scripts/history/check.sh test` for the interaction checks and both AQI standards. Optional browser checks require the prepared Chromium installation and `HISTORY_BROWSER=1`.
- **Prerequisites** · Docker, the local stopped Mongo container named `mongo`, mongo:8.0.4, the local project environment file, the extracted ml_kaggle_2y_v1 results and at least 4,300,000 KiB available in WSL. The launcher briefly starts the source for reads, copies selected data into a temporary isolated container and stops the source. Keep credentials outside the release.
- **Data scope** · The 183-month Silver v1.3 reconciliation used a separate lake. Gold and the forecast models retain their earlier inputs. The three logical nodes share one host.

## Project overview

A big-data pipeline for air quality in Vietnam. It combines two kinds of data:

- **History:** the full OpenAQ historical archive on AWS S3, tens of millions of small compressed CSV files, downloaded once and processed in batch.
- **Live:** current readings from three APIs (OpenAQ, WAQI and OpenWeather), streamed through Kafka every 10–60 minutes.

## Deployment and data flow

The project uses Lambda architecture. The batch path builds historical station and AQI tables.
The streaming path supplies the latest observations to the Live map. The dashboard reads recent
data from MongoDB and older periods from Gold Parquet.

```text
Batch      OpenAQ archive -> validation -> Near-Silver -> Silver -> Gold -> MongoDB summaries
Streaming  API producers -> Kafka -> Spark -> HDFS archive, dead letters and stream Silver
                                           -> MongoDB latest_readings
Serving    MongoDB and older Gold periods -> Streamlit
```

The [three-node demonstration](k8s/trio/README.md) runs three KRaft brokers and separates the Live and Locust topics on one host. See [recorded results](k8s/trio/evidence/).

Kafka, Spark Structured Streaming and MongoDB run as Kubernetes workloads on K3s via k3d.
A Streamlit form in WSL sends synthetic readings and shows them once MongoDB has them.
Earlier [single-node results](docs/evidence/kubernetes-single-node/README.md) cover
latency, consumer recovery, access tests and validator scaling. All nodes share one
physical host.

The historical batch runs on local storage. HDFS and the three-broker Kafka experiment use
Docker Compose separately. Streaming Silver can be copied into the batch input when enabled.
The k3d cluster does not establish multi-host availability or cloud performance.

## Current progress

| Part | Status |
|---|---|
| [Kubernetes Live deployment](k8s/trio/README.md) | Verified on three k3d nodes (1 server + 2 agents): Strimzi Kafka with 3 brokers, Spark, MongoDB and KEDA-scaled validators. |
| Historical ingestion: S3 manifest, download (with parallel Kaggle sessions), validation, schema inspection | Done |
| Historical preprocessing: compaction, Near-Silver Parquet | Done |
| Uploading raw files to HDFS (`stage_to_hdfs.py`) | Done |
| Station catalogs and producers for OpenAQ, WAQI and OpenWeather | Done |
| Producers count a reading as sent only after Kafka confirms it | Written; logic tested locally |
| Producers in containers, restarted after a crash or a Docker restart | Written; not yet run in Docker |
| Simulated HDFS cluster in Docker: 1 NameNode and 4 DataNodes, 3 copies of every block | Tested separately in the [fault tolerance experiments](docs/fault-tolerance-report.md) |
| Kafka cluster in Docker: 3 brokers, 3 copies of every message | Tested in the local OpenAQ pilot |
| Spark streaming consumer: stream archive in HDFS and `latest_readings` in MongoDB | Local OpenAQ API → Kafka → Spark → HDFS/MongoDB verified |
| Consumer queries restart independently; Kafka start offsets configurable | Written; tested with simulated queries |
| OpenAQ Silver streaming with historical rules | v1.3 tested with local Spark commits. Existing deployments remain unchanged. |
| [R13/R15 and validation](docs/transformation-audit.md) | Silver v1.3 reconciled on all 183 months on a separate lake; switching the main lake is pending |
| Historical Silver v1.2 (rules R01–R14, `src/silver/`) | Done; 3.1 billion rows, reconciliation exact |
| Gold v1: station × hour, US EPA and Vietnam AQI, daily tables (`src/gold/`) | Done; validated on all 181 months |
| MongoDB serving database (replaces PostgreSQL) | Done; global hourly keeps the last 12 Gold months, older ones are read from Gold |
| Streamlit dashboard (`src/dashboard/`) | Running locally |
| Lite Docker stack (`scripts/stack.sh`) | Written; not yet measured |
| WAQI and OpenWeather in Gold | [Station matching and fallback](src/gold/build_gold.py) validated on all 73 Vietnam months (2020-11 to 2026-11) on Silver v1.2; rerun on v1.3 pending |

"Tested locally" refers to PySpark 3.5.9 and MongoDB 8.0.4. The OpenAQ Docker
pipeline has run end to end. The team's physical HDFS cluster still requires
end-to-end validation.

## Repository layout

```
k8s/                         Kafka, validator and Locust manifests shared by the cluster
k8s/trio/                    three-node k3d scripts, Live demo and recorded results
docker-compose.yml           Kafka: 3 brokers, topic creation, Kafka UI
docker-compose.hdfs.yml      HDFS: NameNode, 4 DataNodes and an hdfs-client container
docker-compose.serving.yml   MongoDB for the dashboard
docker-compose.spark.yml     Spark: the streaming consumer and one-off batch jobs
docker-compose.producers.yml the 3 producers, restarted automatically
docker/spark/Dockerfile      Spark image with python-dotenv and pymongo
docker/producer/Dockerfile   Python image for the producers
src/common/                  settings (config.py) and the shared message format (schema.py)
src/ingestion/<source>/      fetch_dimensions.py (station catalog) and producer.py (API to Kafka)
src/streaming/               Kafka to the HDFS stream archive, MongoDB latest_readings and streaming Silver
src/batch/                   historical archive pipeline and HDFS staging
src/block_recovery/          Near-Silver recovered from HDFS DataNode blocks
src/eda/                     data-quality checks behind the cleaning rules
src/silver/                  historical Silver job and its rules
src/gold/                    Gold job: station x hour, AQI and daily tables
src/ml/                      AQI forecast and early warning: Spark MLlib, plus XGBoost and LSTM to compare (docs/forecasting.md)
src/serving/                 Gold Parquet to the MongoDB serving collections
src/dashboard/               Streamlit dashboard
src/dashboard/robustness.py  robustness lab UI: simulated problems, defences, results (port 8502, no MongoDB)
src/chaos/                   fault injection on Near-Silver and its evaluation (docs/fault-injection.md)
config/                      Silver and Gold rule parameters
tests/                       pytest suite for the Gold, AQI and fault-injection logic
scripts/stack.sh             starts and stops the Docker stacks in order
scripts/chaos_batch.sh       one chaos run: inject, Silver, R14, evaluate (in the Spark container)
scripts/experiments/          big-data experiments: velocity, exactly-once, memory, reprocessing, schema
scripts/history_pipeline.sh  2024-2025 lake from the Hugging Face Near-Silver (VN + 5% of the world) and the models
docs/                        topic docs, indexed in docs/README.md
loadtest/locustfile.py       Locust load for the live fault-tolerance demo (docker-compose.loadtest.yml)
docker-compose.autoscale.yml stream validator replicas, scaled by Kafka lag (src/streaming/autoscaler.py)
openaq_lake/                 local data lake: Near-Silver, Silver, Gold, reports, chaos runs (git-ignored)
openaq_lake_hist/            the 2024-2025 history lake for the forecast models (git-ignored)
prepare_shard.ipynb          splits the archive manifest into 30 shards for Kaggle
kaggle_crawl.ipynb           downloads one shard in a Kaggle session
```

## Setup

- Docker Desktop, with at least 8 GB of memory under Settings → Resources (all containers together use about 6 GB).
- Python packages: `pip install -r requirements.txt`.
- For the historical preprocessing: WSL2 (Ubuntu) with Spark, to run `spark-submit`.
- A `.env` file in the project root:

| Variable | Used by |
|---|---|
| `OPENAQ_API_KEY`, `WAQI_TOKEN`, `OPENWEATHER_API_KEY` | station catalogs and producers |
| `MONGO_PASSWORD` | the MongoDB container, the streaming consumer and `load_mongo.py` |
| `KAFKA_BOOTSTRAP_SERVERS` (optional) | defaults to all 3 brokers, `localhost:9092,localhost:9094,localhost:9096`; leave it unset unless that changes |
| `MONGO_HOST` (optional) | defaults to `localhost` |
| `MONGODB_URI` (optional) | full connection string, for example MongoDB Atlas (`mongodb+srv://...`); when set, the consumer, loaders and dashboard use it instead of the local container |
| `LAKE_DIR` (optional) | the local data lake used by the Silver, Gold, serving and chaos jobs; defaults to `openaq_lake/` in this folder |

All commands below run from the project root.

## Running

### 1. Historical load (once)

1. `python -m src.batch.build_manifest`: writes `data/metadata/archive_manifest.csv`.
2. `python -m src.batch.download_data`: downloads every entry to `data/raw/locationid=.../year=.../month=.../`. Failures go to `data/reports/download_failed.txt`.
   - To download faster, the crawl can run in parallel Kaggle sessions. Upload the Python files as a Kaggle dataset and add it as input to both notebooks. `prepare_shard.ipynb` splits `archive_manifest.csv` into 30 shards. `kaggle_crawl.ipynb` downloads one shard per session; set `shard_id` to a value from 1 to 30 in each session.
3. `python -m src.batch.validate_raw`: writes `data/reports/raw_validation.csv`.
4. `python -m src.batch.inspect_schema`: writes `data/reports/schema_report.csv` and `schema_errors.csv`.
5. `python src/batch/compact_validated_raw.py`: combines the small files into larger gzip chunks under `~/openaq_near_silver_staging/`.
6. Build Near-Silver with Spark in WSL:
   ```
   mkdir -p ~/spark_tmp
   spark-submit --master local[4] --driver-memory 5g --conf "spark.local.dir=$HOME/spark_tmp" src/batch/build_near_silver.py
   ```
   The output is `data/near_silver/`, Snappy Parquet partitioned by `year/month`.

### 2. Infrastructure (Docker), in this order

`scripts/stack.sh full` runs the steps below in order, and `scripts/stack.sh lite` starts a smaller set (2 Kafka brokers, NameNode and 2 DataNodes, smaller heaps, no Kafka UI) that fits a 7.6 GB machine. By hand:

1. **Kafka:** `docker compose up -d`. The first time after switching from the old single broker, add `--remove-orphans`.
   - Check: `docker logs kafka-init` shows `ReplicationFactor: 3` for each partition of `air-quality`. Topics can be browsed at http://localhost:8080.
2. **HDFS:** `docker compose -f docker-compose.hdfs.yml up -d`.
   - Check: `docker compose -f docker-compose.hdfs.yml run --rm hdfs-client hdfs dfsadmin -report` shows `Live datanodes (4)`. The web UI is at http://localhost:9870.
3. **MongoDB:** `docker compose -f docker-compose.serving.yml up -d`. Dashboard tools on this computer connect to `localhost:27017`, user `airquality` (authSource `admin`), database `airquality`.

### 3. Live pipeline

1. Build the station catalogs, and refresh them daily:
   ```
   python -m src.ingestion.openaq.fetch_dimensions
   python -m src.ingestion.waqi.fetch_dimensions
   python -m src.ingestion.openweather.fetch_dimensions
   ```
   These write `data/dim/*.parquet`, the stations each producer polls. OpenAQ also writes `openaq_locations.parquet`, every fixed Vietnam location including inactive ones, which Silver uses to pick Vietnam out of the global archive.
2. Start the producers in containers (`scripts/stack.sh` does this for every source with a catalog):
   ```
   docker compose -f docker-compose.producers.yml up -d --build
   docker logs -f producer-waqi
   ```
   Docker restarts a producer when it exits, for example when Kafka is not reachable at start, and starts them again with Docker Desktop, until they are stopped with `docker compose -f docker-compose.producers.yml stop`. Each cycle logs `cycle done, sent N new readings`. The containers read the code, `.env` and `data/dim/` from the project folder; after refreshing the catalogs, restart them to load the new stations.

   To try a source by hand, run it on this computer instead, for example `python -m src.ingestion.openaq.producer --dry-run`, which prints one cycle of messages without sending them. Do not run a source by hand while its container runs, or every reading is sent twice.
3. Start the streaming consumer:
   ```
   docker compose -f docker-compose.spark.yml up -d --build
   docker logs -f spark-consumer
   ```
   The Spark UI is at http://localhost:4040. To check the dashboard table:
   ```
   docker exec mongo mongosh -u airquality -p "$MONGO_PASSWORD" --quiet airquality --authenticationDatabase admin \
     --eval 'db.latest_readings.aggregate([{$group: {_id: "$source", n: {$sum: 1}, last: {$max: "$event_time"}}}])'
   ```

### 4. Silver

1. Upload Near-Silver to HDFS once:
   ```
   docker compose -f docker-compose.hdfs.yml run --rm hdfs-client hdfs dfs -put data/near_silver /openaq/near_silver
   ```
   The simulated HDFS keeps 3 copies of every block on the same disk, so a large Near-Silver takes three times its size. In that case skip the upload and add `--near-silver /app/data/near_silver` to the commands below, to read it from the project folder instead.
2. First run, all months:
   ```
   docker compose -f docker-compose.spark.yml run --rm spark-job /opt/spark/bin/spark-submit --driver-memory 4g src/batch/build_silver.py
   ```
   Check the printed report: rows kept and dropped for each reason, and the parameter/unit pairs dropped most often.
3. Daily afterwards: add `--since YYYY-MM` (for example last month) to rebuild only the recent months.

### Stopping

`scripts/stack.sh stop`, or in reverse order:

1. `docker compose -f docker-compose.spark.yml down`
2. `docker compose -f docker-compose.producers.yml down`
3. `docker compose -f docker-compose.serving.yml down`
4. `docker compose -f docker-compose.hdfs.yml down`
5. `docker compose down`

`down` keeps all data in Docker volumes. `down -v` deletes that stack's data permanently.

### Tests

`tests/` checks the Gold logic on small Spark fixtures: US EPA and VN_AQI breakpoints, unit
conversion and truncation, NowCast, the SO2 and VN PM rules, rolling means, local days and the
18-of-24-hours rule. Expected values are worked by hand from the published tables. `test_chaos.py`
checks the fault catalogue and which Silver rules catch which fault. They need Java 8, 11 or 17
(Spark 3.5 does not run on newer Java) and take a few minutes:

```
pip install -r requirements-dev.txt
python -m pytest tests
```

Without Java on the host, run them in the Spark image:

```
docker compose -f docker-compose.spark.yml run --rm spark-lake python3 -m pytest tests
```

## Components

### Data layers

| Layer | Where | What |
|---|---|---|
| Bronze | `data/raw/` (and optionally HDFS `/openaq/bronze/`) | Validated raw archive files, unchanged. Kept locally because uploading tens of millions of tiny files to HDFS is inefficient. |
| Near-Silver | `data/near_silver/`, HDFS `/openaq/near_silver/` | Historical data compacted and technically normalized: schema variants unified, typed numeric and timestamp columns added, Parquet partitioned by `year/month`. No domain cleaning. |
| Stream archive | HDFS `/openaq/stream/readings/date=YYYY-MM-DD/` | Every live reading, duplicates removed. The permanent copy of the stream, since Kafka deletes messages after 7 days. |
| Silver | HDFS `/openaq/silver/readings/year=YYYY/month=M/` | History and stream combined and cleaned, Vietnam only. |
| Gold | `gold/station_hourly`, `station_hourly_aqi`, `station_daily`, `station_daily_aqi` | Hourly and daily averages per station, with US EPA and Vietnam AQI. |
| Serving | MongoDB `latest_readings` + Gold collections | The newest reading per station and parameter, for the live map; Gold time series for the timeline. |

### Historical pipeline scripts (`src/batch/`)

- `build_manifest.py`: scans every page under `records/csv.gz/`, keeps nonempty objects matching the partition structure and writes `data/metadata/archive_manifest.csv`. It accepts month partitions written as `1`–`9` or `01`–`09`, as well as `10`–`12`. It retries the same page up to eight times, keeping its continuation token. Only a complete scan replaces the manifest; `.part` is not a usable manifest. Restarting the process starts a new scan.
- `download_data.py`: streams the manifest without listing S3, using up to 32 threads. Downloads every entry to `data/raw/locationid=.../year=.../month=.../`, keeping the original month spelling. Existing files of the expected size are skipped. Each file gets five attempts; a checked `.part` file replaces an absent or size-mismatched local file. Exhausted failures go to `data/reports/download_failed.txt` and the remaining files continue. Rerun to resume. The failure report describes the latest run.
- `validate_raw.py`: checks every manifest entry, reads the gzip to the end (including CRC and trailer checks), then checks that a UTF-8 CSV header exists with no empty column names. Writes `data/reports/raw_validation.csv` atomically. Blank integrity flags mean not checked. It does not validate data rows or modify raw files.
- `inspect_schema.py`: reads headers only from entries that passed all validation checks. Groups exact column names and order, writing `data/reports/schema_report.csv` and `schema_errors.csv`. Columns are stored as a JSON array. IDs follow first occurrence. Invalid raw files are excluded and counted.
- `utils.py`: shared project paths, unsigned S3 configuration and safe key-to-path checks.
- `stage_to_hdfs.py`: reads `data/reports/raw_validation.csv` and uploads only valid files to HDFS under `/openaq/bronze/`, keeping paths such as `locationid=.../year=.../month=.../` and provider/country partitions. Files already in HDFS with the expected size are skipped, so rerunning resumes safely. Conflicting sizes and failed uploads are written to `data/reports/hdfs_stage_failed.csv`. Supports `--limit N` and `--hdfs-root PATH` for test uploads. When the recorded `local_path` does not exist on the current machine (for example inside the Docker HDFS client), the file is read from this checkout's `data/raw/`. With the Docker HDFS, run it through the client: `docker compose -f docker-compose.hdfs.yml run --rm hdfs-client python src/batch/stage_to_hdfs.py --limit 1000`. Reading millions of small files through the Windows folder mount is slow.
- `compact_validated_raw.py`: selects only fully valid local files from `raw_validation.csv` and compacts millions of tiny gzip CSVs into larger concatenated gzip chunks under `~/openaq_near_silver_staging/`. The common schemas are copied through quickly; the rare duplicated `lat/lat/lon/lon` schema is rewritten to the canonical 9-column schema. Failures are written to `data/reports/near_silver_compact_failed.csv`.
- `build_near_silver.py`: reads the compacted chunks with Spark, filters repeated headers, keeps the original string columns, adds `value_num`, `lat_num`, `lon_num`, `datetime_ts`, `year` and `month`, then writes Snappy Parquet to `data/near_silver/` partitioned by `year/month`. It performs no domain cleaning.
- `build_silver.py`: see [Silver](#silver-srcbatchbuild_silverpy).

Downloads, validation and schema inspection return a nonzero exit code when they detect failures. Fix the reported problems and rerun validation before inspecting schemas. A corrupt file with the correct size is skipped by the download; move it aside manually before downloading again. Validation never deletes it.

Source: [OpenAQ archive documentation](https://docs.openaq.org/aws/about).

### Producers (`src/ingestion/`)

Each source has a `fetch_dimensions.py`, which builds its station catalog in `data/dim/`, and a `producer.py`, which polls the API and sends readings to the Kafka topic `air-quality`.

- OpenAQ polls every 10 minutes, WAQI every 15 and OpenWeather every 60. Stations themselves report about hourly.
- OpenAQ uses `schema.make_openaq_message` (v2): sensor/location IDs and the raw
  parameter, value, unit and timestamp are preserved for Silver cleaning.
  WAQI/OpenWeather continue to use `schema.make_message`. The original common fields are:
  ```
  {"source": "openaq", "station_id": "openaq-4946812", "lat": 21.0, "lon": 105.8,
   "parameter": "pm25", "value": 23.4, "unit": "µg/m³",
   "datetime": "2026-10-04T10:00:00Z", "ingested_at": "2026-10-04T10:05:12Z"}
  ```
  OpenAQ conversion now happens in Silver (canonical gas unit ppm). The older
  helper used by the other producers converts gases to µg/m³. WAQI publishes
  pollutants as US AQI sub-indices rather than concentrations, so they are kept
  as separate parameters (`aqi_pm25`, `aqi_no2`, ...) with unit `us_aqi`.
- Messages are keyed by `station_id`, so each station's readings stay in order within one partition.
- Readings older than 1 day, and readings already sent, are skipped. A reading is only recorded as sent after Kafka confirms the write (`acks="all"`). Failed sends are logged as `N readings failed to send, retrying next cycle` and sent again in the next cycle, so a reading can occasionally arrive twice. Consumers deduplicate.
- The sent readings are remembered in memory only, so after a restart a producer sends the last day's readings again. Consumers deduplicate them too.

### Kafka (`docker-compose.yml`)

- 3 brokers in KRaft mode (`kafka1`, `kafka2`, `kafka3`), reachable from this computer at `localhost:9092`, `localhost:9094` and `localhost:9096`, and from other containers at `kafka1:29092`, `kafka2:29092` and `kafka3:29092`.
- The topic `air-quality` has 3 partitions, each copied to all 3 brokers. A write is confirmed only once at least 2 brokers have it (`min.insync.replicas=2`), so the stream keeps working and loses nothing when one broker is down. With 2 brokers down, writes fail until one returns, and the producers retry them.
- Messages are kept for 7 days (Kafka's default).

### Streaming consumer (`src/streaming/consumer.py`)

A Spark Structured Streaming job in the `spark-consumer` container, which joins the Kafka, HDFS and serving (MongoDB) networks. It writes three outputs:

- **Stream archive:** every 5 minutes, new readings are deduplicated on `(station_id, parameter, event_time)` and appended to `/openaq/stream/readings/` as Parquet. The checkpoint at `/openaq/checkpoints/stream_readings` records how far the archive has read, so a restart continues without gaps or duplicates. Readings more than 25 hours older than the newest one seen, or stamped more than 1 hour in the future, are dropped. If the consumer is stopped for longer than Kafka's 7-day retention, the archive query fails on start instead of silently skipping the lost messages. The archive writes small files (at most one per date every 5 minutes); Silver rewrites them into one file per month.
- **`latest_readings`:** every minute, the newest reading per station and parameter is upserted into MongoDB. A document is only replaced by a reading with a later `event_time`, so replays and late batches never overwrite newer data. Its checkpoint is `/openaq/checkpoints/latest_readings`.
- **OpenAQ Silver:** sensor-level measurements cleaned with v1.3 rules,
  plus raw payloads, quarantine, conflicts, blocked keys and per-batch reports at
  `/openaq/silver/stream/v1_3/batches/`. Independent checkpoint:
  `/openaq/checkpoints/silver_stream_v1_3`.

The three outputs run as separate queries. If one fails, it is restarted after a delay while the others keep running. A query with a new checkpoint starts reading Kafka from `STREAM_STARTING_OFFSETS` (`earliest` by default).

Spark runs with 1 shuffle partition, which suits a few thousand readings an hour. The archive checkpoint fixes this number at the first run; changing it later means deleting `/openaq/checkpoints/stream_readings`.

### Silver (`src/silver/build_silver.py`)

The historical job reads compacted Near-Silver and publishes one row per sensor and UTC timestamp in
`silver/measurements`. The [v1.3 experiment](docs/transformation-audit.md) covers numeric checks,
ranked deduplication, conflict evidence, temporal flags, source fallback and hourly and daily AQI.
Use a separate lake for the pilot. The existing historical snapshot still uses v1.2.

The consumer runs `src/streaming/silver_batch_writer.py` independently of the batch build.
`src/gold/silver_union.py` can read a complete stream copy, including blocked keys, with
historical precedence. The scheduled late-data rebuild uses `--stream none`.

### Legacy batch merger (`src/batch/build_silver.py`)

Combines Near-Silver and the stream archive into one cleaned table at `/openaq/silver/readings/year=YYYY/month=M/`, one Parquet file per month, sorted by station and time.

- Keeps Vietnam only: archive rows from the fixed OpenAQ locations in `data/dim/openaq_locations.parquet`.
- Keeps the parameters in `schema.UNITS`, renames them with `NAME_MAP` and converts ppm/ppb to µg/m³, exactly like the producers.
- Drops rows with a missing value, a unit that cannot be converted, a future timestamp, or a value outside `VALID_RANGE`. These are first-pass physical limits, such as PM2.5 between 0 and 2000 µg/m³, to be tightened after EDA.
- Keeps one row per station, parameter and timestamp. OpenAQ archive readings replace stream readings with the same timestamp, since the archive is OpenAQ's final record. Co-located sensors measuring the same parameter are averaged.
- Prints how many rows were kept and dropped for each reason, and the parameter/unit pairs dropped most often, so a missing unit spelling is easy to spot.
- `--since YYYY-MM` rebuilds only the months from then on; other months are left unchanged.

Columns: `source, station_id, lat, lon, parameter, value, unit, event_time, origin`, plus the `year` and `month` partitions. Times are UTC. `origin` is `archive` or `stream`. OpenAQ `station_id`s are `openaq-<location_id>`, the same in history and stream.

### Serving database (`docker-compose.serving.yml`)

MongoDB 8.0.4, reachable from this computer only, at `localhost:27017` (user `airquality`, authSource `admin`, database `airquality`, password from `.env`). Gold tables are loaded into time series collections by `src/serving/load_mongo.py`.

`latest_readings`: one document per `(station_id, parameter)` (unique index), with `source, lat, lon, value, unit, event_time, ingested_at, updated_at`. Times are UTC.

### Simulated HDFS cluster (`docker-compose.hdfs.yml`)

HDFS runs as several machines on one computer: a NameNode and 4 DataNodes, each in its own container with its own disk (a named volume). Files are written with `dfs.replication=3`, so every block is stored on 3 different DataNodes and survives the loss of a machine. This replaces a single-node HDFS in WSL.

The `hdfs-client` container has the project mounted at `/project`, so it can run `hdfs` commands and the project's scripts inside the cluster network. Programs outside Docker (Windows or WSL) cannot reach the DataNodes, so anything that reads or writes HDFS data must run in a container on the cluster network, as the Spark jobs do.

To simulate more machines, copy a `datanodeN` service and its volume in `docker-compose.hdfs.yml`. Replication cannot exceed the number of live DataNodes.

HDFS paths:

| Path | Written by |
|---|---|
| `/openaq/bronze/` | `stage_to_hdfs.py` |
| `/openaq/near_silver/` | manual upload (see [Silver](#4-silver)) |
| `/openaq/stream/readings/` | streaming consumer |
| `/openaq/silver/readings/` | `build_silver.py` |
| `/openaq/checkpoints/` | streaming consumer |

### Fault-tolerance drills

- **Lose a Kafka broker:** `docker stop kafka2`. Producers keep sending without errors. Bring it back with `docker start kafka2`.
- **Lose an HDFS machine:** `docker stop datanode2`. After about a minute the NameNode marks it dead and copies its blocks to the other DataNodes. Watch with `docker compose -f docker-compose.hdfs.yml run --rm hdfs-client hdfs fsck /openaq -files -blocks -locations` until `Under-replicated blocks` returns to 0. Bring it back with `docker start datanode2`; HDFS then removes the extra copies.
- **Lose the consumer:** `docker restart spark-consumer`. The archive continues from its checkpoint without gaps or duplicates.

## Remaining deployment work

1. **Gold on Silver v1.3:** v1.3 is reconciled on its own lake. Rebuild only the Gold and AQI windows its 7,272 changed readings touch, then rerun the gap-filling check (OpenWeather fills gaps of up to 6 hours) before switching lakes. Station matching is unaffected: the 28 changed locations are outside the Vietnam catalog and the source cross-reference.
2. **Batch Silver and Gold on HDFS:** the stream archive and the raw staging ([stage_to_hdfs.py](src/batch/stage_to_hdfs.py)) already use HDFS; batch Silver and Gold still write local Parquet.
3. **Today's hourly curve:** Silver and Gold are rebuilt daily, so the timeline ends at the last run and `latest_readings` holds only one value per station. Either run them more often with `--since`, or have the consumer also write recent readings to MongoDB.
4. **Scheduling** for the daily Silver run and the station catalog refresh.
5. Recheck the [forecast inputs](docs/forecasting.md) and [station graph](src/graph/station_graph.py) when the historical data changes. For Silver v1.3, none of the 28 changed locations is in the forecasting input files.

## Notes

- **WAQI terms of use:** attribution to the World Air Quality Index Project and the originating EPA is mandatory, the data cannot be used in paid applications, and it cannot be redistributed as cached or archived data. Keep the WAQI archive internal and show the attribution on the dashboard.
- **WAQI values are US AQI sub-indices,** not concentrations, so they cannot be averaged with OpenAQ or OpenWeather values without conversion.
- **Disk use:** the simulated HDFS stores 3 copies of everything on one physical disk.
- **Do not reformat the NameNode** once HDFS contains data. The NameNode container formats itself only on first start.
