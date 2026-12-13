# Cost, resource planning and compliance

All figures are measured on this project's runs (one laptop, 7.7 GB, 18 logical CPUs of which 4 are performance cores, WSL).

## Cost

| Item | Size or time |
|---|---|
| Lake: Near-Silver 22 GB, Silver 21 GB (3.1 billion rows), Gold 27 GB | 71 GB; grows about 1.15 GB per month |
| MongoDB | 3.2 GiB (8.2 GB before the hot/cold split below) |
| Full Silver + Gold rebuild | about 15 h |
| Adding one month (Silver, R14, Gold, AQI, MongoDB) | about 1 h |
| API calls per day: OpenAQ 6 stations / 10 min, WAQI 30 / 15 min, OpenWeather 223 / 1 h | 864 / 2,880 / 5,352 (free plans) |

**What saves the most:**

| Change | Saving |
|---|---|
| Rebuild only months hit by late data, hardlink versions | 3 months in 3.2 h instead of about 15 h; rollback in 2.5 s |
| Compact HDFS blocks into month files | 16,711 files / 53 GB → 533 files / 21.9 GB |
| Spark tuning (codegen limit, column pruning, bucketing, CBO) | 1.6–4.3× on the steps touched |
| Circuit breaker on the producers | a down cycle of 223 stations: 150 s instead of about 112 min |
| Replay reads Silver in batches | 5.4 GB → 0.3 GB of memory |
| Hot/cold split of the global hourly table | 7.46 → 1.70 GiB in MongoDB |

**Not done yet:** delete `reports/silver_for_gold_01` (20 GB of EDA intermediates).

## Hot and cold storage

MongoDB keeps the last 12 Gold months of the global hourly table (`station_hourly_global`).
Gold Parquet keeps every month and serves the older ones. The other collections stay complete:
Vietnam hourly and AQI, global daily, and the stream collections.

| Finding | Handling | Where |
|---|---|---|
| The global hourly table was 7.46 GiB (storage + index), 80 % of MongoDB, and covered 2006-11 → 2026-11. No dashboard page needed the old months | Delete the months before the hot window, oldest first, one month per step with a log line | `mongo_tiers.py prune --hot-months 12` |
| A TTL index works on the clock: if the pipeline stops for a few months, it empties the hot tier | The window ends at the latest Gold month (2026-11 → hot from 2025-12), not at today's date | `mongo_tiers.hot_from()` |
| Deleting does not shrink the files: after the prune, 5.46 of 6.86 GiB was free space inside the collection | `compact` gives the space back to the disk | `mongo_tiers.py compact` |
| A full reload or a late-data rebuild would bring the cold months back | The loader skips months before the window unless `--include-cold` is given, and says which ones it skipped. The rebuild loads only hot months and prunes after each load, so the window moves when a new month arrives | `load_mongo.py`, `rebuild_late_months.py` (step `mongo`) |
| Old hours still have to be readable | `hourly_series()` splits the time range at the first hot month and reads each part from the tier that holds it. The cold part opens only the Gold month folders in range | `tiered_read.py`; World page, section "Chuỗi theo giờ quanh ngày đã chọn" |

**Measured (MongoDB 8.0.4):**

| | Value |
|---|---|
| Prune | 1,317,199,683 documents of 171 months in 4,427 s (about 300 k documents/s) |
| Compact | 16.6 s; storage 6.86 → 1.58 GiB, index 0.60 → 0.12 GiB |
| Whole database | 8.2 GB → 3.2 GiB; the hot tier holds 385,334,223 rows (Gold, 2025-12 → 2026-11) |
| Read one station, PM2.5, 7 days (about 165 hours) | hot 16–23 ms; cold 150–430 ms; across the cutoff, both parts (cold 390–450 ms + hot 16–22 ms). The first read after a restart is slower (hot 457 ms, cold up to 735 ms) |

```bash
python src/serving/mongo_tiers.py status                 # window, first month in MongoDB, sizes
python src/serving/mongo_tiers.py prune --hot-months 12  # --dry-run lists the months first
python src/serving/mongo_tiers.py compact
```

Every action is logged to `reports/mongo_tiers/log.jsonl`.
`tests/test_mongo_tiers.py` (6 tests) covers the window, the split at the cutoff, routing to both
tiers, month pruning in the cold read, and which months the loader keeps.

## Resource planning

- **Memory is what stops jobs; the CPU type is what limits speed.** Every crash was memory. A Gold
  month gains 1.35× from 2 to 4 cores and nothing more beyond that, because the laptop has 4
  performance cores ([spark-and-kafka-scaling.md](spark-and-kafka-scaling.md)).
- **Rules from those crashes:**
  - run one heavy job at a time, and never a Hugging Face upload next to Spark;
  - `mem_guard.sh` stops a job below 400 MB free, and runners resume from the last finished step;
  - write at most 1 M rows per file (daily AQI ran out of heap without it);
  - detach long jobs with `setsid -f nohup`.
- **Growth:** about 14 GB of disk and 12 h of compute per year of data. The streaming load
  (259 stations) is far below what one small Spark job handles.
- **Next step (package A):** Spark executors and consumer autoscaling on Kubernetes, on a 16 GB
  machine.

## Compliance

| Source | Terms | What we do |
|---|---|---|
| [OpenAQ](https://docs.openaq.org/about/terms) | Attribution; licence set per data provider | Credited on the dashboard |
| [WAQI](https://aqicn.org/api/tos/) | Attribution to WAQI and the originating EPA; no redistribution of cached or archived data | Credited; internal use only |
| [OpenWeather](https://openweathermap.org/full-price) | ODbL: visible attribution; a shared database must be under the ODbL | Credited |

- **Fixed:**
  - the Hugging Face extract (`openaq-lake-2025`) held WAQI data and was public, so it is now
    private;
  - the dashboard sidebar now credits all three sources.
- **Checked:**
  - Compose uses ignored `.env` files. The [K3d demo](../k8s/local/README.md) generates Mongo Secrets within its namespace;
  - the synthetic access-control test records have no personal identifiers. Check other artifacts separately before release.
  - every Silver row carries `source_block`, `rules_version` and `build_run_id`.
- **Open:**
  - a public extract would need WAQI removed, each OpenAQ provider's licence checked, the ODbL
    applied, and its README licence text corrected;
  - [The isolated security test](security-and-governance.md) verified mutual TLS, Kafka ACLs, Mongo TLS, authenticated backup and audit receipts in a temporary namespace. The default k3d services and Compose still need transport hardening.
