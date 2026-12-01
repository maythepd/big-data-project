# Cost, resource planning and compliance

All figures are measured on this project's runs (one laptop, 7.7 GB, 8 cores, WSL).

## Cost

| Item | Size or time |
|---|---|
| Lake: Near-Silver 22 GB, Silver 21 GB (3.1 billion rows), Gold 27 GB | 71 GB; grows about 1.15 GB per month |
| MongoDB | 8.2 GB, of which 6.8 GB is the global hourly table |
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

**Not done yet:** delete `reports/silver_for_gold_01` (20 GB of EDA intermediates); keep only recent
months of the global hourly table in MongoDB.

## Resource planning

- **Memory is the limit, not CPU.** Every crash was memory. Going from 2 to 6 cores gives only
  1.6–2.1×.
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
  - secrets are only in `.env` files that git ignores;
  - there is no personal data;
  - every Silver row carries `source_block`, `rules_version` and `build_run_id`.
- **Open:**
  - a public extract would need WAQI removed, each OpenAQ provider's licence checked, the ODbL
    applied, and its README licence text corrected;
  - Kafka and MongoDB access control is package B.
