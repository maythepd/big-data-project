# Late-arriving data and data versioning (batch)

What late data looks like in our sources, how the batch layers are rebuilt when it arrives, and
how every rebuilt month keeps a version that can be restored. The last sections give the results
of the first run (archive listed again up to 2026-11-29, months 2026-09 to 2026-11 rebuilt).

Scope: the **batch** side (S3 archive → Near-Silver → Silver → Gold → MongoDB). Late data on the
**stream** side (watermarks, windows) is a separate piece of work. Message schema versioning
(Schema Registry, `openaq_v2`/`v3`, the stream validator) already exists from the fault-tolerance
work (commit `eddb2f7`, branch `feat/forecast-autoscale`) and is not changed here.

## Summary

- **What arrives late.** The OpenAQ S3 archive publishes one file per location and day. A day's
  file appears **71 h (median) to 80 h (p95/p99)** after the end of that UTC day. 44 of 796,038
  files (0.006%) came more than 7 days late; the latest one 54.7 days late.
- **Files are never rewritten.** Listing the archive again three weeks later found 0 files whose
  size had changed. Late data arrives only as *new files for past days*, so the problem is
  appending, not correcting.
- **Two kinds of lateness.** (1) 4,751 files of 2026-11-03 were missed because the earlier listing
  ran while OpenAQ was still exporting that day: predictable, avoided by treating a day as
  complete only after ~4 days. (2) One station (location 6552256) uploaded 29 days of data
  (2026-10-01 → 11-02) at once on 2026-11-25: unpredictable, and the reason incremental rebuilds
  are needed. Its 29 files (~45 KB) still force a rebuild of the whole month of October, the cost
  of partitioning by month.
- **Stream lag** (Kafka message `ingested_at − event_time`, 877 messages): OpenAQ p50 0.30 h,
  p95 1.13 h, max 15.4 h; WAQI p50 0.29 h, p95 1.28 h.
- **Versions without copies.** Before a month is rebuilt, its files are hardlinked into
  `_versions/`. This costs no disk until the old version is pruned, and any month, or a whole
  rebuild run, can be rolled back.
- **MongoDB backup.** A full `mongodump` takes 7.99 GB and 19.9 min; a measured restore of all 13
  collections took **14.5 min** (counts, indexes and a sample query all match). Reloading the same
  data from the lake took about 3.6 h, and `latest_readings` cannot be rebuilt from the lake at all.
- **First run.** Three months rebuilt (2026-09 to 2026-11) in about 2.5 h of compute, with every
  check passing and MongoDB matching Gold row for row. October gained 4,144 Silver rows from the
  late station; November grew from 3 days to the whole month.

## How late data flows through the layers

```mermaid
flowchart LR
  S3["OpenAQ S3 archive"] -->|"1 list again,<br/>compare"| C["changes.csv<br/>lateness.json"]
  S3 -->|"2 download new files<br/>(old Bronze kept)"| B["Bronze"]
  C -->|"3 changed time intervals<br/>+ what each job reads around a month"| P["plan.json<br/>layer → months"]
  B --> R["4 rebuild only planned months"]
  P --> R
  R --> NS["Near-Silver"] --> SI["Silver + R14"] --> G["Gold hourly"] --> A["AQI, daily"] --> M["MongoDB"]
  R -. "snapshot before,<br/>record after" .-> V["_versions/<br/>history + old files"]
  M -. "dump before reload" .-> BK["backups/mongo/"]
```

### Which months are rebuilt

A change is tracked as a **time interval**, not a whole month, and widened by what each job reads
around a month (all values from the code and the rule files):

| Layer | Reads around month M | So a change at time t is rebuilt in |
|---|---|---|
| Silver build | only rows of M | the month of t |
| R14 temporal flags | ± `context_hours` = 168 h | every month within 168 h of t |
| Gold `station_hourly` | ± `openweather_max_gap_hours` = 6 h | every month within 6 h of the R14 interval |
| AQI and daily tables | [M − 2 days, end of M + 1 day) | months whose read window overlaps the Gold interval |
| MongoDB | | every Gold or AQI month rebuilt |

For a late file, the interval is the UTC span of its own rows (read from Bronze). For new days it
is the file date widened by −1/+2 days (a local-date file holds UTC rows of the days around it).
Without this, a single late file dated 2026-10-01 would drag September into the rebuild.

### Why the S3 part of Near-Silver is rebuilt whole

- A file's rows go to the month of their own timestamp, not of the file name, so a whole rebuild
  of the S3 part is the unit that is always right. The first conversion took 504 s for 488k
  files, so ~15 min is expected for 800k.
- Silver's dedup (R13) breaks ties by `source_block`, which is the file name. A file downloaded
  twice would give two copies with the same `source_block`. Rebuilding from Bronze, which always
  holds the newest copy, avoids the tie without changing any Silver rule.
- Files from the recovered HDFS blocks are not touched.

Silver v1.3 requires an existing v1.3 baseline for incremental Silver and R14 jobs.
Snapshots include the conflict evidence under `silver/conflicts/job=YYYY-MM`.
Replay from a separate lake for migration and keep the measurements, evidence, quarantine
and dependent Gold versions together. A tied source block with differing usable readings
now produces an invalid key. See the [pilot](transformation-audit.md).

## Versions

`src/batch/lake_versions.py` keeps one JSON line per version in `<lake>/_versions/<layer>.jsonl`:

| Field | Meaning |
|---|---|
| `version`, `parent` | 1, 2, 3… per layer and month |
| `action` | `baseline` (state before the first rebuild), `build`, `restore`, `untracked` (files changed outside the log) |
| `run_id` | the job run that produced it |
| `rows`, `files`, `bytes`, `fingerprint` | from Parquet footers; fingerprint = sha256 of file names and sizes |
| `upstream` | version of the layer it was built from (lineage) |
| `snapshot` | folder under `_versions/` holding that version's files (hardlinks) |

Layers: `near_silver`, `silver`, `silver_quarantine`, `gold_hourly`, `aqi_hourly`, `daily`,
`daily_aqi`. Hardlinks are safe because every builder replaces a month by deleting and renaming
files, never by writing into an existing file.

Two versions are kept besides the current one (`prune --keep 2`). MongoDB has its own version: a
dump taken right before each reload.

### Alternatives considered

| Approach | Result |
|---|---|
| Append the late rows to Near-Silver and let dedup sort them out | Wrong when a file is re-downloaded (tie on `source_block`); no rollback |
| Delta Lake (`src/chaos/delta_reprocess.py`, tested on a copy of one Silver month) | Atomic overwrite, `DESCRIBE HISTORY`, `RESTORE`. Would require changing every reader of the lake (MongoDB loader, dashboard, Hugging Face export, ML) |
| **Hardlink snapshots + version log (chosen)** | No change to the builders or readers, no extra disk until pruning, rollback per month or per run. Not atomic: between a crash and its rerun, readers can see a partly replaced month, as before |

## How to run

```bash
# 1. list the archive again and compare (network only, ~40 min)
.venv/bin/python src/batch/list_archive_changes.py --run-id archive_changes_<date> --start 2026-09-29
# 2. download new and changed files (old Bronze copies hardlinked to bronze/openaq_archive_versions/)
.venv/bin/python src/batch/fetch_recent_archive.py download --run-id <run>_download \
    --manifest $LAKE/reports/archive_changes_<date>/manifest.csv
# 3. plan: which layer-months to rebuild
python src/batch/find_changed_months.py --run-id <run> \
    --archive-changes reports/archive_changes_<date>/changes.csv
# 4. rebuild (resumable; --months for a one-month trial, --only for some steps)
python src/batch/rebuild_late_months.py --run-id <run> \
    --archive-manifest reports/archive_changes_<date>/manifest.csv
# versions
python src/batch/lake_versions.py list --layer gold_hourly --month 2026-10
python src/batch/lake_versions.py diff --layer silver --month 2026-10 1 2 --by dq_status
python src/batch/lake_versions.py rollback-run --run-id <run>_gold            # add --apply to do it
# MongoDB
python src/serving/mongo_backup.py dump | drill | prune --keep 7
```

`.venv` is needed for boto3 (steps 1–2). Tests: `tests/test_late_data.py` (19 tests, no Spark and
no network).

## Files

| File | Role | Input → output |
|---|---|---|
| `src/batch/list_archive_changes.py` (new) | List the S3 archive again, compare with an earlier manifest, measure lateness | S3 + old `manifest.csv` → `manifest.csv` (with ETag, LastModified), `changes.csv`, `lateness.json` |
| `src/batch/fetch_recent_archive.py` (changed) | `download --manifest`: keep the replaced Bronze copy; `convert --manifest --replace-runs`: rebuild the S3 part of Near-Silver | manifest → Bronze, Near-Silver |
| `src/batch/find_changed_months.py` (new) | Changed intervals → layer-months to rebuild; stream lag | `changes.csv`, Bronze, `stream_copy/`, rule files → `plan.json`, `stream_lateness.json` |
| `src/batch/lake_versions.py` (new) | Snapshot, record, list, diff, restore, rollback a run, prune | month folders → `_versions/` |
| `src/batch/rebuild_late_months.py` (new) | Runs the existing jobs in order for the planned months, with versions around each step | `plan.json` → lake, MongoDB, `steps/*.json` |
| `src/serving/mongo_backup.py` (new) | MongoDB dump, measured restore drill, prune | MongoDB → `backups/mongo/<time>/` |
| `src/serving/load_dashboard_summaries.py` (changed) | Picks up rebuild runs from the version log; adds `late_data`, `data_versions`, `mongo_backups` | reports, `_versions/` → MongoDB summaries |
| `src/dashboard/views/pipeline.py` (changed) | "Dữ liệu đến muộn & phiên bản" block on the Pipeline page | summaries → page |
| `tests/test_late_data.py` (new) | 19 unit tests | — |

The original late-data experiment kept the previous Silver rules (`config/silver_rules_v1.yaml`, `rules.py`), the message contract
(`src/common/contract.py`, `config/schemas/`), the stream code and existing tests. The subsequent v1.3 pilot uses a new rules file.

### Trial runs

`--months <M>` runs every step for one month only, to measure time and memory before the full run.
Its results are not final for the cross-month steps: R14, Gold and AQI of a month read the months
around it, which a one-month trial has not rebuilt. On the first run, October's Gold differed by
2,233 rows between the trial and the full run, all in the last 15 days of the month (R14 reading
into November). So:

- the full run keeps only the trial's month-local results (Near-Silver and Silver R01–R13, through
  `--keep-built-months`, checked against the version log);
- a trial's cross-month jobs get their own job ids (`<run>_trial_<step>`). Jobs resume from
  per-month done markers, so a shared id would make the full run skip the trial's month and keep
  its stale result.

The runner can be resumed from any step (`--only <steps>`); the MongoDB step dumps the database
before reloading it.

## Results of the first run

**Archive listing** (files dated 2026-09-29 → 2026-11-29): 796,038 files, 56,599 locations,
0 errors. 488,314 unchanged, 0 changed, 4,780 late, 302,944 new days, 0 gone. 307,724 files
downloaded, 0 failed.

**Plan.** Silver build: 2026-10, 2026-11. R14, Gold hourly, AQI/daily, MongoDB: 2026-09 to
2026-11. September is in because one location sent a late file for 2026-10-01 and R14 looks
168 h back (the changed interval starts 2026-09-24 13:00).

**Step times** (local[8], 7.7 GB of memory; lowest free memory during the run 2,078 MB):

| Step | Seconds |
|---|---|
| Near-Silver (S3 part, 796,038 Bronze files → 119,467,396 rows) | 838 |
| Silver R01–R13 | 1,156 (2026-10), 1,010 (2026-11) |
| R14 | 1,251 (2026-09), 1,102 (2026-11), 439 (2026-10) |
| Silver check (reconciliation, key uniqueness, valid rows) | 421 |
| Gold hourly, 3 months | 994 |
| AQI and daily tables, 3 months | 2,026 |
| Gold check, 3 months | 147 |
| MongoDB dump (7.99 GB) | 1,194 |
| MongoDB reload, 3 months | 910 |
| Dashboard summaries | 40 |

**Checks.** Silver: input rows = Silver + quarantine + removed duplicates
(4,024,753,644 = 3,225,456,640 + 65,075 + 799,231,929), 0 duplicate keys in 528 files. Gold: all
3 months pass. MongoDB matches Gold: `station_hourly_global` has exactly the Gold rows of each
month, and `station_hourly` (Vietnam) the Gold check's Vietnam rows. All 7 dashboard pages render
without errors (`streamlit.testing.AppTest`).

**Rollback.** `rollback-run` of the AQI step restored 3 tables in 2.5 s; fingerprints matched the
old version after the rollback and the new one after restoring it again. A restore drill of the
MongoDB dump (throwaway container) matched 13/13 collections and indexes, RTO 869 s.

**Rows before and after.** 2026-09 is rebuilt only because R14 of 2026-10 looks 168 h back; its
rows do not change.

| Layer | 2026-09 | 2026-10 | 2026-11 |
|---|---|---|---|
| Silver | 65,001,279 (same) | 62,487,649 → 62,491,793 (+4,144) | 5,319,558 → 52,603,564 |
| Gold hourly | 34,741,103 (same) | 33,302,900 → 33,304,219 (+1,319) | 2,799,194 → 27,617,518 |
| AQI hourly | 9,173,885 (same) | 8,672,291 → 8,672,767 (+476) | 703,250 → 6,871,016 |
| Daily | 1,615,061 (same) | 1,566,830 → 1,566,844 (+14) | 141,904 → 1,306,676 |
| Daily AQI | 430,999 (same) | 416,737 → 416,760 (+23) | 36,132 → 338,424 |

Silver 2026-10 holds 3 earlier versions (baseline, Silver R01–R13, the trial's R14) besides the
current one; `prune --keep 2` removes the oldest.

## Open points

- A day is complete only after ~4 days (p99 80 h). Months whose last days are younger than that
  will get late files at the next listing.
- The stream does not feed Gold yet: `build_gold.py --stream` reads `stream_copy/batches/`, which
  is not on this machine (only the raw `stream_copy/readings/` is).
- The copies of the lake on Hugging Face (`maythepd/big-data-near-silver`, up to 2026-09;
  `vdmhth123/openaq-lake-2025`) are older than the rebuilt months.
