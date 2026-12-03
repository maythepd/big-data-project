# Sensor quality control: quarantine of stuck sensors

Silver's rules check each reading on its own and against the same sensor's history. Some faulty
sensors pass all of them:

- **US low-cost sensors** stuck between 400 and 1,450 µg/m³ for months.
- **A station that jumps to a fixed error value**, 986.42 µg/m³.

These sensors look plausible alone. They are only wrong compared with the stations around them.

`src/gold/sensor_quarantine.py` adds a quality-control stage on Gold. It finds the periods when a
sensor was faulty and writes them to a **quarantine table**. Gold itself is not changed: it stays
the record of what was measured. Consumers leave the quarantined days out through one function,
`apply_quarantine()`.

## Summary

- **Run `qc_v1_03`** (2016-01 → 2026-11, PM2.5, 63 s at `local[2]`):
  - 630 quarantine periods at 305 stations, 2,468 station-days (0.02 % of 12.08 million);
  - no Vietnamese station is affected.
- **Stuck sensors are removed for their whole faulty period,** including the days below the
  threshold. Examples:
  - Dobbins (US): 207 days from 2024-07-31 to 2025-04-28;
  - Coastal Sciences Campus (US): 200 days, 16 of them below 250 µg/m³.
- **Real episodes stay.**
  - 10,807 high days are confirmed because their neighbours are high too, for example Delhi
    after Diwali, November 2016.
  - Days without enough neighbours stay as well, for example Canberra during the bushfires,
    January 2020 (`unverified`).
- **Effect on statistics.** In 2025, the US standard deviation of daily PM2.5 drops from 19.1 to
  7.7, and Kazakhstan's mean from 46.4 to 34.2. Medians, trends and Spearman correlations barely
  move.

## The stages

| Stage | Spark | What it does |
|---|---|---|
| 1. Neighbours | grid join: 0.5° cells, `explode` of the 3 × 3 cells around, haversine filter, `row_number` over distance; broadcast of the candidates, sort-merge join for neighbour values | The 10 nearest stations within 50 km that were active during at least 30 of the same days. Their median on each day of the candidate station |
| 2. Day signals | window functions: count of the same value (to 0.01) per station | Ratio to the neighbour median. Whether the day **opens** a period and whether it **holds** one |
| 3. Periods | `applyInPandas` per station and parameter (business rule in pandas) | Groups the days into quarantine periods |
| 4. Quarantine table | Parquet under `gold/quality/sensor_quarantine/run_id=<run>/` | `periods` (station, parameter, start, end, reason, counts, `qc_version`, `build_run_id`); `days` (audit of every high day: value, neighbour median, ratio, verdict); `summary.json`; `CURRENT` names the run in use |
| 5. Apply | broadcast range join (`left_anti` on station, parameter, start ≤ date ≤ end) | `apply_quarantine(df, periods)`, for daily or hourly tables. An hour's local day uses Gold's 01..24 labelling |

### Rules (`qc_v1`)

| Rule | Value | Why |
|---|---|---|
| A day **opens** a period | ≥ 250 µg/m³, and either ≥ 3× the neighbour median (at least 2 neighbours reporting) or the same value (to 0.01) on ≥ 3 days at the station | 250.5 is where EPA "hazardous" starts. A daily mean of 18–24 hours never repeats exactly: 0 of 10,807 confirmed days do |
| A day **holds** a period | ≥ 2× the neighbour median and ≥ 100 µg/m³, or ≥ 250 with no neighbour data | Catches the stuck days below 250 |
| Gaps | up to 3 days without data inside a period | |
| Extension | only when a run has ≥ 3 opening days | A local hotspot with 1–2 extreme days loses only those days, not the days around them |

## Findings and how each is handled

| Finding | Handling | Where |
|---|---|---|
| **Neighbours from another era.** The 10 nearest stations over the whole history were often inactive at the same time. Dobbins had no usable neighbour, so its days came out `unverified` (run `qc_v1_01`) | A neighbour must share at least 30 active days with the station before it is ranked | stage 1, `min_overlap` |
| **Local hotspots were over-extended.** Loni (Ghaziabad, an industrial area) had 1 opening day stretched to 17 days by the hold rule (run `qc_v1_02`) | Extend only runs with ≥ 3 opening days. Loni now loses 1 day, and only 47 days confirmed by the first check are quarantined | stage 3, `min_opens` |
| **Lone stations with fixed error codes.** A Mexican station reports 986.42 on 50 days | The repeated-value rule opens a period without neighbours: 46 of its days | stage 2 |
| **3,577 high days cannot be checked** (fewer than 2 neighbours). They stay in | Next version: compare with a gridded reference (CAMS reanalysis) or with the station's own level before and after | `qc_v2` |
| **Real hotspots with ≥ 3 extreme days**, for example Srinagar in winter (12-day periods), may be quarantined | The `days` audit table lists value, neighbour median and ratio for review. Add a per-station allow-list in a config file when a hotspot is confirmed | `config/`, `qc_v2` |
| **The thresholds are for PM2.5 only** | Per-parameter thresholds before running it on PM10 or gases | `--parameters`, `RULES` |
| **MongoDB held the quarantined days** in the collections loaded before this stage | Removed without a reload: 13,295 global hourly documents (85 stations, hot months only) and 2,784 daily documents (305 stations) in 10 s. The documents are saved first, so `restore` puts them back. Deleting by `_id` scanned the whole time series (no `_id` index) and was stopped after 18 min; the delete now goes through the (location, parameter, time) index | `mongo_quarantine.py`; the rebuild runs `remove` after every load |

## Who reads the quarantine

| Consumer | How |
|---|---|
| Statistics (`air_quality_statistics.py`) | `apply_quarantine()` on the current run by default; `--no-quarantine` turns it off |
| MongoDB loader (`load_mongo.py --quarantine`) | pyarrow, since the loader is a plain Python process and not a Spark job. Only rows of quarantined stations are checked (`pc.is_in`), so a normal batch costs one vectorised lookup |
| Late-data rebuild (`rebuild_late_months.py`) | A `qc` step after `gold_check` reruns the quarantine on the whole history (about 1 min). Then `mongo` loads with `--quarantine` and runs `mongo_quarantine.py remove` for new periods in months it did not reload. A trial run uses `--no-current`, so it does not replace the quarantine in use |
| MongoDB cleanup (`mongo_quarantine.py plan / remove / restore`) | Same days and collections as the loader (the ones with a parameter in their meta). `restore` skips documents still there, since a time series does not enforce a unique `_id` |
| Dashboard summary (`load_dashboard_summaries.py`, `pm25_monthly`) | Leaves out the quarantined PM2.5 station-days: 2,468 station-days in 99 months; 2024-08 outside Vietnam goes from 11.51 to 10.60 µg/m³ |
| ML forecast (`aqi_forecast.py`, An's branch) | Should read Gold through `apply_quarantine()` before building features and labels |

**Versioning.** Each run is its own folder, and `CURRENT` points to one of them. Going back to an
earlier quarantine means writing its run id to `CURRENT`.

## How to run

```bash
spark-submit --master local[2] --driver-memory 2g src/gold/sensor_quarantine.py --run-id qc_v1_03
# -> LAKE/gold/quality/sensor_quarantine/run_id=qc_v1_03/{periods,days,summary.json} and CURRENT
python src/serving/load_mongo.py --collections station_hourly_global --months 2026-11 --quarantine
python src/serving/mongo_quarantine.py plan     # then remove; restore <folder> undoes it
```

`tests/test_sensor_quarantine.py` has 10 tests:

- a stuck period includes the lower days in it and ends when the sensor recovers;
- a hotspot with one extreme day loses only that day;
- a run that holds but never opens is kept;
- a city-wide episode is not quarantined;
- a repeated error value opens a period without neighbours;
- lone high days without repeats stay;
- a gap longer than 3 days splits a period;
- the neighbour search crosses grid cells, keeps the k nearest and requires shared active time;
- `apply_quarantine` works on daily and hourly rows;
- the MongoDB loader drops quarantined hours and days.

`tests/test_mongo_quarantine.py` (5 tests) covers the local day of an hour, the query windows at
any UTC offset, the index-friendly delete filter, and the dashboard summary filter.
