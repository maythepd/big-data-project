# Statistics and time series of PM2.5 (Spark)

`src/stats/air_quality_statistics.py` computes, in Spark, statistics of daily PM2.5 per
country. It follows the project scope: the processing is global and Vietnam is the focus.
Vietnam is split at 16° N into VN-North and VN-South.

- **Input.**
  - Gold `station_daily`: valid days only, at least 18 of 24 hours.
  - Gold `station_daily_aqi`.
  - The station countries in `data/dim/openaq_locations_world.parquet`, from
    `fetch_region_locations.py --bbox ""`.
- **Scope.** 2016-01 to 2026-11.
  - 18,971 stations in 154 countries, 12.08 million station-days.
  - The OpenAQ API lists 26,464 locations. That covers 94.3 % of Gold's valid PM2.5
    station-days; the stations it no longer lists are dropped.
- **Output.** `LAKE/reports/<run-id>/stats.json` and `station_trends.parquet`.
- **Runtime.** 307 s at `local[2]` with 2 GB.

| Method | Spark |
|---|---|
| Descriptive statistics per country and year | `pyspark.ml.stat.Summarizer` (count, mean, variance, min, max) |
| Correlation between pollutants | `pyspark.ml.stat.Correlation`, Pearson and Spearman |
| Seasonal profile | mean per country and calendar month |
| Trend | seasonal Mann-Kendall test and Sen's slope, from a self-join of monthly means |
| Exceedance | share of days and of stations above WHO 2021 and QCVN 05:2023 limits |
| Persistence | autocorrelation at lags 1–7 days of deseasonalised daily means |

## Results

### Levels, 2025

Summarizer results, countries with at least 3,000 station-days, plus Vietnam:

| Country | Station-days | Mean (µg/m³) | Std |
|---|---:|---:|---:|
| Pakistan | 25,522 | 110.1 | 92.6 |
| India | 125,719 | 46.7 | 47.0 |
| VN-North | 1,788 | 42.5 | 28.6 |
| Thailand | 77,358 | 23.4 | 20.5 |
| South Korea | 216,299 | 16.5 | 10.8 |
| Germany | 121,547 | 10.3 | 8.6 |
| Japan | 366,728 | 9.6 | 5.9 |
| United States | 748,925 | 8.4 | 19.1 |
| Australia | 36,127 | 5.0 | 6.0 |

### Seasons

Monthly means, the highest against the lowest:

| Country | Peak | Low | Ratio |
|---|---|---|---:|
| VN-North | January, 67.8 | July, 21.8 | 3.1 |
| VN-South | November, 41.2 | August, 20.3 | 2.0 |
| Pakistan | December, 184.9 | August, 38.6 | 4.8 |
| India | December, 101.8 | August, 25.4 | 4.0 |
| China | January, 64.3 | August, 20.2 | 3.2 |
| Thailand | April, 44.4 (burning season) | August, 10.0 | 4.4 |
| Chile | July, 43.5 (southern winter) | November, 14.9 | 2.9 |
| United States | August, 10.3 (wildfires) | April, 6.4 | 1.6 |

In South and East Asia, the winter dry season is 3–5 times worse than the monsoon. Vietnam
follows the same pattern.

### Trends

Seasonal Mann-Kendall test on stations with at least 5 years of monthly means; a trend counts
when it is significant at 5 %. Overall, 2,932 stations qualify: 916 decrease and 232 increase.

| Country | Stations | Decreasing | Increasing | Median Sen's slope |
|---|---:|---:|---:|---|
| United States | 1,039 | 350 | 107 | −0.09 µg/m³/year (−1.3 %) |
| India | 190 | 42 | 11 | −0.85 (−1.6 %) |
| Canada | 180 | 76 | 10 | −0.16 (−2.7 %) |
| France | 150 | 52 | 0 | −0.19 (−2.3 %) |
| Taiwan | 68 | 58 | 0 | −1.0 (−5.1 %) |
| Chile | 90 | 4 | 63 | +0.84 (+4.2 %) |
| VN-South (US post, HCMC, 2016–2023) | 1 | 1 | 0 | −1.6 (−6.8 %), p = 0.006 |
| VN-North (Hanoi, 2016–2025) | 1 | 0 | 0 | +0.5 (+1.1 %), p = 0.55 |

### Exceedance, 2025

- **WHO annual guideline (5 µg/m³).** Only 459 of 7,321 station-years (6.3 %) meet it, mostly
  in Australia, the Nordic countries and the United States.
- **Share of days above the WHO 24-hour guideline (15 µg/m³):**

  | Pakistan | VN-North | India | Thailand | South Korea | Germany | United States |
  |---:|---:|---:|---:|---:|---:|---:|
  | 98 % | 92 % | 86 % | 58 % | 45 % | 19 % | 11 % |

- **Share of days above the QCVN 24-hour limit (50 µg/m³):**

  | Pakistan | India | VN-North | Thailand | United States |
  |---:|---:|---:|---:|---:|
  | 64 % | 30 % | 29 % | 8 % | 0.4 % |

### Correlation between pollutants

Spearman correlation of daily means, on station-days where all five pollutants are valid:

| | World (2.35 million days) | Vietnam (778 days) |
|---|---:|---:|
| PM2.5 – PM10 | 0.90 | 0.81 |
| PM2.5 – CO | 0.67 | 0.06 |
| PM2.5 – NO2 | 0.55 | 0.27 |
| PM2.5 – O3 | 0.15 | −0.06 |

### Persistence

Median autocorrelation of deseasonalised daily PM2.5:

| Country | Stations | Lag 1 | Lag 2 | Lag 3 | Lag 7 |
|---|---:|---:|---:|---:|---:|
| VN-North | 22 | 0.61 | 0.29 | 0.13 | 0.10 |
| Thailand | 485 | 0.74 | 0.44 | 0.27 | 0.05 |
| India | 647 | 0.66 | 0.42 | 0.28 | 0.11 |
| United States | 3,959 | 0.58 | 0.26 | 0.14 | 0.03 |
| Japan | 1,121 | 0.58 | 0.26 | 0.12 | −0.02 |

- **An anomaly lasts 2–3 days everywhere.** This is why the ML forecast uses lag features.
- **Regions with burning seasons persist longest:** Thailand and India.

## Limits

- **Vietnam has little long history.**
  - Only the two US diplomatic-post stations have 5 or more years. The Vietnamese trends rest on
    one station each, and most Vietnamese stations start in 2024.
  - The Vietnamese correlation uses only 778 station-days.
- **The station mix changes over time.**
  - China is in the lake almost only for 2018–2021: 61 k to 427 k station-days a year, against
    1–4 k in the other years.
  - Chile's network grew after 2021.
  - Country means per year mix different stations. The trends are per station, so they are not
    affected.
- **Pooled correlations mix stations.** Differences between stations add to the day-to-day
  correlation. Spearman is less sensitive to units and outliers than Pearson.
- **The Mann-Kendall test corrects neither ties nor serial correlation.** Monthly means are rarely
  tied, but serial correlation makes the p-values somewhat optimistic.
- **Outliers that passed Silver** include days of 1,497 µg/m³ (Kazakhstan), 1,453 (United
  States) and 966 (Philippines). They move means and Pearson, but not medians, Sen's slope or
  Spearman.

## What this means for the forecast, and how to handle it

The ML forecast (`src/ml/aqi_forecast.py`, branch `feat/forecast-autoscale`, run `ml_hist_2y`)
uses its own 2-year lake (2024–2025, hourly). It does not read this job's output, but these
results bear on its features and data.

| Finding | Effect on the forecast | Handling | Where |
|---|---|---|---|
| A daily anomaly lasts 2–3 days (lag-1 autocorrelation 0.55–0.75) | Lags of 1–24 h miss the second and third day | Add 48 h and 72 h lags to `LAGS`, and compare the error per horizon with `ml_hist_2y` | `src/ml/scoring.py` |
| Season: dry-season winter is 3–5× the monsoon (VN-North 3.1×, India 4.0×) | No month feature, and the test is December only, the peak month | Add day of year as `sin`/`cos`; trees combine it with latitude for each hemisphere. Back-test one month per season, not only December | `aqi_forecast.py` |
| China is in the lake almost only for 2018–2021 | On Gold 2020-11 → 2026-11, a uniform 10 % sample of non-VN rows is mostly China in 2020–2021 | Sample per country and month (a cap per country), using `openaq_locations_world.parquet` | `aqi_forecast.py`, `sample()` |
| Sensors stuck at 1,300–1,450 µg/m³ for months: 1,801 days above 500 at 334 stations, mostly US low-cost sensors (one has 184 such days) | Wrong labels and features in training | A neighbour check: flag a station-day above 500 when the median of stations within 50 km is far lower. Real episodes (Delhi, Lahore, Ulaanbaatar) keep high neighbours and stay in. Use it as a new rules version, not by editing v1 | Silver rules v2, or a filter before ML and statistics |
| Vietnam: most stations start in 2024; only 2 have 5+ years | Too little Vietnamese data to train alone; a December test has about 3,500 Vietnamese station-hours | Keep training on the world and scoring Vietnam separately, as now. When ML moves to Gold 2020-11 → 2026-11, test on months spread across 2026 | `aqi_forecast.py` |
| Station mix changes from year to year (China, Chile) | Country means per year are not comparable | For country series, use a fixed panel of stations present every year. The trends are per station, so they are not affected | this job |

## How to run

```bash
python -m src.ingestion.openaq.fetch_region_locations --bbox "" --limit 500 \
    --out data/dim/openaq_locations_world.parquet
spark-submit --master local[2] --driver-memory 2g src/stats/air_quality_statistics.py \
    --run-id air_quality_stats_world --start 2016-01-01 --end 2026-12-01
```

`tests/test_air_quality_statistics.py` has 7 tests. They check each function against plain
Python on hand-made series:

- Summarizer against `statistics`;
- the seasonal Kendall S, variance and Sen's slope against a brute-force version;
- the exceedance counts;
- the autocorrelation of an alternating series;
- the rule that a correlation needs all five pollutants valid.
