# Custom aggregations and the cost-based optimizer

Two Spark experiments on one full month of Gold (October 2026, 9.25 M PM2.5/PM10 station-hours):

- **E1:** grouped-aggregate pandas UDFs (UDAFs) compared with the built-in aggregations that
  production uses.
- **E2:** whether the cost-based optimizer (CBO) repairs a join written in the wrong order.

## Summary

- **Results match.** The UDAFs give the same results as the built-ins:
  - NowCast differs by at most 2.3e-13 over 8.94 M non-null values, with 0 null mismatches.
  - Median and MAD agree exactly on all 479,255 station-days.
- **The UDAFs are slower:** 2.5–3.1× for NowCast and 14–19× for median + MAD, at 2, 4 and 6
  cores. Production therefore keeps the built-ins. The UDAFs stay as a readable reference
  implementation and as a test oracle.
- **The AQI pandas UDF is the opposite case:** a scalar UDF over one column (the breakpoint
  table as a NumPy lookup) is 1.8× faster than the 12-branch `CASE` expression and gives
  identical tables, so the AQI build now uses it by default.
- **`percentile_approx` is not cheaper than the exact `median`** on these groups (24 values per
  day), and it can be far off. Its mean error is 0.33 µg/m³, but its largest error is
  324.8 µg/m³. Gold keeps the exact median.
- **CBO works only with column statistics.** Starting from the badly ordered query:
  - With `ANALYZE … FOR COLUMNS`, the CBO joins the 62 Vietnam stations first and broadcasts
    every join. This is 2.7–4.3× faster than the written order, and faster than the same query
    ordered by hand.
  - With table statistics only, it finds the same order. But it estimates 2.06 billion rows
    after the first join, so it falls back to a sort-merge join for the last one.

## E1: custom aggregations

| Aggregation | Built-in (production) | UDAF (`src/gold/custom_aggregations.py`) |
|---|---|---|
| NowCast PM2.5/PM10 (weighted mean of the last 12 h) | `collect_list` over a 12 h range window + higher-order functions (`aqi.nowcast`) | `nowcast_udaf()`: one pandas UDAF over the same window |
| Daily median and MAD per station | exact `median` over a window, then `median(abs(x - median))` | `median_udaf` + `mad_udaf` in one `groupBy` |
| (approximation) | `percentile_approx` for both passes + a join | — |

Outlier hours are hours more than k · 1.4826 · MAD from their day's median, counted on days
with at least 12 hours. With k = 5 this flags 177,016 hours: 146,972 PM2.5 and 30,044 PM10.

**Run time.** Each variant writes to the `noop` sink, so everything is computed and nothing is
stored. Times are the best of 2 runs, with `--driver-memory 3g`.

| Variant | local[2] | local[4] | local[6] | UDAF / built-in (2 / 4 / 6 cores) |
|---|---:|---:|---:|---|
| NowCast, built-in | 300.7 s | 217.9 s | 159.7 s | |
| NowCast, UDAF | 929.8 s | 554.3 s | 431.4 s | 3.1× / 2.5× / 2.7× |
| Median + MAD, exact built-in | 12.0 s | 9.8 s | 7.6 s | |
| Median + MAD, UDAF | 228.7 s | 140.0 s | 111.2 s | 19.1× / 14.3× / 14.6× |
| Median + MAD, `percentile_approx` | 15.0 s | 11.1 s | 10.7 s | |

- **Why the UDAFs are slower.** Every row goes through Arrow to a Python worker, and the
  NowCast UDAF is called once per window frame (9.25 M calls).
- **Scaling from 2 to 6 cores:**
  - The built-ins speed up 1.9× (NowCast) and 1.6× (median + MAD).
  - The UDAFs speed up 2.1×, because their Python work divides across more workers.
  - The gap narrows with more cores but stays large.

```bash
spark-submit --master local[4] --driver-memory 3g src/gold/compare_custom_aggregations.py \
    --run-id custom_aggregations_2026_10_c4 --month 2026-10
# -> reports/<run>/comparison.json (times, checks, outlier counts), reports/<run>/plans/*.txt
```

### AQI: pandas UDF against the built-in expression

`build_aqi_daily.py --aqi-impl` chooses how the US and Vietnam indices are computed from the
breakpoint tables: `aqi.index_pandas` (a scalar pandas UDF with `searchsorted`) or
`aqi.index_builtin` (one `CASE` branch per breakpoint segment). Both ran on 2026-10 with the
settings of the late-data rebuild (2 cores, 3 GB, 1 M rows per file):

| Step | Built-in | pandas UDF |
|---|---|---|
| Hourly AQI (8,672,767 rows) | 290.7 s | 164.0 s (1.8×) |
| Daily tables | 82.9 s | 60.4 s |
| Whole job | 950 s | 677 s |

The three output tables were equal row for row in both directions (`exceptAll`, without the
`build_run_id` column). The rolling means before the AQI step use the same code in both runs;
their time (527 s and 413 s) differs because the second run read the hourly Gold from the page
cache. Why the expression is slower is not verified; a likely cause is its size (6 pollutants ×
2 standards × up to 8 segments), since Spark gives up whole-stage code generation for very large
methods. The UDF is now the default; `--aqi-impl builtin` stays for comparison.

## E2: cost-based join reordering

**The query.** It joins `station_hourly` (33.3 M rows), `station_daily` (1.57 M), `dim_location`
(57,835) and the Vietnam station list (62), then averages per station and parameter. It is
written in the worst order: the two large tables first, the most selective table last. Each
variant runs it with AQE on and with AQE off.

| Variant | Join order in the plan | Joins | Estimated rows after 1st join | AQE on | AQE off |
|---|---|---|---:|---:|---:|
| `no_stats`: CBO off | hourly ⋈ daily ⋈ loc ⋈ vn (as written) | 3 broadcast | — | 5.76 s | 6.24 s |
| `table_stats`: CBO + `joinReorder`, `ANALYZE TABLE` | hourly ⋈ vn ⋈ loc ⋈ daily | 2 broadcast + sort-merge | 2.06e9 | 2.48 s | 3.58 s |
| `column_stats`: plus `ANALYZE … FOR COLUMNS` | hourly ⋈ vn ⋈ loc ⋈ daily | 3 broadcast | 1.34e5 | **1.35 s** | **2.29 s** |
| `hand_ordered`: CBO off, good order written by hand | vn ⋈ hourly ⋈ loc ⋈ daily | 3 broadcast | — | 2.19 s | 2.88 s |

- **How the CBO estimates rows.**
  - With table statistics only, it knows row counts but not how many keys match. So it
    estimates the first join as almost a cross product, and the last join is planned as a
    sort-merge join.
  - Column statistics (distinct values, min/max, nulls) give a realistic estimate. Every join is
    then broadcast.
- **Why `column_stats` beats the hand-ordered query.** It broadcasts the small result of the
  first two joins and streams `daily`. The hand-ordered query broadcasts `daily` (20.6 MiB).
- **Cost of the statistics.**
  - `ANALYZE TABLE`: 1 s.
  - `ANALYZE … FOR COLUMNS`: 5–6 s.
  - Statistics are worth computing for tables that are queried repeatedly.
- **AQE.** It makes every variant faster, but it does not change the join order. That is the
  CBO's job.
- **All variants return the same 29 rows.**

```bash
spark-submit --master local[4] --driver-memory 3g src/gold/cbo_join_experiment.py \
    --run-id cbo_join_2026_10_aqe_on --month 2026-10 --aqe true
# -> reports/<run>/cbo.json, reports/<run>/plans/<variant>.txt and <variant>_cost.txt
```

## Files

| File | Role |
|---|---|
| `src/gold/custom_aggregations.py` | UDAFs (NowCast, count, median, MAD), their built-in equivalents, outlier hours |
| `src/gold/compare_custom_aggregations.py` | E1: times each variant and checks the results against each other |
| `src/gold/cbo_join_experiment.py` | E2: runs the four variants and saves plans, cost plans and times |
| `tests/test_custom_aggregations.py` | 5 tests: the UDAFs match the built-ins, the NowCast null rule, outlier detection, local day |

## Limits

- **One machine.** Everything ran on one laptop with 7.7 GB of RAM and in `local[n]` mode, so the
  absolute times are this machine's. The ratios between variants are the result.
- **Small E2 query.** It runs in seconds, so the gains are relative. The same plan difference
  matters more on several months, where a sort-merge join shuffles all of `station_hourly`.
