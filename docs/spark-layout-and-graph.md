# Pivot, partition pruning, bucketing and GraphFrames

Three Spark experiments that the guideline asks for and that are not covered elsewhere. [Summary data](spark-layout-and-graph.json). Join order and the cost-based optimizer are in [spark-custom-aggregation-and-cbo.md](spark-custom-aggregation-and-cbo.md).

## Coverage matrix: pivot and unpivot

[src/eda/profile_silver_for_gold.py](../src/eda/profile_silver_for_gold.py), step 3, profiles Silver before Gold is built.

1. Count distinct hours per location and parameter.
2. `pivot("parameter", params)` turns this into one wide row per location, with 0 for missing pairs.
3. The matrix is written, read back and `unpivot` restores one row per location and parameter. Pairs with 0 hours are dropped.
4. A broadcast join with the Vietnam station list marks Vietnamese locations, so a location with several sensors is counted once.

| Parameter | Locations | Location-hours | Locations with ≥30 days | VN locations | VN location-hours |
|---|---:|---:|---:|---:|---:|
| PM2.5 | 51,298 | 322,478,600 | 19,144 | 56 | 316,049 |
| NO₂ | 14,621 | 277,233,260 | 12,715 | 37 | 133,528 |
| O₃ | 11,825 | 259,081,026 | 10,223 | 5 | 49,381 |
| PM10 | 37,650 | 228,875,411 | 12,335 | 38 | 147,893 |
| SO₂ | 10,155 | 173,523,054 | 8,830 | 5 | 38,604 |
| CO | 7,937 | 122,358,664 | 6,827 | 37 | 135,250 |

PM2.5, PM10, NO₂ and CO have the best Vietnam coverage, so the VN and US AQI rely mainly on them. O₃ and SO₂ come from only 5 Vietnamese locations.

## Partition pruning and bucketing

The same step compares co-located sensors: a self-join of sensor-hours on `location_id`, `parameter`, `unit` and `hour`. For 2024 the job runs the join twice, with broadcast joins disabled so both variants use sort-merge joins:

- **plain:** Silver sensor-hours read from Parquet partitioned by year;
- **bucketed:** the same rows saved with `bucketBy(64, *JOIN_KEYS).sortBy(*JOIN_KEYS)`.

| Variant | Seconds | Exchanges | Sort-merge joins | Pair-hours |
|---|---:|---:|---:|---:|
| Plain | 194.8 | 5 | 2 | 413,685 |
| Bucketed | 94.4 | 2 | 2 | 413,685 |

- **Pruning:** both physical plans show `PartitionFilters: [isnotnull(year), (year = 2024)]`, so only the 2024 partition is read.
- **Bucketing:** the bucketed scan reports `Bucketed: true` and `SelectedBucketsCount: 64 out of 64`. Spark skips three exchanges, and the join takes half the time with the same result.
- **Cost:** writing the bucketed table is an extra pass, so bucketing pays off only for a table joined on the same keys repeatedly. All join keys must be bucket columns; with fewer, Spark 3.5 still shuffles.

## GraphFrames: stations whose PM2.5 moves together

[src/graph/station_graph.py](../src/graph/station_graph.py) builds a station graph for Southeast Asia in 2025 from daily valid PM2.5 in Gold.

- **Vertices:** 609 stations with at least 120 days, 144,920 station-days.
- **Daily anomaly:** log PM2.5 minus its centred ±15-day mean, so the dry-season rise that every station shares does not create links.
- **Edges:** pairs within 400 km with at least 60 shared days. A link edge needs a same-day anomaly correlation of at least 0.6. A lead edge needs a one-day lagged correlation of at least 0.4 that beats the reverse direction by at least 0.1.
- **Algorithms:** `connectedComponents` and `labelPropagation` on link edges, `pageRank` on reversed lead edges, motif search `(a)-[e1]->(b); (b)-[e2]->(c)` for chains, and connected components again for pollution episodes (station-days above 50 µg/m³ within 200 km).

| Result | Value |
|---|---:|
| Link edges / lead edges | 17,607 / 8,844 |
| Components / communities | 27 / 35 |
| Largest component | 403 stations (Thailand, Laos, Malaysia) |
| Vietnam component | 7 stations |
| Two-step lead chains | 54,125 |
| Episodes | 304 |
| Largest episode | 27 Feb – 13 Apr 2025, 300 stations, Thailand, Laos and Vietnam, peak 297.0 µg/m³ |
| Run time | 197.4 s |

| Finding | Effect | Handling | Where |
|---|---|---|---|
| A chain of correlations can link distant stations | A component is not evidence of transport or causation | Report components as co-movement only; add wind data before any transport claim | This document and the report |
| 40 stations lead most neighbours by a day (median lead gap ≥ 0.2) | Likely local time labelled as UTC, which Silver does not catch | Flagged `suspected_time_shift` and removed from the lead graph; candidates for a timestamp rule | `src/graph/station_graph.py` |
| Few Vietnamese stations have 120 days in 2025 | Vietnam forms one small component | Treat Vietnam results as local; rerun when more 2026 history is available | This document |
