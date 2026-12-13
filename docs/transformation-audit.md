# Data transformation checks

These read-only checks cover three different questions. A small Spark run tests the transformation logic and captures physical plans. An independent calculation checks one real station against published Gold. A two-column scan measures how often a missing or non-finite value was published as valid across Silver.

## Reproduce

Run from the repository root in an environment with PySpark 3.5, Java, PyArrow, pandas and the project dependencies. The Spark experiment uses local[2], UTC, two shuffle partitions and AQE off so the plan is easier to inspect. Choose a new output directory. Keep the raw event log local because Spark can include host paths and configuration.

```bash
python -m src.bench.transformation_audit /tmp/air-quality-check
```

For the historical checks, use the lake snapshot through November 2026. The optional May 2013 case adds two actions to the synthetic run. The full scan reads every Silver file. The checks return a nonzero exit code on failed invariants. Run with normal Python assertions enabled.

```bash
LAKE="$HOME/openaq_lake"
python -m src.bench.transformation_audit /tmp/air-quality-history --lake "$LAKE"
python -m src.bench.check_station_trace "$LAKE"
python -m src.bench.check_silver_values "$LAKE/silver/measurements"
```

## Silver v1.3 pilot · 13 December 2026

Run the [pilot script](../scripts/experiments/silver_v13_pilot.sh) from the project root with the November snapshot, PySpark 3.5.5, Java, and project dependencies. The destination must be new and outside the source. Keep Spark event logs local. Python assertions must be enabled.

```bash
bash scripts/experiments/silver_v13_pilot.sh "$HOME/openaq_lake" "$HOME/openaq-v13-test"
```

### Decisions and downstream effects

| Input | Silver decision | Downstream effect |
|---|---|---|
| Same numeric sensor and UTC timestamp, same observation | Collapse copies and retain dup_count | One observation |
| Different quality or source priority | Prefer a row without hard faults, then a present value, then the earliest historical source block | Preserve the existing quality preference |
| Equally preferred usable rows disagree on location, normalized parameter, unit, value or coordinates | Mark the key invalid with duplicate_conflict, set value to NULL and preserve every candidate in silver/conflicts/job=YYYY-MM | Zero usable readings from that key |
| Null or blank, malformed numeric text, NaN or infinity | R15 flags value_missing, value_not_numeric or value_nonfinite, keeps value_raw and sets value to NULL | R14 cannot upgrade the row. Gold rejects it even when reading older incorrectly labelled data |

R13 uses exact equality after normalization. Ranking uses a stable representative for audit fields only. The minimum and maximum structs over the top-ranked usable candidates identify disagreement without collecting a whole group into an array. The representative's value_raw is never a concentration for analysis. Evidence rows are a separate audit copy and are excluded from reconciliation totals. Missing keys still go to quarantine. R15 runs before R13 so a malformed copy cannot defeat a usable one.

The stream writer keeps raw records and offsets. Offsets distinguish deliveries and do not decide which concentration is correct. Same-batch ties keep the candidates. When usable records disagree across batches, the conflicting incoming record is quarantined and blocked_keys invalidates the earlier key on the next Gold read. Earlier commits stay immutable. Replaying a committed batch requires the same fingerprint. An existing invalid key stays invalid until replay. Historical batch rows still take precedence over stream copies. Recompute already materialized Gold and AQI windows after late conflicts. The live latest_readings display is a separate query and does not apply this historical reconciliation.

### Results on the isolated copy

[Machine-readable checks](silver-v13-results.json) include the source counts, key-level comparisons and Spark measurements. Silver reconciled 42,171 inputs to 41,220 rows, 951 duplicate copies removed and zero quarantined rows. There were no duplicate output keys.

| Case | Observed result |
|---|---|
| Boston, May 2013, sensor 391022 | Matched all 971 raw candidates including multiplicity, positions and source blocks. Reversing input changed zero representatives. All 20 keys are invalid and Gold went from 20 to zero station-hours. CH₄ is outside the AQI inputs. |
| Hanoi, October 2026, site 4946812 | Matched 41,200 Silver rows, 3,490 station-hours, 698 hourly AQI rows, 155 station-days and 31 daily AQI rows by key. Compared every data field except run and version identifiers with 1e-12 relative and absolute tolerances for floats. |
| Source coverage | OpenAQ alone supplied 3,484 station-hours. The other six came from OpenWeather under the short-gap rule. Comparing identical source coverage removed the discrepancy. |
| R15 and failure handling | The real pilot had no malformed values. Injected numeric errors stayed invalid. A separate one-row Gold file containing NaN made the validator exit unsuccessfully before AQI. |
| Serving | 4,374 documents survived BSON encoding and decoding. Four pipeline stages, two monthly summaries and six parameter/status groups passed offline checks. |

### Scope and migration

The [risk scan](../src/bench/scan_duplicate_risk.py) reads dup_count from 528 published Silver files. Across 3,225,456,640 rows, 798,737,771 keys in 152 months represent multiple inputs (1,597,969,700 candidates). This is an upper bound on groups to inspect under the old key representation. Identical copies and lower-ranked entries count too. A count cannot identify a conflict. The largest month was August 2019 with 18,121,619 repeated keys.

The pilot starts at compacted Near-Silver and reuses location and unit dimensions. Gold uses the station crosswalk, October secondary sources and published hourly context for the last two September days and first November day. Only October is recomputed for Hanoi. R14 is limited to the supplied sensor-months. The independent PM2.5 calculation deliberately omits incomplete context. The stream tests use Kafka-shaped records and actual Spark file commits. BSON checks exercise the serving converters offline. No live broker, cluster, database, dashboard or forecast was migrated.

The [12-month R13 measurement](r13-impact.md) found 61 conflicts among 77,145,659 repeated keys, all in methane readings. The subsequent [full historical audit](silver-history.md) found 638 conflicts including five AQI inputs outside the sample.

For a release, retain the old snapshot. Replay to a new lake with the same dimensions, sources and time coverage. Include R14 context, neighboring hours for source gaps and surrounding days for AQI. Check input counts, conflict evidence, uniqueness, Gold counts by origin and AQI differences by pollutant. Regenerate the affected serving collections, quality summaries and any dependent features only after approval. Switch the stream root and checkpoint together, retaining the previous pair for rollback. A v1.2 baseline cannot seed an incremental v1.3 rebuild.

## What changes at each stage?

The synthetic Near-Silver input contains 48 records. The existing Silver rules kept 45 observations, quarantined one missing sensor key and removed two duplicate copies. The samples below are independent probes. The AQI window uses a separate 23-hour input with a known missing hour.

| Input | Operation | Observed result |
|---|---|---|
| Temperature 86 labelled c, sensor correction relabel_f | Broadcast correction then convert to Celsius | 30 °C, suspect but permitted for aggregation |
| Same key, −999 and 17 | R13 ranks a measurement without hard flags first | 17, dup_count 2 |
| 25 equal hourly readings spanning 24 h | R14 flatline window | All 25 classified suspect and excluded from Gold |
| 12 readings at 20 from one sensor and one at 40 from another | Compare pooled mean to sensor mean then station mean | 21.53846 vs 30. The faster sensor would otherwise have 12 times the weight. |
| Sensor means 10, 10 and 40 | Round to six decimals, take distinct means and average | 20 vs 25. Two independent sensors can agree by chance, so this policy can remove a legitimate vote. |
| Labels 16:00, 17:00 and 18:00 UTC on 1 October in UTC+7 | Convert to local time, subtract one hour before choosing the reporting day | October 1, 1 and 2. Local midnight closes the previous day. |
| Values 1 through 24, missing hour 10 (value 11) | Time-based window with actual ages | Hour 11 NowCast 11.003908, PM sub-indices VN 22 and US 55. The 24 h mean first becomes available at hour 18. |

The R14 sample isolates the flatline rule. The full batch job also reads adjacent months. See [stream windows](stream-windows-and-state.md) for the separate stateful experiment.

## Physical plan and actions

Filter, projection and unit arithmetic run within partitions. The Silver plan broadcasts small lookup tables, repartitions by sensor and sorts rows for the ranking window. The station plan shows two shuffle exchanges around partial and final aggregations, first by sensor-hour and then by station-hour. The AQI plan includes Exchange → Sort → Window for the time ranges, HashAggregate for the pivot and ArrowEvalPython for the vectorised index calculation. A sort can be local. The exchange identifies the redistribution boundary.

Each named collect() is an action on a bounded sample. The experiment caches Silver and its temporal flags between actions. The formatted plans include cached lineage, so use completed stages in the event log to count work actually executed. BroadcastExchange distributes a small table separately from shuffle traffic. Metrics are totals for each action, including its supporting jobs. Tiny inputs illustrate the movement of data and cannot establish a production speedup.

### Measured action costs, Spark 3.5.5, 13 December 2026

| Action | Stages | Tasks | Shuffle read (bytes) | Shuffle written (bytes) |
|---|---:|---:|---:|---:|
| silver | 5 | 10 | 1,821 | 1,821 |
| quarantine | 1 | 2 | 0 | 0 |
| reversed | 5 | 10 | 506 | 506 |
| temporal | 3 | 6 | 548 | 548 |
| pooled | 2 | 4 | 272 | 272 |
| station | 5 | 10 | 1,861 | 1,861 |
| boundary | 1 | 2 | 0 | 0 |
| aqi | 5 | 16 | 3,475 | 3,475 |
| ch4_forward | 5 | 10 | 58,864 | 58,864 |
| ch4_reverse | 5 | 10 | 59,031 | 59,031 |
| Total | 37 | 80 | 126,378 | 126,378 |

Reusing a named numeric sensor key for partitioning and ranking reduced the same v1.3 replay from 56 stages and 118 tasks to 37 stages and 80 tasks. Shuffle fell from 662,865 to 126,378 bytes in each direction. The comparison is between two implementations of v1.3. The earlier v1.2 experiment used 32,745 bytes in each direction and omitted conflict handling. No tasks failed. Memory and disk spill were both zero. The pooled action runs on two sites and the station action includes the other probes and metadata joins. Their byte counts do not isolate the cost of either averaging method. For larger-scale timings, see [CBO and AQI](spark-custom-aggregation-and-cbo.md) and [Gold scaling](spark-and-kafka-scaling.md).

## Published checks

For PM2.5 at Hanoi station 4946812 in October 2026, all 8,286 timestamps, sensor IDs, units and numeric values matched between Near-Silver and Silver. All observations were valid and came from a single sensor. All 698 hourly counts matched Gold and the maximum mean difference was 4.55 × 10⁻⁷ µg/m³ after rounding. Of 687 populated hours with October-only window context, 685 had sufficient recent observations and two correctly lacked a NowCast. Maximum absolute NowCast error was below 3 × 10⁻¹⁴. Across the 30 local days from October 2 through 31, all counts, means and validity flags matched. Of these, 28 met the 18-hour minimum. October 1 needs September context.

At 11:00 UTC on October 1, the hourly PM2.5 mean was 12.941667, the 12-hour NowCast was 19.073263 and the independently calculated PM2.5 sub-indices were 38 (VN) and 69 (US). The stored overall values were 39 (PM10) and 69 (PM2.5). These overall values are checked against the snapshot, not independently recomputed for all pollutants.

## Baseline findings before v1.3

**Malformed values.** The string 12,5 with a null parsed value retained status valid. The isolated sensor-hour did not reach Gold because its usable count was zero. The historical scan found 24,049,801 nulls and zero non-null non-finite values across 3,225,456,640 rows in 528 files. Zero rows marked valid contained either defect. This scan cannot detect a wrong number that parses successfully. The [fault injection](fault-injection.md) regression now requires invalid status.

**Conflicting observations.** The v1.2 implementation sorted by hard-error status, presence of a value and source block. When all three tie, input order could change the winning observation. The synthetic pair gave 41 in one order and 59 in reverse. A reproducible arbitrary winner would still discard information. Preserve evidence of distinct positions and values before deciding whether a sensor needs a different key or quarantine.

**Historical replay.** May 2013 methane sensor 391022 at location 61494 in Boston had 971 input rows across 20 timestamps. Each timestamp contained several values in one source block. Replaying the observed file order matched all 20 published Silver values. Reversing it changed all 20 selections. On May 1, 56 rows represented 56 coordinate pairs. The selected concentration changed from 0.320647415 to 0.482939674 ppm. The stored hourly CH₄ means agree with the original selections to six decimals. This finding concerns one sensor-month. CH₄ is outside the six AQI inputs in this project.
