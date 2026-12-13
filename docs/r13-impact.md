# R13 conflict measurement · 13 December 2026

See the [full historical audit](silver-history.md) for the subsequent 183-month results.

The comparison uses the published v1.2 snapshot through November 2026 and the v1.3 batch rules. [Aggregate evidence](r13-impact.json) and [two-station replay](transformation-audit.md) cover different scopes.

## Selection and interpretation

The 12 UTC months are a deliberate stress sample. May 2013 is the known Boston control. October 2014 and May 2016 cover early records. January 2018, August 2019 and January 2021 cover heavy duplication. August 2019 has the highest number of repeated keys in the snapshot. November and December 2022 and January 2023 include unusually many groups with three or more inputs. June 2024, May 2025 and October 2026 check more recent, low-duplication partitions, including the demo month.

The sample covers 9.66% of all 798,737,771 published repeated keys. The observed rate is 0.79 conflicts per million repeated keys. It is descriptive. The months were selected deliberately and the sample includes a known failure. Extrapolating the rate to the remaining months would be unreliable.

## Direct impact

327,335,052 regular inputs plus 106,173 inputs represented by repaired timestamp keys reconcile to 250,217,026 published keys. The screen passed 699,610 regular inputs plus the repaired job to Spark. The 61 conflicts contain 1,372 candidates. All 61 previously fed Gold, each as the sole usable observation in a separate CH₄ station-hour. Removing them leaves those hours without readings. None belongs to an AQI input parameter. Of the 61 keys, 41 were outside the original Boston pilot.

| Month | Published keys | Repeated keys | Conflicts | Candidates on conflicts | Gold hours losing all readings |
|---|---:|---:|---:|---:|---:|
| 2013-05 | 20 | 20 | 20 | 971 | 20 |
| 2014-10 | 545 | 544 | 30 | 277 | 30 |
| 2016-05 | 2,851,218 | 2,710,653 | 11 | 124 | 11 |
| 2018-01 | 9,953,514 | 9,233,190 | 0 | 0 | 0 |
| 2019-08 | 19,446,853 | 18,121,619 | 0 | 0 | 0 |
| 2021-01 | 15,036,064 | 11,557,189 | 0 | 0 | 0 |
| 2022-11 | 17,304,503 | 12,373,734 | 0 | 0 | 0 |
| 2022-12 | 21,598,094 | 14,988,632 | 0 | 0 | 0 |
| 2023-01 | 16,892,939 | 8,159,864 | 0 | 0 | 0 |
| 2024-06 | 36,914,629 | 207 | 0 | 0 | 0 |
| 2025-05 | 47,726,854 | 7 | 0 | 0 | 0 |
| 2026-10 | 62,491,793 | 0 | 0 | 0 | 0 |
| Total | 250,217,026 | 77,145,659 | 61 | 1,372 | 61 |

## Method

1. Scan every regular Near-Silver row in each selected month. Normalize the numeric sensor ID and use UTC seconds after a lossless Arrow cast. Sort the packed key across all files and row groups. Reject unsupported timestamps or IDs. Count distinct and repeated keys and reconcile both counts against published Silver.
2. A singleton cannot have a tie. With exactly two different source blocks, the historical block ordering always breaks a quality tie. Retain every same-block pair and all groups of three or more records, including lower-ranked rows. No values are compared in this screening step.
3. Read the separate timestamp repair job, apply the actual repair expression, select the same UTC months and verify disjoint keys. Run the retained inputs through the production Spark Silver rules, location references and unit overrides. Reconcile the sum of output dup_count with screened inputs plus the repaired input counts in published Silver.
4. Require every conflicting key to be invalid with a null value. Join these keys to published Silver, check multiplicities and evaluate Gold eligibility using the historical status including R14. Match eligible losses to actual station-hours and compare with n_readings. The direct effect assumes other inputs remain fixed.

This measures R13 only. It does not measure R15 on all raw records, indirect shifts in temporal flags, fallback substitutions, streaming conflicts, or distributions in unselected months. No full rebuild or migration was performed.

## Reproduction

Use a fresh directory outside the lake, Spark 3.5.5, Java and the project Python dependencies with assertions enabled. Run sequentially from the repository root. The first command stages only possible ties. The second writes the replay and aggregate JSON. The source lake is read-only throughout.

```bash
source_lake="$HOME/openaq_lake"
out="$HOME/r13-measurement"
months=(2013-05 2014-10 2016-05 2018-01 2019-08 2021-01 2022-11 2022-12 2023-01 2024-06 2025-05 2026-10)
python3 -m src.bench.r13_months "$source_lake" "$out" "${months[@]}"
export LAKE_DIR="$out" SPARK_LOCAL_IP=127.0.0.1 TZ=Asia/Bangkok
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1300m --conf spark.sql.shuffle.partitions=4 --conf spark.ui.enabled=false pyspark-shell'
python3 -m src.bench.r13_impact "$source_lake" "$out" "${months[@]}"
```
