# R13 and R15 across the published history · 13 December 2026

> The measurements below predate [RC2](silver-stability.md). Recheck raw IDs, location references and temporal flags before promoting any result.

[Totals and affected months](silver-history-summary.json) · [Monthly reconciliation](silver-history-months.csv) · [AQI trace](silver-history-aqi.json) · [Run script](../scripts/experiments/audit_silver_history.sh)

The isolated audit found **638 ambiguous sensor timestamps** across 57 UTC months, 29 sensors and 17 locations. They represent 393,344 candidate records. The denominator is 798,737,771 repeated keys in 152 months, giving 0.799 conflicts per million repeated keys. All findings fall between March 2013 and October 2019. The 12 previously sampled months reproduced the earlier results exactly.

| Parameter | Ambiguous keys | Previously usable for Gold |
|---|---:|---:|
| CH₄ | 623 | 623 |
| NO₂ | 3 | 3 |
| NO | 3 | 3 |
| PM2.5 | 2 | 2 |
| Black carbon | 2 | 2 |
| CO₂ | 2 | 2 |
| UFP | 1 | 1 |
| um025 | 1 | 1 |
| NOx | 1 | 0 |
| **Total** | **638** | **637** |

Each of the 637 usable keys was the only reading for its station, pollutant and hour. Removing these keys would eliminate 637 station-pollutant-hour rows with other inputs held fixed. The NOx observation was already excluded. No additional historical records were rejected by R15.

## Direct AQI effect

The [12-month sample](r13-impact.md) only found CH₄ conflicts. Five AQI inputs in other months map to three distinct station-hours, all outside Vietnam. Each station had only one hour of AQI inputs across the inspected month and boundary context. No other input remained to calculate the index at that hour or propagate a change through a later rolling window.

| UTC hour | Station | Inputs removed | Published US AQI |
|---|---|---|---:|
| 2017-12-22 07:00 | Bay Area mobile analysis (61484) | NO₂ | 1 |
| 2018-03-31 06:00 | Houston mobile analysis (61509) | NO₂, PM2.5 | 0 |
| 2019-10-31 23:00 | London mobile analysis (61488) | NO₂, PM2.5 | 2 |

The three hourly rows would disappear. Their VN AQI fields were null. The three daily records already had null indices because each had just one hour of data. Their removal would eliminate no valid daily index. No Vietnam AQI input was directly affected.

## Release decision

Keep the published snapshot in place. Use the 57 months as the starting set for a shadow rebuild. Recompute R14 with 168 hours of context, source fallback with six hours, and AQI with two days before and one after. Include affected neighbors in the comparison. Validate the rebuilt tables and serving summaries before promotion. The current version guard requires a consistent baseline, so a selective rollout would require explicit version management. The impact scan alone cannot certify a complete v1.3 baseline.

## Coverage and checks

The audit reads all 183 UTC month partitions available between November 2006 and November 2026 plus the separate timestamp repair partition. There are gaps in the archive. The two sets of ordinary and repaired inputs follow the batch job's partitioning.

| Reconciliation | Rows |
|---|---:|
| Regular timestamp partitions | 4,023,662,419 |
| Timestamp repair partition | 1,091,225 |
| All Near-Silver inputs | 4,024,753,644 |
| Existing quarantine | 65,075 |
| Duplicate copies collapsed by the published job | 799,231,929 |
| Published Silver measurements | 3,225,456,640 |

### Gold built from this Silver

Every Gold table has the same 183 populated months, November 2006 to September 2026. Row counts come from the Parquet footers, so no Spark job is needed.

| Gold table | Files | Rows |
|---|---:|---:|
| station_hourly | 551 | 1,702,539,533 |
| station_hourly_aqi | 262 | 523,451,298 |
| station_daily | 187 | 87,007,474 |
| station_daily_aqi | 183 | 26,577,879 |

```bash
python -c "import glob, pyarrow.parquet as pq; t='station_hourly'; \
print(sum(pq.ParquetFile(f).metadata.num_rows for f in glob.glob(f'$HOME/openaq_lake/gold/{t}/year=*/month=*/*.parquet')))"
```

These counts describe the published baseline, Silver v1.2 and Gold v1.1. The R13 and R15 rebuild will change them; compare by month and key before replacing these tables.

### R15

The Arrow scan reads both original text and the parsed value for every input. Only ordinary decimal or scientific notation matching a subset of the production grammar and parsed values with magnitude below 1e290 bypass the second pass. At that magnitude the configured unit conversions cannot overflow. Spark evaluates the remaining rows with the production rules and compares their raw fields and reasons to published quarantine with multiplicity preserved.

All 65,075 exceptions already belonged to the multiline_split_record quarantine. No additional historical reading required a new R15 flag. This result covers numeric syntax, missing values and finiteness. A plausible but incorrect number can still pass these checks.

### R13

A separate baseline check confirmed canonical numeric sensor IDs and that the sum of published dup_count equals the number of regular inputs in each month. A month with one input per published key has no repeat candidates. For other months the screen compares sensor and UTC timestamp across files, sorting when adjacent runs do not reconcile to published key counts. Every group of three or more inputs and every pair with the same source block goes to Spark. Two rows from distinct blocks cannot tie after historical source priority is applied. The 7,243,370 regular candidates and 1,026,150 rows with repaired timestamps were evaluated using the Silver v1.3 ranking rules and reference dimensions.

The comparison joins conflicts to published Silver including R14 status, then to Gold by station, pollutant and hour. It checks the number of lost observations against n_readings. This is a direct removal analysis. Changes to neighboring temporal flags, replacement by another source, alternative representatives in equivalent duplicate groups and downstream model behavior require a separate replay. The audit excludes live Kafka and makes no changes to published data.

## Reproduce

Use the frozen November 2026 snapshot and the project environment with Spark 3.5.5, Java and Python assertions enabled. From the project root, choose a new directory outside the lake.

```bash
bash scripts/experiments/audit_silver_history.sh "$HOME/openaq_lake" "$HOME/openaq-history-audit"
```

The script runs the checks sequentially to bound memory. The recorded experiment also ran independent scans concurrently. Keep intermediate Parquet files local. The shared summary and monthly CSV contain only aggregate counts.
