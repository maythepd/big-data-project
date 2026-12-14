# One local sort for the Silver writer

An isolated trial on the release-candidate Silver writer (R13 and R15). It asks whether the partitioned Parquet write can reuse the sort that orders rows by sensor and time. [Plan and task metrics](silver-sort-comparison.json).

## Problem

The writer sorted each partition by sensor and UTC time, then collected a metric that counts R13 conflict candidates. Spark then added a second local sort by year and month, because `partitionBy("year", "month")` requires that prefix. The second sort spilled to disk and did not keep the sensor and time order inside each file.

```python
# before
out = out.sortWithinPartitions("sensors_id", "datetime_utc")
out = out.observe(audit, metric)
out.write.partitionBy("year", "month").parquet(path)

# after
out = out.observe(audit, metric)
out = out.sortWithinPartitions("year", "month", "sensors_id", "datetime_utc")
out.write.partitionBy("year", "month").parquet(path)
```

The three sorts used for R13 ranking and the window functions are unchanged. The measurement branch goes from 5 physical sorts to 4.

## Setup

- Input: October 2021, 18,603,520 rows plus 9,187 rows whose timestamps need repair.
- Spark 3.5.5, `local[2]`, 1,536 MiB driver, 3 GiB memory limit for the job, 96 shuffle partitions.
- One run per variant on the same 16 GB host, with the Kubernetes cluster stopped in both runs.

## Results

| Measure | Before | After | Change |
|---|---:|---:|---:|
| Sorts in the final write stage | 2 | 1 | −1 |
| Final stage, including file writes | 62.41 s | 55.33 s | −11.3% |
| Disk spill, final stage | 565.84 MiB | 257.25 MiB | −54.5% |
| Disk spill, whole measurement branch | 1,099.03 MiB | 787.54 MiB | −28.3% |
| Shuffle write, measurement branch | 777.90 MiB | 777.90 MiB | 0% |
| October part of the job | 309.4 s | 308.5 s | −0.9 s |
| Complete Silver job, including JVM start-up | 325 s | 330 s | +1.5% |

- **Output is identical.** All 9,938,172 output rows match by key on every column except `build_run_id`. A November 2015 sample also matched its 22 conflict candidates.
- **Order inside files.** Counting adjacent pairs whose (sensor, time) key decreases within a file: 4,847,636 before, 0 after.
- **No end-to-end speed-up.** The write stage saved 7.08 s, but another stage rose from 103.8 to 112.3 s and the null-timestamp part from 7.3 to 10.1 s.

## What Spark does inside

Both variants sort on composite keys, so `SortExec` cannot use radix sort, which needs a single eligible key. `UnsafeInMemorySorter` uses TimSort in memory. After a spill, `UnsafeExternalSorter` merges the sorted runs with a priority queue (a k-way merge). The trial changes the number of sort passes and the key order, not the algorithm.

## Decision

| Finding | Effect | Handling | Where |
|---|---|---|---|
| One sort halves the final-stage spill and keeps files ordered | Less disk traffic; Parquet row-group statistics per sensor stay tight | Keep as a candidate change for the Silver writer | `src/silver/build_silver.py`, write step |
| One run per variant, job time +1.5% | A speed-up is not established | Repeat on larger months with conflicts before adopting it | This document, before changing the writer on this branch |
