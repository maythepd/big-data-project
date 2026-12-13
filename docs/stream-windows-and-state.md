# Stream windows, output modes and state

The production consumer (`src/streaming/consumer.py`) writes append-only Parquet and uses a
watermark only for deduplication. This adds a second stream job, `src/streaming/stream_windows.py`.
It reads a replay topic and runs three queries:

| Query | Spark feature | Output |
|---|---|---|
| `hourly` | `window("1 hour")` on event time + watermark, `outputMode("update")` | MongoDB `stream_hourly`: mean, min, max and count per station, parameter and hour |
| `ranking` | aggregation over the whole stream, `outputMode("complete")` | MongoDB `stream_ranking`: top 10 stations per parameter by mean |
| `flags` | `applyInPandasWithState` with an event-time timeout | Parquet: R14 flatline and spike flags, computed per sensor as readings arrive |

Each query is checked against what was sent, using the replay manifest
(`src/chaos/reconcile_windows.py`).

## Summary

- **No on-time reading is lost, and no window gets extra readings.** This holds at every
  watermark tested.
- **Window means match.** Every complete window has the batch mean, to within 6e-14.
- **The watermark decides how much late data is kept.** Messages 3 h late are dropped with a
  30 min or 2 h watermark and kept with 4 h. The cost is 2.5× more state than with 30 min, and
  windows that are final 4 h later.
- **`update` versus `complete`.** `update` wrote 226 k changed rows over the run. `complete`
  re-emitted the whole table every batch: 435 k rows for only 4,538 keys.
- **Ranking is exact:** 4,538 of 4,538 station-parameter keys, with equal counts and means.
- **R14 on the stream finds 98.7 % of the batch flatline flags on the same input.** The
  differences come from late messages that the watermark dropped, and from where runs are split.

## Input

`src/chaos/replay.py` sends the slice to Kafka. Two new options select the data:
`--parameters pm25,pm10` and `--location-share 0.3`, a seeded sample of locations.

| | |
|---|---|
| Slice | 2026-10-10 00:00 to 2026-10-12 00:00 UTC (48 h), PM2.5 and PM10, 30 % of locations |
| Messages | 389,284 (all acknowledged by Kafka); 4,538 station-parameter pairs |
| Late | 5 % (19,489 messages) sent 3 h of event time after their turn |
| Disorder | event times shuffled within 30 min |
| Stream | `local[2]`, driver 2 GB, 4,000 Kafka records per micro-batch (about 99 batches), one Kafka source per query |

The replay manifest lists every message with its lateness. The checks compare the stream output
with what was actually sent, not with an estimate.

## Hourly windows: `update` mode and the watermark

One replay topic was read three times, with a different watermark each time.

| Watermark | Readings dropped as late | Windows missing entirely | On-time readings lost | Windows updated more than once | Largest state | Run |
|---|---:|---:|---:|---:|---:|---:|
| 30 min | 19,037 | 7,464 | 0 | 25,688 | 8,385 rows, 3.7 MB | 640 s |
| 2 h | 9,370 | 1,470 | 0 | 25,999 | 13,076 rows, 5.8 MB | 630 s |
| 4 h | 0 | 0 | 0 | 26,415 | 20,773 rows, 6.3 MB | 700 s |

- **Only late messages are dropped.** For every window, the stream count lies between the
  window's on-time count and its total count.
- **A window is updated more than once** when its readings arrive in several micro-batches, out of
  order or late. Each update is an upsert of the same MongoDB document, so retries are
  harmless; the document keeps the list of batches that changed it.
- **How Spark counts the dropped rows.** With a 2 h watermark, `numRowsDroppedByWatermark` was
  7,756 although 9,370 readings were missing. Spark aggregates within the batch first and then
  drops the partial rows, so the metric counts groups, not messages.
- **Windows versus state.** A windowed aggregation drops a row only when its *window* has
  closed. The state query below drops every row whose event time is below the watermark, so it
  dropped more: 18,203.

## Ranking: `complete` mode

- **What it computes.** It keeps a running count and mean per station and parameter, with no
  watermark. Each batch, the whole table goes to `foreachBatch`, which writes the top 10 per
  parameter to MongoDB.
- **Result.** It is exact: 4,538 keys, 0 count differences, mean difference ≤ 2.3e-13.
- **The price.** The sink re-emits the full table every batch: 434,625 rows over 98 batches for
  4,538 keys. The state cannot shrink, because without a watermark Spark cannot know that a key
  is finished.
- **When to use it.** `complete` fits small result tables such as a leaderboard. Hourly windows
  need `update` or `append`.

## R14 with state: `applyInPandasWithState`

- **The functions.** `src/streaming/stateful_flags.py` holds the per-sensor state. It applies the
  batch thresholds from `config/silver_rules_v1_3.yaml` to readings as they arrive.
- **Flatline.**
  - The state keeps the current run of equal values: its value, start, last reading and count.
  - When the run passes the batch thresholds (24 h and 6 readings, 6 h for negative values), the
    run is reported as `open` with its start, and again each batch it grows.
  - When the value changes, the run is reported as `close`.
- **Spike.**
  - The state keeps the readings of the current hour and the medians of the 3 hours before it.
  - When the hour ends, each reading is compared with the hour median, and the hour median with
    the median of the previous hours.
  - The batch rule also looks 3 h *ahead*. A stream cannot do that without waiting.
- **Timeout.** A sensor silent for 3 h of event time is closed and its state removed (event-time
  timeout).
- **State size.** At most 4,367 sensor states, 2.4 MB.

Comparison on the same 389,284 readings, against the batch rule
(`rules.flatline_kind`, `rules.spike_kind`) run on exactly the replayed readings:

| Flag | Both | Stream only | Batch only |
|---|---:|---:|---:|
| flatline | 3,680 | 98 | 49 |
| spike | 1 | 0 | 3 |

- **The 98 stream-only rows** are on 3 sensors that had late messages. In the batch, a late
  reading with a different value splits the run. The stream dropped it as late, so the run looks
  unbroken.
- **Of the 49 batch-only rows** (8 sensors), 18 are on sensors with late messages. The other 31
  were not traced row by row. Two causes are likely:
  - the stream closes a run after 3 h of silence, while the batch rule ignores gaps;
  - a reading that arrives behind the sensor's newest reading is skipped.
- **Against Silver.** Silver's own flags (R14 with ±168 h of context) mark 1,356 more rows. Those
  runs started before the replayed slice, so a stream that began at the slice cannot see them.

## How to run

The stack is Kafka only (3 brokers, 256 MB heap). MongoDB is used for the two sinks. Paths are
`file://`: the job does not use HDFS.

```bash
python src/chaos/replay.py --run-id c_replay_2026_10 --topic replay-c_replay_2026_10 --month 2026-10 \
    --start 2026-10-10T00:00:00 --hours 48 --parameters pm25,pm10 --location-share 0.3 \
    --late-share 0.05 --late-hours 3 --disorder-minutes 30
spark-submit --master local[2] --driver-memory 2g \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5 src/streaming/stream_windows.py \
    --run-id c_wm2h_2026_10 --topic replay-c_replay_2026_10 --watermark "2 hours" --max-offsets 4000
python src/chaos/reconcile_windows.py --run-id c_wm2h_2026_10 --replay-run c_replay_2026_10
# -> LAKE/reports/<run>/windows.json
```

- **Draining.** With `--idle-stop 60`, the job stops after 60 s with no Kafka offsets left. Spark
  3.5 does not update `lastProgress` on idle triggers, so the job checks the offsets that remain
  behind.
- **Catching up a backlog.** Spark makes one read task per Kafka partition. `--min-partitions`
  splits them (Kafka option `minPartitions`); set it to the core count. On a 3-partition topic at
  8 cores this read the same messages in 8.7 s instead of 11.8 s
  ([spark-and-kafka-scaling.md](spark-and-kafka-scaling.md)). The flags query sorts each
  micro-batch by event time, so the split does not change its result.
- **Replay memory.** `replay.py` now reads Silver file by file in batches. A Silver file is one
  row group of about 9 M rows without time statistics, so a dataset scan decoded whole files: a
  6 h slice took 5.4 GB. It now takes 0.3 GB, and the 48 h slice 0.9 GB.

## Files

| File | Role |
|---|---|
| `src/streaming/stream_windows.py` (new) | the three queries and their sinks |
| `src/streaming/stateful_flags.py` (new) | per-sensor R14 state for `applyInPandasWithState` |
| `src/chaos/reconcile_windows.py` (new) | checks a run against the replay manifest and against batch R14 |
| `src/chaos/replay.py` (changed) | `--parameters`, `--location-share`; reads Silver in batches |
| `tests/test_stream_windows.py` (new) | 6 tests: windows, ranking, flatline across batches against the batch rule, spike, timeout, microsecond timestamps |

## Limits

- **One machine, `local[2]`.** The timings are this laptop's.
- **The flags start empty.** The stream state starts with the replay, so runs that began earlier
  are not seen. A production job would keep its state across restarts through its checkpoint.
- **Spike flags are one-sided.** They use only the 3 hours before, not the 3 after.
