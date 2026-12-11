# Spark and Kafka scaling

How Gold build time changes with cores, memory and month size, and how Kafka throughput and
Spark reads change with the number of partitions. All runs are on one laptop: Intel Core Ultra 5
125H (4 performance cores with hyper-threading, 8 efficiency cores and 2 low-power cores, so 18
logical CPUs), 7.7 GB of RAM, WSL.

## Gold by cores and memory

One month (2026-10: 62.5 M Silver rows, 33.3 M station-hours) built with `build_gold.py`. The
output went to a separate folder and was checked against the production run: the counts matched
in all 7 runs. Seconds are the build step, without JVM start. Two runs at 6 cores / 3 GB
differed by 3 %.

| Cores / driver memory | Seconds | Speed-up vs 2 cores | CPU seconds | Spill to disk | GC share |
|---|---|---|---|---|---|
| 2 / 3 GB | 586 | 1.00 | 1,077 | 1.4 GB | 1.3 % |
| 4 / 3 GB | 435 | 1.35 | 1,536 | 1.4 GB | 1.7 % |
| 6 / 3 GB (2 runs) | 459 / 445 | 1.28 / 1.32 | 2,138 / 2,122 | 2.4 GB | 2.5 % |
| 8 / 3 GB | 457 | 1.28 | 2,955 | 2.4 GB | 4.1 % |
| 6 / 2 GB | 435 | 1.35 | 2,064 | 2.9 GB | 3.6 % |
| 6 / 4 GB | 403 | 1.46 | 1,956 | 1.2 GB | 2.2 % |

**Month size.** Over the 73 months of the 2020-11 → 2026-11 Gold build (6 cores), a month costs
about 199 s plus 2.8 s per million Silver rows (5 M to 305 M rows a month). The fit explains only
half of the variance (R² 0.51), and 4 months were more than twice as slow as the fit, for reasons
outside the job (laptop sleep, swap).

## Kafka by partitions

Three brokers, replication 3, `min.insync.replicas` 2, `acks=all`, the same settings as the live
topic. Kafka's own perf tools sent and read 2 M records of 300 B.

| Partitions | Producer msg/s | Producer MB/s | Latency avg / p99 | One consumer msg/s |
|---|---|---|---|---|
| 3 | 67,326 | 19.3 | 1,500 / 3,717 ms | 624,805 |
| 6 | 111,489 | 31.9 | 889 / 1,745 ms | 695,169 |
| 12 | 125,620 | 35.9 | 694 / 1,056 ms | 467,946 |

**Spark reading the topic** (`src/bench/kafka_read_bench.py`): the same 991,722 replayed OpenAQ
messages (2026-10, 36 h, PM2.5 and PM10) in a 3- and a 12-partition topic. Spark parses them and
averages per station and hour, with the stream job's code. Every run got the same 471,570
station-hours. Seconds are the median of the warm passes.

| Topic | 2 cores | 4 cores | 8 cores |
|---|---|---|---|
| 3 partitions (3 read tasks) | 24.0 s | 13.0 s | 11.8 s |
| 12 partitions (12 read tasks) | 21.6 s | 11.5 s | 8.9 s |
| 3 partitions, `minPartitions=12` | | | 8.7 s |

## Findings

| Finding | Effect | Handling | Where |
|---|---|---|---|
| Gold stops getting faster after 4 cores. The same work takes 2.7 times more CPU seconds at 8 cores than at 2, and GC stays at 1–4 % | Threads beyond the 4 performance cores share a core or land on slower cores. The limit is the CPU type, not memory | Run Gold at 4 cores and 3 GB on this machine (435 s, against 445–459 s at 6 cores); the other cores stay free for MongoDB or Kafka. Real scale-out needs executors on separate machines | `rebuild_late_months.py` `SPARK["gold"]` (was 6 cores / 2.5 GB); cluster: package A |
| More cores share the same memory, so each task spills more: 1.4 → 2.4 GB to disk from 4 to 6 cores | Spill costs time | Give about 0.7 GB per core (3 GB at 4 cores, 4 GB at 6 cores). 6 cores at 4 GB spill the least and are the fastest run (403 s) | runner `--driver-memory` |
| 2 GB is enough for one Gold month at 6 cores | No out-of-memory failure; 2 GB is not slower than 3 GB | 2 GB is the floor for one month; it leaves room for Kafka or MongoDB next to the job | runners |
| The Kafka producer gains 1.66× from 3 to 6 partitions and only 13 % more from 6 to 12 | Each partition is its own batch, so more partitions put more batches in flight at once. After 6, the shared disk and CPU limit them | Keep 3 partitions on the live `air-quality` topic: the producers send at most about 1,300 messages per cycle (223 OpenWeather stations), far below 67 k msg/s. Use 6 if ingestion gets near that rate | `docker-compose.yml` `kafka-init` |
| One consumer reads 12 partitions slower than 3 (468 k vs 625 k msg/s) | Partitions only help when several consumers or tasks read in parallel | Choose the partition count from the number of parallel readers, not as large as possible | — |
| Spark makes one read task per Kafka partition. With 3 partitions, going from 4 to 8 cores barely helps (13.0 → 11.8 s) | A catch-up after an outage is limited by the partition count | `minPartitions` set to the number of cores splits each partition: 8.7 s, the same as a 12-partition topic, without changing the topic | `stream_windows.py --min-partitions` (default off: the live load is small) |
| The Python replay producer sends about 6,900 msg/s, 10 times less than Kafka accepts | A load test with one Python producer measures the producer, not Kafka | Use `kafka-producer-perf-test` or several replay processes to load Kafka | `scripts/experiments/velocity.sh` |

## How to run

```bash
# outside the repo, like the other runners; both resume after a stop
setsid -f nohup bash ~/openaq_lake/logs/run_gold_scaling.sh >> ~/openaq_lake/logs/gold_scaling.out 2>&1 < /dev/null
setsid -f nohup bash ~/openaq_lake/logs/run_kafka_partitions.sh >> ~/openaq_lake/logs/kafka_partitions.out 2>&1 < /dev/null
python src/bench/scaling_report.py    # -> LAKE/reports/scaling_bench/summary.json
```

MongoDB was stopped during the runs (about 5.9 GB free at the start). The lowest free memory was
1.8 GB during the Gold runs and 2.5 GB during the Kafka part. Event logs are in `LAKE/_bench/spark-events/<run>/`. `tests/test_scaling_report.py`
(4 tests) covers the event-log totals, the run names, the size fit and the perf-tool output.
