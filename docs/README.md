# Documentation

One file per topic, grouped by the parts of the project guideline.

## Spark batch processing

| File | Topic |
|---|---|
| [late-data-and-versioning.md](late-data-and-versioning.md) | Late-arriving archive data: incremental rebuild of the months it touches, lake versions, rollback |
| [sensor-quality-control.md](sensor-quality-control.md) | Sensor quality control on Gold: neighbour comparison, stuck-sensor periods, quarantine layer |
| [spark-custom-aggregation-and-cbo.md](spark-custom-aggregation-and-cbo.md) | Pandas UDAFs against built-in aggregations; cost-based optimizer and join reordering |
| [statistics-and-time-series.md](statistics-and-time-series.md) | PM2.5 per country: Summarizer, Correlation, seasons, trend tests, exceedance, autocorrelation |
| [forecasting.md](forecasting.md) | AQI forecast (1–24 h) and early warning: Spark MLlib, compared with XGBoost and an LSTM |

## Streaming and ingestion

| File | Topic |
|---|---|
| [stream-windows-and-state.md](stream-windows-and-state.md) | Event-time windows, watermarks, output modes, per-sensor state |
| [ci-and-circuit-breaker.md](ci-and-circuit-breaker.md) | CI for the test suite; circuit breaker on the producers, measured against the live APIs |

## Reliability

| File | Topic |
|---|---|
| [fault-tolerance-report.md](fault-tolerance-report.md) | Fault tolerance results |
| [fault-injection.md](fault-injection.md) | Data faults injected into Near-Silver, and the rules that catch them |
| [bigdata-experiments.md](bigdata-experiments.md) | Load, failures, memory, reruns and schema changes |
| [demo-guide.md](demo-guide.md) | The project step by step (problem, solution, result) and the live demo on one or several machines |
| [../k8s/README.md](../k8s/README.md) | Kubernetes: Kafka through Strimzi, the validator scaled by KEDA, surviving the loss of a machine |

## Operations

| File | Topic |
|---|---|
| [cost-resources-compliance.md](cost-resources-compliance.md) | Cost, resource planning, hot/cold storage in MongoDB, data licences |
| [spark-and-kafka-scaling.md](spark-and-kafka-scaling.md) | Gold build time by cores, memory and month size; Kafka throughput and Spark reads by partition count |
