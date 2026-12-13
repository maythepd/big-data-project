# Kubernetes deployment results

The streaming demo ran on one local Kubernetes node. A synthetic OpenAQ-format event
passed through Kafka, Spark Structured Streaming and MongoDB before appearing in the
host Streamlit dashboard. [Deployment instructions](../README.md) describe how to repeat each test.

| Question | Observed result | Evidence |
|---|---|---|
| Did a reading reach the dashboard? | The Live table showed station, value and time after ingestion. | [Smoke test](run.txt) and [Live capture](live.png) |
| How long did the browser take to show readings? | The 95th percentile was 60.157 seconds across 20 timed readings. The test includes dashboard refresh time. | [Measurements](live-latency/run.json) and [browser capture](live-latency/live.png) |
| Did the consumer recover? | The active probe detected the controlled outage after 2.14 seconds. Recovery was verified after 23.10 seconds. | [Correlated consumer events](consumer-recovery.jsonl) |
| Can a dashboard user write? | MongoDB allowed a read and refused an update with code 13. | [Reader access check](mongodb-access.json) |
| Which security controls were tested separately? | A temporary namespace exercised TLS, Kafka permissions, MongoDB roles, payload encryption and authenticated restore. The receipt covers 15 events. | [Signed audit](signed-security-audit.json) and [verification guide](../../../docs/security-and-governance.md) |
| What changed with two validator pods? | For 120,000 messages, throughput rose from 3,625.2 to 6,355.0 messages per second. Each trial used six Kafka partitions. | [30,000 messages](validator-scaling-30k.json) and [120,000 messages](validator-scaling-120k.json) |
| Did the restore preserve records and indexes? | The encrypted rehearsal rejected a wrong key and a modified tag, then restored two documents and two index definitions. | [Initial rehearsal](restore-baseline.txt) and [encrypted restore](encrypted-restore.txt) |

Original run identifiers, station keys and signed resource names are retained in the
recordings so readers can correlate events and verify the signature. They do not identify
deployment stages. The validator trial measures one workload on one node. It provides no
evidence of automatic cluster scaling or recovery from loss of the physical host.
