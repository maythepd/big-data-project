# Local Kubernetes streaming demo

One k3d node hosts Kafka (one KRaft broker), Spark Structured Streaming 3.5.9
(`local[2]` in one pod) and a standalone MongoDB 8.0.4. A WSL script feeds the Kafka console producer inside the broker pod.
Streamlit runs in WSL. Only the `latest` query is enabled. The demo uses a
synthetic OpenAQ-format reading and does not require an API key.

## Deployment scope

[k3d](https://k3d.io/stable/) runs the [K3s Kubernetes distribution](https://docs.k3s.io/)
inside Docker. Kubernetes manages pod replacement, service discovery and persistent claims.
The test uses one physical host. It measures recovery from a consumer restart while the
node and its volumes remain available.

| Execution environment | Components and responsibilities | Where to check |
|---|---|---|
| Kubernetes | Kafka broker, MongoDB, Services and persistent volume claims | [Service manifests](services.yaml) |
| Kubernetes | One Spark consumer pod with two local threads, the latest query and a checkpoint volume | [Consumer manifest](consumer.yaml) |
| WSL host | Synthetic input, Streamlit Live view, monitoring probes and browser checks | [Live check](smoke.py), [latency measurement](live_latency.py) |
| Separate experiments | Local historical Spark jobs, HDFS and the three-broker Compose stack | [Project architecture](../../README.md#deployment-and-data-flow) |

[Measured results and original logs](evidence/README.md) document the tests, their inputs
and their limits. The single-node setup cannot demonstrate physical node failover.

## First run

Use Linux x86-64, Docker, k3d 5.9.0, kubectl 1.34.5, Bash, curl, OpenSSL
and a Python environment with the dashboard dependencies from requirements.txt.
Run from the repository root. Reserve cluster name `openaq` and loopback port
6550. Start with Compose stopped on a small machine.

```bash
k8s/local/build.sh
k8s/local/cluster.sh
k8s/local/deploy.sh
python3 k8s/local/smoke.py
k8s/local/restart.sh
```

The build copies selected Python modules and four checksum-verified Kafka
dependencies into the Spark image. The cluster script stores its kubeconfig in
`$XDG_DATA_HOME/openaq-k3d` (default `~/.local/share/openaq-k3d`). Use
`kube.sh` to select this config, context and namespace without changing the
default context. The first run downloads K3s, helper and system images.

The smoke test sends a unique station through `air-quality-demo` (3 partitions,
replication factor 1), waits up to 135 seconds for Spark and checks the key,
event time and value in Mongo and the Live table via Streamlit AppTest.
Run the restart test on a quiet topic after one committed batch. It replaces
only the consumer pod, sends another reading and checks that query ID is stable,
batch number increases by one and total end offsets increase by one.

## Show Live and inspect the run

```bash
python3 k8s/local/smoke.py --live
```

Open [Live](http://127.0.0.1:18501/) and use Ctrl+C to close the
temporary tunnel. Only Live has data in this isolated database. For another
reading, run the smoke test in a second terminal. The query and page refresh
independently every minute.

```bash
k8s/local/kube.sh get nodes
k8s/local/kube.sh get pods,svc,pvc
k8s/local/kube.sh logs deploy/consumer --tail=30
k8s/local/kube.sh exec deploy/consumer -- tail -3 /state/progress.jsonl
docker stats --no-stream k3d-openaq-server-0
```

## Stop and resume

```bash
k3d cluster stop openaq
# Later
k8s/local/cluster.sh
k8s/local/kube.sh get pods
```

The three local-path volumes survive pod replacement. Deleting the cluster
can lose all demo data. Keep one consumer per checkpoint. Rebuild and redeploy
after source changes, then restart the consumer to pick up a reused image tag.
The Ready probe checks checkpoint metadata, which can persist across a restart.
Verify actual progress with the smoke test.

## Limits

The cluster uses internal ClusterIP services and separate Mongo Secrets.
Kafka and the internal Mongo connection use plaintext.
Do not expose these services publicly or use production credentials.
The local checkpoint URI is `file:///state/openaq/checkpoints/latest_readings`.
This run covers neither HDFS, Silver, Gold, archive and deadletter queries
nor distributed Spark executors, high availability or multi-node recovery.

## Run on 13 December 2026

[Input, Mongo query results, Live checks, checkpoints and node metrics](evidence/run.txt)
and [Live screenshot](evidence/live.png) were captured on WSL2 at UTC+7.
Both synthetic stations share coordinates, so the two table rows overlap on
the map. The lookup in `airquality.latest_readings` uses `station_id` and
`parameter`. Spark recorded one input row in each batch.

| Observation | First pod | Replacement pod |
|---|---|---|
| Station | openaq-demo-33370aad | openaq-demo-e805896d |
| PM2.5 (µg/m³) | 23.4 | 23.4 |
| Committed batch | 1 | 2 |
| End offsets for partitions 0, 1, 2 | 0, 1, 0 | 0, 2, 0 |
| Spark trigger duration (ms) | 2637 | 8631 |

The query ID was unchanged. Trigger duration excludes time waiting for the
next trigger and dashboard refresh. Two readings cannot establish latency
percentiles. The node used 1.984 GiB at the final snapshot, with 4.4 GiB
available in WSL. This is a point measurement on a small input.

## Live dashboard latency from ingestion to browser display

Run after the smoke test. Keep the topic quiet and the demo consumer at one
replica. The test adds 21 synthetic keys, restarts the demo consumer once and
keeps its checkpoint. Use the existing dashboard environment with the optional
Playwright dependency. The following WSL commands use a temporary package
directory and Playwright's Chromium cache.

```bash
deps=$(mktemp -d)
python3 -m pip install --target "$deps" playwright==1.48.0
PYTHONPATH="$deps" python3 -m playwright install chromium
PYTHONPATH="$deps" python3 k8s/local/live_latency.py "/tmp/openaq-live-latency-$(date +%s)"
```

Allow several minutes. A new output directory contains the inputs, committed
offsets, Spark progress, Mongo control document, per-station timestamps and
summary in `run.json`. The screenshot is taken after the fourth Live update.
Check for the final `late_only` entry and a successful process exit before
using a run. The test expects one Spark micro-batch per send. Concurrent
producers, a split batch or a changed Streamlit canvas can invalidate the test.

| Send | Input rows | Check on the control station |
|---|---:|---|
| 1 | 8 | Two identical 17.5 readings and an older 99.5 produce one 17.5 |
| 2 | 7 | Replay plus older 88.5 leaves the full document unchanged |
| 3 | 7 | Replace the consumer, then replay with older 77.5 and check again |
| 4 | 7 | A newer 27.5 wins over a replay of 17.5 |
| 5 | 1 | A four-hour-old 66.5 reaches the upsert alone and leaves 27.5 unchanged |

The first four sends each include five new PM2.5 stations. The control
station is excluded from latency percentiles. Each batch is checked against the
cumulative expected keys, values, units, coordinates, event and ingestion
times. Replays must preserve Mongo's `updated_at` as well. Spark selects the
maximum event time within a batch. Mongo's conditional update protects the
stored value across batches. This test uses identical duplicates and makes no
claim about conflicting readings with identical timestamps.

The Chromium observer records canvas text draw calls for the station, value
and event time on the same grid row. It does not force a page reload, clear
Streamlit's cache or change the one-minute trigger. Live reads at most 500
documents, caches for 30 s and refreshes every 60 s. The test opens Live
before ingestion and sends the next group after observing the preceding
refresh. Five samples share each cycle. Report the four cycles alongside the
20 observations. This small synchronized run cannot establish an SLA.

Times use UTC in the log and UTC+7 on the page. Source age is simulated.
The schema truncates ingestion time to seconds, adding up to one second of
uncertainty. Ingestion includes producer startup. Mongo time comes from
server-side `updated_at`. The Live endpoint is the last required cell draw,
which precedes physical display. Percentiles use nearest rank, positions
10 and 19 of 20. Spark trigger duration is tracked separately.

### Measured dashboard latency on 13 December 2026

[Raw evidence](evidence/live-latency/run.json) · [Live after four refreshes](evidence/live-latency/live.png)

The screenshot shows 23 station/parameter keys, including two from the initial
smoke tests. The latency test added 21. Chromium drew all 20 timed readings
with matching event times and values. The extra row is a control observation.

| Interval in seconds | p50 | p95 |
|---|---:|---:|
| Simulated source age | 2.000 | 4.000 |
| Ingestion to Mongo write | 36.232 | 36.464 |
| Mongo write to Live grid | 23.745 | 42.001 |
| Ingestion to Live grid | 59.244 | 60.157 |

The replacement pod processed the third send shortly after startup. Mongo
updated after 14.124 s and Live drew the rows another 42.001 s later.
The observed refresh cadence accounts for much of the delay. Each percentile
is calculated on its own interval. Adding component percentiles is invalid.

For a quick offline check of event-time ordering and separate keys for
stations and pollutants, run `python3 -m pytest -q tests/test_latest_readings.py`
in the project's Spark test environment.

## Monitoring consumer outages and recovery

Run `python3 k8s/local/monitor.py` in WSL. It polls every 10 s and emits JSON
on stdout and local alerts on stderr. A missing Ready consumer, probe failure
or latest heartbeat older than 125 s alerts. Idle progress counts as a
heartbeat. Use Ctrl+C to stop. No off-machine notifications are configured.

On a quiet demo run `python3 k8s/local/monitor.py --drill > /tmp/outage.jsonl`.
It requests zero consumers, waits for deletion, probes after 2 s, produces
one synthetic reading, checks its absence and requests one consumer in a
finally block. If the script is forcibly killed during the outage, recover
with `k8s/local/kube.sh scale deploy/consumer --replicas=1`.

[Correlated events](evidence/consumer-recovery.jsonl) from 13 December
2026, UTC+7, share a run identifier and query name. The final event includes
the Spark progress record, batch log and Mongo key.

| Observation | Local time |
|---|---|
| Old pod confirmed gone | 03:32:30.855 |
| Missing Ready consumer detected | 03:32:32.998 |
| Local alert emitted | 03:32:32.998 |
| Consumer requested again | 03:32:36.288 |
| Batch 8 and one matching Mongo document verified | 03:32:53.960 |

Detection took 2.14 s with the drill's explicit probe. Recovery verification
took 23.10 s from confirmed deletion. The cause was controlled scale-down.
This tests a pod outage. The heartbeat timeout is a separate alert path.

## MongoDB access control and data handling

See the [separate TLS, ACL, encrypted recovery and signed audit drill](../../docs/security-and-governance.md). Default services remain unchanged.

`deploy.sh` bootstraps two database users with the root Secret and checks
their roles on later deployments. The consumer receives the `stream-writer`
URI (readWrite on airquality). The dashboard receives the `live-reader` URI
(read on airquality) through a loopback tunnel. Run
`python3 k8s/local/access.py` after ingestion. The [access test](evidence/mongodb-access.json)
records the authenticated reader, a successful lookup and Mongo code 13 on
an update with a nonmatching filter. This is an application-level test log.
The local kubeconfig owner can still access Secrets. Role separation does
not restrict the cluster administrator. No database-wide audit service,
Kafka ACLs, internal TLS or at-rest encryption test is included.

These deployment tests use synthetic data. The three production HTTP producers use HTTPS.
The shared HTTP error handler logs error type and status without exception
text or query parameters. Before publishing real data, check the publisher
terms and attribution in [OpenAQ's terms](https://docs.openaq.org/about/terms).
Keep archived WAQI data out of shared extracts and credit both WAQI and the
originating EPA under [WAQI terms](https://aqicn.org/api/tos/).
Check the actual OpenWeather plan before distribution. Its
[monthly subscriptions](https://openweathermap.org/full-price) specify ODbL
and attribution. No live keys or source extracts were used here.

## Scaling Kafka validators on a single node

The validator and autoscaler are included in this repository. The benchmark used
revision `1e42961b407b526d4c9693b8e50801e77f87a12c`. To repeat that exact version,
set `FORECAST_DIR` to a checkout of that commit. The probe needs access to
kubelet statistics through the demo kubeconfig.

```bash
k8s/local/validator-build.sh
python3 k8s/local/scaling.py "/tmp/validator-$(date +%s).json" 120000
```

Each trial creates three named topics (six partitions each, RF1, 24 h data
retention) and an isolated consumer group. Topics remain for inspection.
The script removes its temporary deployments. One validator gets one CPU
limit and 384 MiB. Two validators double that budget. The probe produces
the same SHA-256-checked payload sequence on separate topics, checks consumer
offsets and verifies every output key, value and rejection reason.

| Rows | Replicas | Input to final commit (s) | Rows/s | Max sampled lag | Peak sampled validator RAM (MiB) |
|---:|---:|---:|---:|---:|---:|
| 30,000 | 1 | 9.221 | 3,253.6 | 22,000 | 43.3 |
| 30,000 | 2 | 4.651 | 6,449.8 | 13,398 | unavailable |
| 120,000 | 1 | 33.102 | 3,625.2 | 83,269 | 60.3 |
| 120,000 | 2 | 18.883 | 6,355.0 | 46,907 | 80.9 |

See [30k](evidence/validator-scaling-30k.json) and [120k](evidence/validator-scaling-120k.json). Kubelet
samples update asynchronously. On the long run, the latest nonzero CPU
counters observed were 31.53 CPU-seconds for one pod and 7.82 and 11.26
for two. The sample windows end at different times, so these counters
cannot establish CPU savings. The short two-pod trial finished before
a nonzero sample. Memory excludes Kafka, Spark and the producer.

Each larger trial delivered 114,000 valid and 6,000 rejected messages with
no observed duplicate or missing keys. Partitions split 3+3. After graceful
scale-in following the burst, the remaining member owned all six within
1.374 s of the request, including CLI overhead. The 1.75× throughput ratio
covers this validator workload on one node. It does not measure HTTP load
balancing, Spark scaling, abrupt in-flight failure or exactly-once delivery.

Both policies were evaluated on the same observations without changing
replicas during the burst. At 0.556 s in the two-pod run, lag 4,148 with
a 5,000 threshold suggested one replica. The rate of 10,576/s with a
3,000/s threshold suggested two after the cap. This compares recommendations.
The script does not install a Kubernetes autoscaler.

## Deployment rehearsal, encrypted restore and fallback

Run `k8s/local/rehearse.sh` after cluster setup with the dashboard Python
dependencies and `cryptography` installed. Use the main demo namespace for presentation.
The rehearsal makes a temporary source copy without the lake or .env, a
random namespace, fresh credentials and three new volumes. It reuses the
local cluster, Docker images, jar cache and Python environment. It checks
the initial reading, the negative access test, a second reading after a
consumer restart, then a compressed BSON backup protected with AES-256-GCM.
The drill rejects a modified authentication tag and a wrong key before it
restores into a different collection and compares all documents by ID and
both index definitions. The key exists only for this process. A retained
backup requires independent key storage and a separate recovery test.
Cleanup checks the owner label and UID, submits a UID-bound delete and
waits for the temporary namespace to disappear before removing its scripts.

During a rehearsal under `umask 077`, the original image preserved private
host file modes. The consumer failed with permission denied when UID 185
opened `consumer.py`. The build now normalises only the allowlisted source
and jar copies and tests readability as UID 185 before deployment. To
exercise this path, run `(umask 077 && k8s/local/rehearse.sh)`.

[Encrypted rehearsal log](evidence/encrypted-restore.txt) records the Git base,
the source copy digest and selected output. The run took 226 seconds
from start through verification including the image build and deployment.
The restore and comparison of two documents and two indexes took 0.0799 s.
Namespace cleanup completed afterward. This small local drill does not
measure recovery time for the full database or a host failure.

[Earlier rehearsal log](evidence/restore-baseline.txt) includes the Git base and the SHA-256 digest
of the file checksum listing for the local copy, including uncommitted work.
The run took 121 seconds. Restoring and checking two documents and two indexes
took 0.1123 seconds. The archive was temporary. This measures a collection
round trip on one host. It provides no recovery guarantee for a lost disk.

For a short live presentation, run the smoke test, open Live, then run
`k8s/local/restart.sh` in another terminal. Show the unchanged query ID
and advanced offsets. For a fallback, close Live and stop the cluster with
`k3d cluster stop openaq`. Use `bash scripts/stack.sh serving` with the
existing Compose Mongo data and `streamlit run src/dashboard/app.py` for
a read-only walkthrough. Compose uses separate data and checkpoints.
If no database is available, present the captured Live dashboard screenshot and logs.
