# Demo guide: the project step by step, and how to demo it

Part 1 explains the project in the order the data flows through it: at each step, the problem we
met, how we solved it and what it achieved. Parts 2 and 3 are run books for the live demo, on one
machine and on several machines. Part 4 is the 3-minute talk track, and Part 5 lists the problems
we hit while setting up the demo.

Numbers come from the team report and the topic docs in this folder (indexed in
[README.md](README.md)).

---

## Part 1. The project, step by step

**Goal.** Air pollution in Vietnam, above all PM2.5 in the northern dry season, is a recurring
public-health problem, but its data is scattered: a global historical archive on AWS S3 and three
live APIs, each with its own format and meaning. We combine them into one cleaned, versioned and
auditable data lake. From it we serve historical analytics, a live map refreshed every minute,
and a 1–24 h AQI forecast with an early warning above AQI 150. The dashboard is in Vietnamese and
offers both the Vietnamese AQI (QĐ 1459) and the US EPA AQI.

**Architecture.** Lambda: a batch layer for the history, a speed layer for the live feeds, and a
serving layer for both. The data passes through medallion layers:
Bronze → Near-Silver → Silver → Gold → MongoDB.

```
HISTORY (batch)
OpenAQ S3 archive ─► Bronze (raw files) ─► validate ─► compact ─► Near-Silver Parquet ─► HDFS
LIVE (streaming)                                                                          │
OpenAQ / WAQI / OpenWeather ─► producers ─► Kafka (3 brokers) ─► Spark Structured Streaming
                                                                   ├─► HDFS stream archive ─┤
                                                                   └─► MongoDB latest_readings
                                                Silver (rules R01–R14) ◄──────────────────────┘
                                                   └─► Gold (station × hour/day, AQI) ─► MongoDB ─► dashboard
                                                                                     └─► forecast + early warning
```

### Step 1. Download the history

- **Problem.** The OpenAQ archive is tens of millions of small gzip CSV files, one per location and
  day. One machine's bandwidth is too slow, downloads can be corrupt, and the files come in three
  header layouts.
- **Solution.** A manifest of the archive, published only after a complete scan. 32 download
  threads with 5 attempts per file and a size check. The manifest is split into 30 shards, run in
  parallel on free Kaggle sessions. Every file is decompressed in full and its header checked
  before anything processes it.
- **Tools.** S3, Kaggle notebooks, Python.

### Step 2. Turn tiny files into a lake

- **Problem.** In HDFS, every tiny file costs NameNode memory and task overhead.
- **Solution.** The compressed files are concatenated into chunks of about 256 MB, which needs no
  recompression. Spark turns them into Near-Silver Parquet partitioned by year and month, stored
  in an HDFS cluster of 1 NameNode and 4 DataNodes with 3 copies of every block.
- **Tools.** HDFS 3.4.3, Spark 3.5.9, Parquet.

### Step 3. Live ingestion

- **Problem.** The three APIs mean different things. A WAQI PM2.5 value of 57 is AQI 57, not
  57 µg/m³, and OpenWeather is model output, about 1.9× OpenAQ. The APIs have rate limits
  (60 requests per minute). A dead API with a 30 s timeout costs about 112 minutes per cycle for
  223 OpenWeather stations, longer than the 1-hour polling interval.
- **Solution.**
  - Producers keep the raw values (schema v2), and units are converted later in one shared rule
    module.
  - Messages are keyed by station, so each station's readings stay in order.
  - A write counts only after Kafka confirms it (`acks=all`).
  - Each producer has a rate limiter and a circuit breaker. The breaker opens after 5 outages,
    then retries after 60 s, doubling the wait up to 30 minutes.
  - Kafka has 3 brokers in KRaft mode, 3 copies of every message, and accepts a write only once
    at least 2 brokers hold it.
- **Result.** A down cycle takes 150 s instead of about 112 minutes. A producer keeps working
  while one broker is down.
- **Tools.** Kafka 3.9.0, Python producers.

### Step 4. Streaming

- **Problem.** Every part delivers at least once: producers resend up to a day after a restart.
  Readings arrive out of order and hours late. Kafka keeps messages only 7 days. If one sink
  fails, it must not stop the others.
- **Solution.**
  - One Spark Structured Streaming application runs separate queries, each with its own
    checkpoint on HDFS.
  - The archive removes duplicates within a 25-hour watermark.
  - The `latest_readings` collection accepts a reading only if it is newer than the one stored.
  - The streaming Silver writes each batch to a staging folder and publishes it with one rename.
  - Unusable records go to a dead-letter store with their reason.
  - A gap longer than Kafka's retention makes the query fail on start instead of silently
    skipping data.
- **Result.** 606,080 messages at 3,000 msg/s, through two consumer kills, a broker outage and a
  DataNode outage: every message arrived, none twice. The result is exactly-once, built from
  at-least-once parts.
- **Tools.** Spark Structured Streaming, HDFS checkpoints, MongoDB.

### Step 5. Cleaning (Silver, rules R01–R14)

- **Problem.**
  - Placeholders stand in for missing values: −999 in 7.9 M rows, 9999 in 3.9 M.
  - Units are mislabelled: 630 of 661 sensors labelled "CO in ppb" actually report ppm, and
    10,841 of 19,458 labelled °C actually report °F.
  - About 20 % of the archive rows are duplicates.
  - Some sensors stayed stuck at 400–1,450 µg/m³ for months.
- **Solution.**
  - One rule module, shared by batch and stream, converts units per sensor from a small broadcast
    table.
  - Bad rows are flagged or quarantined, never silently dropped.
  - Every month is reconciled: input rows = kept + quarantined + duplicates.
- **Result.** 4,024,753,644 rows in, 3,225,456,640 kept, 65,075 quarantined and 799,231,929
  duplicates removed. The accounting is exact.

### Step 6. Four billion rows on a laptop

- **Problem.** Spark runs in local mode on a 7.7 GB laptop, so driver memory limits the whole job.
  Window rules over a sensor's month ran out of memory. A month stored as 2 files used only 2–4
  of 16 cores, and badly ordered joins were slow.
- **Solution.**
  - We measured the memory floor (3 GB) and capped the rule tasks at 500,000 rows.
  - Partitions are sized from Parquet row counts, not Spark's defaults.
  - The cost-based optimizer gets column statistics, and reused data is persisted once.
- **Result.**
  - The badly ordered join fell from 5.76 s to 1.35 s.
  - Hourly AQI fell from 290.7 s to 164.0 s.
  - Gold stops getting faster after 4 cores (435 s at 4 cores, 445–459 s at 6), which leaves
    cores free for Kafka and MongoDB.

### Step 7. Gold, AQI and sensor quality control

- **Problem.** Sources measure different things, and some stations are wrong without breaking any
  single-row rule.
- **Solution.**
  - Gold aggregates station × hour and station × day, and computes US EPA and Vietnamese AQI and
    NowCast.
  - Sources are ranked OpenAQ > WAQI > OpenWeather. A day counts only with 18 of 24 hours.
  - Sensor quality control compares each station with its neighbours and quarantines suspicious
    periods.
- **Result.** 630 suspicious periods at 305 stations (0.02 % of station-days) were quarantined. In
  2025 this moved the standard deviation of daily PM2.5 in the United States from 19.1 to 7.7.

### Step 8. Late data

- **Problem.** A day's archive file appears 71 hours after the day ends (median), and the latest
  one 54.7 days late. One listing missed 4,751 files because OpenAQ was still exporting.
  Published months become incomplete.
- **Solution.** List the archive again, compare it with the previous listing, and rebuild only the
  affected months. Every rebuild creates a new lake version, which can be rolled back.
- **Result.** 3 late months rebuilt in 3.2 hours, against about 15 hours for a full rebuild.

### Step 9. Serving and dashboard

- **Problem.** MongoDB reached 8.2 GB. The global hourly collection was 80 % of it and went back to
  2006, although no page read the old months.
- **Solution.**
  - Hot/cold storage: MongoDB keeps the last 12 Gold months, and older ones are read from Gold.
  - Indexes match the query shapes.
  - A compressed backup is taken, and a restore drill proves it works.
- **Result.** The database fell to 3.2 GiB, and one station's week loads in 16–23 ms. The restore
  drill recovered 13 of 13 collections. The Streamlit dashboard has 8 pages.

### Step 10. Forecast and early warning

- **Problem.** People need warning before a bad-air day, not after.
- **Solution.** A 1–24 h AQI forecast per station with Spark MLlib, compared against XGBoost, an
  LSTM and a persistence baseline.
- **Result.** On December 2025, the early warning flagged all 70 episodes with Vietnamese
  AQI > 150, with a median lead time of 24 h.

### Step 11. Proving it works: fault injection, tests, CI

- **Problem.** On real data the truth is unknown, so the recall of the rules can't be measured.
  Failures like a crash in the middle of moving files are hard to reproduce.
- **Solution.**
  - 18 labelled fault types injected into January 2025 (33 M rows), with recall measured per
    fault.
  - Named failpoints that crash a job at a chosen step.
  - 100 test functions in 15 modules, run by GitHub Actions on every push.

### Step 12. Scaling and machine failure with Kubernetes

- **Problem.** On Docker Compose nothing scales the consumers automatically, and if the host
  machine dies, everything dies with it. Our own autoscaler, using lag alone, scaled in while the
  load was still running, and the lag came back.
- **Solution** (folder `k8s/`):
  - Kafka runs through the Strimzi operator, with one broker per machine.
  - The stream validator is a Deployment scaled by KEDA on Kafka lag plus CPU. CPU stands in for
    message rate: 800m per replica is about 4,000 msg/s.
  - A replica on a dead machine moves to another machine after 10 s.
- **Result** (rehearsal on 3 minikube nodes, 150 Locust users, one node stopped under load):
  - The node turned NotReady after 16 s, and its validator ran elsewhere 10 s later.
  - Locust: 20,691 requests, 0 failures.
  - Kafka: 1,589,475 messages in = 1,587,487 valid + 1,988 dead-letter, lag 0.

### Which tool solves which problem

| Tool | Problem it solves |
|---|---|
| HDFS (RF 3) | A lake larger than one disk's safety: survive losing a DataNode |
| Kafka (3 brokers, RF 3, min.insync 2) | Live feeds must not lose acknowledged readings when a broker dies |
| Spark batch | 4 billion rows, beyond single-process tools |
| Spark Structured Streaming + checkpoints | Continuous ingestion with exactly-once effects |
| Parquet (month partitions, zstd/snappy) | Tiny files, slow scans, rebuilding only what changed |
| MongoDB (hot/cold) | Fast dashboard queries without paying for unread history |
| Circuit breaker, rate limiter | Dead or rate-limited APIs stalling the producers |
| Lake versions, staging + rename | Late data and half-written months |
| Fault injection, failpoints, CI | Proving the rules and recovery work, with counts |
| Spark MLlib (vs XGBoost, LSTM) | Day-ahead early warning |
| Kubernetes (Strimzi, KEDA) | Automatic scaling and surviving the loss of a whole machine |

---

## Part 2. Demo on one machine

There are two options, which can be shown together. Don't run them at the same time: stop
minikube (`minikube stop`) before the Compose demo, since both need several GB of memory.

### Option A. Kubernetes on minikube (3 minutes)

minikube runs 3 "machines" as containers on one computer. It's the rehearsal of the
multi-machine demo, with the same files and the same script.

**Needs:** Docker Desktop with at least 8 GB of memory (Settings → Resources), plus `minikube`,
`kubectl` and `helm`. On Windows:

```powershell
winget install -e --id Kubernetes.minikube
winget install -e --id Helm.Helm
```

`kubectl` comes with Docker Desktop. Open a new terminal afterwards so the new PATH applies.

**One-time setup** (about 10 minutes, from the repo root, in Git Bash):

```bash
minikube start --driver=docker --nodes=3 --cpus=4 --memory=4g --disk-size=30g \
  --addons=metrics-server --addons=storage-provisioner-rancher \
  --extra-config=controller-manager.node-monitor-grace-period=20s
kubectl create namespace openaq
helm install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 0.45.1 \
  -n openaq --set watchNamespaces="{openaq}" --wait
helm repo add kedacore https://kedacore.github.io/charts
helm install keda kedacore/keda -n keda --create-namespace --wait
docker build -f docker/k8s/Dockerfile -t openaq-app:dev .
minikube image load openaq-app:dev
kubectl apply -k k8s/
kubectl -n openaq wait kafka/openaq --for=condition=Ready --timeout=600s
```

**Before presenting** (the cluster is kept between `minikube stop` and `minikube start`):

```bash
minikube start                      # if it was stopped; about 1 minute
kubectl get nodes                   # 3 nodes Ready
kubectl -n openaq get pods          # 3 openaq-dual-* brokers 1/1 Running, validator Running
```

Wait until all 3 brokers are `1/1`. If a node was stopped in an earlier run, start it first with
`minikube node start minikube-m03`.

**Run:**

```bash
k8s/demo.sh                         # press Enter at each step; about 3 minutes
```

The script stops one worker node with `minikube node stop`, which stands in for unplugging a
machine, and starts it again at the end. Optionally, show Locust's live charts in a browser:
`kubectl -n openaq port-forward svc/locust 8089`, then http://localhost:8089.

**After:** `minikube stop` frees the memory.

### Option B. The full fault-tolerance demo on Docker Compose (about 10 minutes, ~6 GB)

This one shows more kinds of fault: bad data, brokers, the Spark consumer and HDFS. It uses the
Compose stack.

```bash
scripts/experiments/demo.sh         # streaming faults, Locust at http://localhost:8089
scripts/experiments/demo_batch.sh   # batch faults, Spark only, ~3 GB
```

| Step | Fault | What the audience sees | What handles it |
|---|---|---|---|
| 1 | none, 20 users | requests rise, 0 failures | |
| 2 | 60 s of bad data, 10 kinds | each kind lands in quarantine, a flag or the dead-letter store | Silver rules, quarantine, dead-letter |
| 3 | broker `kafka2` down | writes go on, a latency blip | 3 copies, min.insync 2 |
| 4 | broker `kafka3` down too | Kafka **refuses** writes: nothing accepted unsafely | `acks=all` + min.insync 2 |
| 5 | both brokers back | failures stop | |
| 6 | `kill -9` the consumer, restart it | lag grows, then drains | checkpoints on HDFS |
| 7 | DataNode `datanode2` down, then back | the consumer keeps writing | HDFS 3 copies |

Batch demo: a crash in the middle of a Silver rebuild leaves the month empty, and rerunning the
same run restores all 930,617 rows. An out-of-memory error disappears with smaller tasks. A bad
rebuild is caught by the quality gate and rolled back with Delta `RESTORE`.

Details: [fault-tolerance-report.md](fault-tolerance-report.md), section "Live demo".

---

## Part 3. Demo on several machines (k3s)

minikube cannot span machines; k3s can, and runs the same `k8s/` files unchanged. **This setup has
not been run on real machines yet**: rehearse it fully at least a day before, and record a backup
video of the minikube run.

**Roles:**

- **Machine 1, server:** runs the Kubernetes control plane, and the presenter types the demo
  commands here. **Never unplug it.**
- **Machines 2 and 3, agents:** one of them is unplugged during the demo.

**Each machine needs:** Linux (native, or WSL2 Ubuntu on Windows 11), about 2 GB of free memory and
5 GB of disk. All machines must be on the same network and able to reach each other.

### Step 1. Network

Put the 3 machines on one network that lets laptops talk to each other. A phone hotspot or a small
router works; school or office Wi-Fi often blocks this ("client isolation"). Note each machine's
IP address (`ip -4 addr` on Linux, `ipconfig` on Windows) and check with `ping` in both directions.

### Step 2. Windows machines only: WSL2 set up for k3s

1. In `C:\Users\<you>\.wslconfig`:
   ```
   [wsl2]
   networkingMode=mirrored
   ```
   Mirrored networking gives WSL the Windows machine's own IP, so the other machines can reach it.
2. In Ubuntu, `/etc/wsl.conf` (k3s runs as a systemd service):
   ```
   [boot]
   systemd=true
   ```
3. In PowerShell as administrator, let inbound traffic reach WSL, then restart it:
   ```powershell
   Set-NetFirewallHyperVVMSetting -Name '{40E0AC32-46A5-438A-A0B2-2B479E8F2E90}' -DefaultInboundAction Allow
   wsl --shutdown
   ```

The ports used between machines are 6443/TCP (API), 10250/TCP (kubelet) and 8472/UDP (pod network).

### Step 3. Install the server (machine 1)

```bash
curl -sfL https://get.k3s.io | sh -s - \
  --node-ip <machine-1-ip> \
  --write-kubeconfig-mode 644 \
  --kube-controller-manager-arg=node-monitor-grace-period=20s
sudo cat /var/lib/rancher/k3s/server/node-token        # copy this token
```

`--node-ip` pins the LAN address when a machine has several networks.
`node-monitor-grace-period=20s` marks a dead machine NotReady after about 20 s instead of 40 s,
which matters in a 3-minute demo.

### Step 4. Join the agents (machines 2 and 3)

```bash
curl -sfL https://get.k3s.io | K3S_URL=https://<machine-1-ip>:6443 K3S_TOKEN=<token> \
  sh -s - --node-ip <this-machine-ip>
```

Check on machine 1: `kubectl get nodes -o wide` lists 3 nodes, all `Ready`.

### Step 5. Copy the image to every machine

k3s doesn't use Docker's images, and there's no registry, so the image is copied as a file. On any
machine with Docker and the repo:

```bash
docker build -f docker/k8s/Dockerfile -t openaq-app:dev .
docker save openaq-app:dev -o openaq-app.tar
```

Copy `openaq-app.tar` to all 3 machines (USB stick or `scp`), then on each:

```bash
sudo k3s ctr images import openaq-app.tar
```

This keeps the image private; nothing is published.

### Step 6. Operators and the pipeline (machine 1)

Install Helm (https://helm.sh/docs/intro/install/), clone the repo, then:

```bash
export KUBECONFIG=/etc/rancher/k3s/k3s.yaml
kubectl create namespace openaq
helm install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator --version 0.45.1 \
  -n openaq --set watchNamespaces="{openaq}" --wait
helm repo add kedacore https://kedacore.github.io/charts
helm install keda kedacore/keda -n keda --create-namespace --wait
kubectl apply -k k8s/
kubectl -n openaq wait kafka/openaq --for=condition=Ready --timeout=600s
kubectl -n openaq get pods -o wide       # one openaq-dual-* broker on each machine
```

k3s already has the `local-path` storage class that `k8s/kafka.yaml` asks for.

### Step 7. Rehearse, then present

```bash
NODE=<machine-2-or-3-node-name> k8s/demo.sh
```

At step 3 the script prints "Unplug <node> now": pull that machine's network cable, turn off its
Wi-Fi, or close its lid. After the demo, reconnect it. Its Kafka broker rejoins and copies what it
missed from the other two.

**Checklist for the day:**

- All 3 machines charged or plugged in, with sleep turned off.
- `kubectl get nodes` shows 3 nodes Ready, and all 3 brokers are `1/1`.
- The minikube backup video is ready.

---

## Part 4. The 3-minute talk track

| Time | Screen | What to say |
|---|---|---|
| 0:00 | Step 1: nodes, one broker per machine | "Our live pipeline runs on 3 machines. Kafka keeps 3 copies of every reading, one per machine, and accepts a write only when 2 machines have it." |
| 0:30 | Step 2: Locust load, KEDA scaling | "150 simulated sensor fleets and a broken feed send about 7,800 readings per second. The validator checks each message against its contract and sends bad ones to a dead-letter topic. When the backlog passes 20,000 messages per replica, KEDA adds replicas, spread over the machines. We scale on CPU too: on lag alone, the replicas scaled in while the load was still running and the backlog came back." |
| 1:30 | Step 3: one machine fails | "Now a machine dies. After about 20 s Kubernetes marks it NotReady and starts its validators on the other machines. Kafka still has 2 of 3 brokers, exactly the minimum for a safe write, so the sensors see no errors." |
| 2:30 | Step 4: the count | "Locust: 0 failures. Every message that went in is either valid or in the dead-letter topic, and the backlog is 0: nothing lost. Losing a second machine would make Kafka refuse writes rather than accept them unsafely; the Compose demo shows that case." |

---

## Part 5. Problems we hit while setting up, and the fixes

| Symptom | Cause | Fix (already in `k8s/`) |
|---|---|---|
| Kafka pods crash: `AccessDeniedException: /var/lib/kafka/data-0` | minikube's default storage creates folders the Kafka user cannot write on a multi-node cluster | `storage-provisioner-rancher` addon, `class: local-path` |
| Strimzi's entity operator stays `Pending`, so no topics are created | the broker anti-affinity matched the operator's labels too | anti-affinity selects `strimzi.io/component-type: kafka` only |
| KEDA: `lookup openaq-kafka-bootstrap: no such host` | KEDA runs in its own namespace | full name `openaq-kafka-bootstrap.openaq.svc` |
| Every `kubectl apply` resets the validator to 1 replica | the Deployment set `replicas: 1` | no `replicas:`; the HPA owns the count |
| The demo's final count fails with `no route to host` | it ran Kafka tools in the broker on the dead node, whose pod still reads Running | the script picks a broker off the failed node |
| `Authorization error ... nodes/proxy` just after a node restart | the restarted node is still settling | wait until all brokers are `1/1` before starting the demo |
| Validator restarts a few times at first start | Kafka isn't ready yet; Kubernetes restarts it until it is | none needed: that's the self-healing |
