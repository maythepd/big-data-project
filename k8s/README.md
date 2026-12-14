# Kubernetes deployment (autoscaling and machine failure)

The stream validator's autoscaling experiment (`docs/fault-tolerance-report.md`, "Autoscaling") on
Kubernetes instead of Docker Compose, on 3 nodes:

| Compose (single host) | Kubernetes |
|---|---|
| `docker-compose.yml`: 3 Kafka brokers, KRaft, RF 3, `min.insync.replicas` 2 | `kafka.yaml`: the same cluster through the Strimzi operator, one broker per node (pod anti-affinity), a PodDisruptionBudget, a 5 GiB local volume per broker |
| `docker-compose.autoscale.yml` + `src/streaming/autoscaler.py` (`docker compose up --scale`) | `validator.yaml`: a Deployment scaled by KEDA's Kafka scaler, same rule (20,000 messages of lag per replica, 1 to 6 replicas, 60 s before scaling in) |
| `restart: unless-stopped` | the Deployment replaces a dead replica on a healthy node after 10 s |
| `docker-compose.loadtest.yml` | `locust.yaml`: Locust in the cluster, writing to the validator's input topic |

The code is unchanged: the validator and Locust find Kafka through `KAFKA_BOOTSTRAP_SERVERS`.
The image (`docker/k8s/Dockerfile`) has the code built in, since a node has no copy of the repo.

Spark, HDFS and MongoDB stay on Docker Compose.

## Rehearsal on one machine (minikube)

minikube runs the 3 "machines" as containers on one host: 3 × 4 CPUs and 4 GB limits, about 5 GB in use.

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
minikube image load openaq-app:dev        # onto every node
kubectl apply -k k8s/
kubectl -n openaq wait kafka/openaq --for=condition=Ready --timeout=600s
k8s/demo.sh
```

`node-monitor-grace-period=20s` marks a stopped node NotReady after about 20 s instead of 40 s.
`storage-provisioner-rancher` is the local-path provisioner: minikube's default `standard` class
creates volumes the Kafka user cannot write to on a multi-node cluster.

Locust's web UI: `kubectl -n openaq port-forward svc/locust 8089`, then http://localhost:8089.

## The demo on several machines (k3s)

minikube cannot span machines. k3s can, and these manifests run on it unchanged (its default
storage class is also `local-path`). Every machine needs Linux (on Windows: WSL2 Ubuntu with
`networkingMode=mirrored` in `.wslconfig`), about 2 GB free, and the same network, with ports
6443/TCP, 10250/TCP and 8472/UDP open between them.

```bash
# machine 1 (server): do not unplug this one during the demo, it runs the control plane
curl -sfL https://get.k3s.io | sh -s - --kube-controller-manager-arg=node-monitor-grace-period=20s
sudo cat /var/lib/rancher/k3s/server/node-token
# machines 2 and 3
curl -sfL https://get.k3s.io | K3S_URL=https://<server-ip>:6443 K3S_TOKEN=<token> sh -
```

Install Strimzi and KEDA as above. Push the image to a registry every node can pull from and set
`image:` in `validator.yaml` and `locust.yaml` to it. Then `kubectl apply -k k8s/` and
`NODE=<machine 2 or 3> k8s/demo.sh`, which asks you to unplug that machine at step 3.

## What the demo shows (`k8s/demo.sh`, about 3 minutes)

1. Three nodes, one Kafka broker on each.
2. Locust load. The lag rises past 20,000 per replica and KEDA scales the validator out, one
   replica per node.
3. A machine fails under load. Its node turns NotReady, the validators on it restart on the other
   nodes, and Kafka keeps accepting writes: 2 brokers of 3 still meet `min.insync.replicas` 2.
   The broker on the failed machine is not moved, since its data lives on that machine's disk;
   it comes back with the machine and catches up from the other replicas.
4. Every message is accounted for: valid + dead-letter = input, plus the messages processed
   again after a rebalance (the validator is at least once).

Rehearsal on minikube (2026-12-14, 150 Locust users for 200 s, node `minikube-m03` stopped under
load): the node turned NotReady 16 s after the stop and its validator ran on another node 10 s
later. Locust: 20,691 requests (15,738 batches of 100 readings), 0 failures. Kafka: 1,589,475 in,
1,587,487 valid + 1,988 dead-letter, lag 0: nothing lost and nothing counted twice.

An earlier run with the lag trigger alone scaled 3 replicas in to 1 while the load went on,
and the lag climbed back to 62,000; the CPU trigger in `validator.yaml` stopped that.
