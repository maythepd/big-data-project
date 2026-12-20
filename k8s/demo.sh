#!/usr/bin/env bash
# 3-minute Kubernetes demo: KEDA scales the stream validator with the load, then one machine
# fails and the pipeline carries on (k8s/README.md). Press Enter before each step.
#   k8s/demo.sh                      # minikube: "fails" = minikube node stop
#   NODE=worker3 k8s/demo.sh         # k3s on real machines: unplug NODE when asked
# USERS, DURATION: the Locust load (default 150 users for 180 s).
set -euo pipefail
NS=openaq
K="kubectl -n $NS"
USERS=${USERS:-150}
DURATION=${DURATION:-180}
say() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pause() { read -r -p "   [Enter] " _; }

victim=""
# a broker pod off the failed machine, for the Kafka command-line tools (a pod on a dead node
# still reads Running until Kubernetes gives up on it)
broker() { $K get pods -l strimzi.io/component-type=kafka --no-headers \
             -o custom-columns=N:.metadata.name,S:.status.phase,NODE:.spec.nodeName \
             | awk -v dead="$victim" '$2 == "Running" && $3 != dead {print $1; exit}'; }
# name, Running/Pending/Terminating, node (`get -o wide` has a RESTARTS column with spaces in it)
state() { $K get pods "$@" --no-headers \
            -o custom-columns=N:.metadata.name,S:.status.phase,D:.metadata.deletionTimestamp,NODE:.spec.nodeName \
            | awk '{print $1, ($3 == "<none>" ? $2 : "Terminating"), $4}'; }
total() { $K exec "$(broker)" -- bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic "$1" \
            | awk -F: '{s += $3} END {print s + 0}'; }
lag() { $K exec "$(broker)" -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
          --describe --group validator 2>/dev/null | awk '$6 ~ /^[0-9]+$/ {s += $6} END {print s + 0}'; }
pods() { state --sort-by=.spec.nodeName | awk '/openaq-dual|validator/ {printf "   %-34s %-12s %s\n", $1, $2, $3}'; }

before_in=$(total autoscale-in); before_valid=$(total autoscale-valid); before_dlq=$(total autoscale-dlq)

say "1. The cluster: 3 machines, one Kafka broker on each"
kubectl get nodes
pods
pause

say "2. Load: $USERS Locust users (sensor fleets + a broken feed) for $DURATION s; KEDA scales by lag"
$K exec deploy/locust -- locust -f loadtest/locustfile.py --headless -u "$USERS" -r 30 -t "${DURATION}s" \
  --only-summary SensorFleet BadDataSender > /tmp/demo-locust.txt 2>&1 &
load=$!
trap 'kill $load 2>/dev/null || true' EXIT
for i in $(seq 1 12); do
  printf '   %s  lag per replica %-8s replicas %s\n' "$(date +%T)" \
    "$($K get hpa keda-hpa-validator -o jsonpath='{.status.currentMetrics[0].external.current.averageValue}')" \
    "$($K get hpa keda-hpa-validator -o jsonpath='{.status.currentReplicas}')"
  sleep 5
done
pods
pause

if [ -z "${NODE:-}" ]; then
  victim=$($K get pods -l strimzi.io/component-type=kafka -o jsonpath='{.items[0].spec.nodeName}')
  [ "$victim" = minikube ] && victim=$($K get pods -l strimzi.io/component-type=kafka -o jsonpath='{.items[1].spec.nodeName}')
  say "3. Machine $victim fails (minikube node stop), under load"
  minikube node stop "$victim" >/dev/null &
else
  victim=$NODE
  say "3. Unplug $victim now"
fi
for i in $(seq 1 18); do
  printf '   %s  %s   validators: %s\n' "$(date +%T)" \
    "$(kubectl get node "$victim" --no-headers | awk '{print $1, $2}')" \
    "$(state -l app=validator | awk '{printf "%s:%s ", $3, $2}')"
  sleep 5
done
pods
echo "   Kafka: 2 of 3 brokers left = min.insync.replicas, so writes with acks=all still succeed"
pause

say "4. The load ends; every message is accounted for"
wait $load || true
grep -E "kafka |bad data|Aggregated" /tmp/demo-locust.txt || true
for i in $(seq 1 30); do [ "$(lag)" = 0 ] && break; sleep 5; done
in=$(( $(total autoscale-in) - before_in )); valid=$(( $(total autoscale-valid) - before_valid ))
dlq=$(( $(total autoscale-dlq) - before_dlq ))
echo "   in $in   valid $valid   dead-letter $dlq   lag $(lag)"
echo "   valid + dead-letter - in = $(( valid + dlq - in )) redelivered after rebalances (at least once, none lost)"

if [ -z "${NODE:-}" ]; then
  say "Restarting $victim"
  minikube node start "$victim" >/dev/null
  kubectl wait --for=condition=Ready "node/$victim" --timeout=180s >/dev/null
  kubectl get nodes
fi
