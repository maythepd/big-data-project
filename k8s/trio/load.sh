#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
counts() { timeout 35s k8s/trio/kube.sh exec -i deploy/locust -- python - < k8s/trio/counts.py; }
k wait kafka/openaq --for=condition=Ready --timeout=90s
wait_brokers
[[ -z $(k get pod -l app=consumer -o name) ]]
read -r i v d lag < <(counts)
echo "before $i $v $d lag=$lag"
((lag == 0))
log=$(mktemp)
echo "Locust log $log"
k exec deploy/locust -- locust -f loadtest/locustfile.py --headless -u 80 -r 20 -t 85s \
  --only-summary SensorFleet BadDataSender >"$log" 2>&1 &
load=$!
while kill -0 "$load" 2>/dev/null; do
    date -Is
    k get hpa
    k get deploy validator
    free -m
    sleep 10
done
rc=0
wait "$load" || rc=$?
grep -m1 "Aggregated" "$log" || true
tail -22 "$log"
for n in {1..18}; do
    read -r a b c lag < <(counts)
    echo "input=$((a-i)) valid=$((b-v)) dlq=$((c-d)) lag=$lag locust_exit=$rc"
    ((lag == 0)) && break
    sleep 5
done
((rc == 0 && lag == 0 && a > i && b > v && c > d && a-i == b-v+c-d))
