#!/usr/bin/env bash
# Only exercise the disposable agent on the explicitly selected demo cluster.
source "$(dirname "$0")/env.sh"
victim=k3d-openaq-trio-agent-1
[[ $(k get nodes -o name |wc -l) == 3 ]]
[[ -z $(k get pods -l app=consumer -o name) ]]
k wait nodes --all --for=condition=Ready --timeout=60s
k wait kafka/openaq --for=condition=Ready --timeout=90s
wait_brokers
for ns in kube-system keda; do
    [[ -z $(k -n "$ns" get pods --field-selector spec.nodeName="$victim" -o name |grep -E 'coredns|keda-' || true) ]]
done
counts() { timeout 35s k8s/trio/kube.sh exec -i deploy/locust -- python - < k8s/trio/counts.py; }
read -r i v d lag < <(counts)
((lag == 0))
echo "before $i $v $d lag=$lag"
recover() {
    k3d node start "$victim"
    k wait "node/$victim" --for=condition=Ready --timeout=150s
    wait_brokers
    k get nodes
}
log=$(mktemp)
echo "Locust log $log"
k exec deploy/locust -- locust -f loadtest/locustfile.py --headless -u 24 -r 12 -t 110s \
    --only-summary SensorFleet BadDataSender >"$log" 2>&1 &
load=$!
sleep 15
kill -0 "$load"
k get pods -l app=validator -o wide
date -Is
trap recover EXIT
k3d node stop "$victim"
for n in {1..28}; do
    state=$(k get node "$victim" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')
    [[ $state == Unknown || $state == False ]] && break
    sleep 2
done
[[ $state == Unknown || $state == False ]]
date -Is
k get nodes
k get pods -l app=validator -o wide
read -r first _ < <(counts)
sleep 16
read -r second _ < <(counts)
echo "while unavailable input=$first then=$second"
k get nodes
k get pods -l app=validator -o wide
recover
trap - EXIT
date -Is
rc=0
wait "$load" || rc=$?
grep -m1 "Aggregated" "$log" || true
tail -22 "$log"
for n in {1..24}; do
    read -r a b c lag < <(counts)
    echo "input=$((a-i)) valid=$((b-v)) dlq=$((c-d)) lag=$lag locust_exit=$rc"
    ((lag == 0)) && break
    sleep 5
done
((second > first && rc == 0 && lag == 0 && a > i && b > v && c > d && a-i == b-v+c-d))
