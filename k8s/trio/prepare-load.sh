#!/usr/bin/env bash
# Keep name resolution and KEDA available during an agent-1 failure.
source "$(dirname "$0")/env.sh"
[[ -z $(k get pods -l app=consumer -o name) ]]
pin() {
    local ns=$1 app=$2
    k -n "$ns" patch deploy "$app" --type=merge -p \
        '{"spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"k3d-openaq-trio-agent-0"}}}}}'
    k -n "$ns" rollout status deploy/"$app" --timeout=150s
}
pin kube-system coredns
pin keda keda-operator
pin keda keda-operator-metrics-apiserver
pin keda keda-admission-webhooks
