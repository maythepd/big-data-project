#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
k wait kafka/openaq --for=condition=Ready --timeout=90s
wait_brokers
for app in mongo live-validator consumer; do
    [[ $(k get deploy "$app" -o jsonpath='{.status.availableReplicas}') == 1 ]]
done
case ${1:-app} in
    app) exec python3 k8s/trio/event_demo.py ;;
    check) exec python3 k8s/trio/event_check.py ;;
    *) exit 2 ;;
esac
