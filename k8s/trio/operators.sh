#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
charts=${CHART_DIR:-/tmp/openaq-helm}
h() { "${HELM:-helm}" upgrade --install --kube-context k3d-openaq-trio --wait --timeout 5m "$@"; }
h strimzi "$charts/strimzi-kafka-operator-0.45.1.tgz" -n openaq
h keda "$charts/keda-2.18.1.tgz" -n keda --create-namespace
k top nodes
