#!/usr/bin/env bash
set -euo pipefail
umask 077
dir="${XDG_DATA_HOME:-$HOME/.local/share}/openaq-k3d"
mkdir -p "$dir"
export KUBECONFIG="$dir/kubeconfig"
if docker inspect --type container k3d-openaq-server-0 >/dev/null 2>&1; then
    if [[ $(docker inspect -f '{{.State.Running}}' k3d-openaq-server-0) != true ]]; then
        k3d cluster start openaq
    fi
else
    k3d cluster create openaq --servers 1 --agents 0 --no-lb \
        --api-port 127.0.0.1:6550 --image rancher/k3s:v1.34.5-k3s1 \
        --kubeconfig-update-default=false --kubeconfig-switch-context=false \
        --k3s-arg '--disable=traefik,servicelb,metrics-server@server:0' --wait --timeout 180s
fi
k3d kubeconfig get openaq > "$KUBECONFIG.tmp"
mv "$KUBECONFIG.tmp" "$KUBECONFIG"
