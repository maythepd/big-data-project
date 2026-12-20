#!/usr/bin/env bash
# kubectl pinned to the openaq-trio cluster and the openaq namespace.
set -euo pipefail
config_dir="${XDG_DATA_HOME:-$HOME/.local/share}/openaq-trio-k3d"
exec kubectl --kubeconfig="$config_dir/kubeconfig" \
    --context=k3d-openaq-trio --namespace=openaq "$@"
