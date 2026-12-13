#!/usr/bin/env bash
ns=${OPENAQ_NAMESPACE:-openaq-demo}
if [[ "$ns" != openaq-demo && ! "$ns" =~ ^openaq-check-[0-9a-f]{8}$ ]]; then
    echo 'Expected openaq-demo or a generated rehearsal namespace' >&2
    exit 1
fi
exec kubectl --kubeconfig="${XDG_DATA_HOME:-$HOME/.local/share}/openaq-k3d/kubeconfig" \
    --context=k3d-openaq --namespace="$ns" "$@"
