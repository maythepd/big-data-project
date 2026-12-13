#!/usr/bin/env bash
# Use a fresh namespace, an allowlisted working copy and existing verified images.
set -euo pipefail
cd "$(dirname "$0")/../.."
export OPENAQ_NAMESPACE="openaq-check-$(openssl rand -hex 4)"
tmp=$(mktemp -d)
echo "Rehearsal $OPENAQ_NAMESPACE at $(date -Iseconds)"
git rev-parse HEAD
mkdir -p "$tmp/k8s/local" "$tmp/src/common" "$tmp/src/streaming" "$tmp/src/dashboard/views"
cp k8s/local/{*.sh,*.py,*.yaml,Dockerfile,jars.sha256} "$tmp/k8s/local/"
cp src/__init__.py "$tmp/src/"
cp src/common/{__init__,config,schema}.py "$tmp/src/common/"
cp src/streaming/{__init__,consumer}.py "$tmp/src/streaming/"
cp src/dashboard/{__init__,common}.py "$tmp/src/dashboard/"
cp src/dashboard/views/{__init__,live}.py "$tmp/src/dashboard/views/"
cd "$tmp"
find . -type f -print0 | sort -z | xargs -0 sha256sum | sha256sum
k=k8s/local/kube.sh
[[ $OPENAQ_NAMESPACE =~ ^openaq-check-[0-9a-f]{8}$ ]]
owner=$(openssl rand -hex 16)
uid=$("$k" create namespace "$OPENAQ_NAMESPACE" --dry-run=client -o json |
    "$k" label --local -f - "openaq-rehearsal-owner=$owner" -o json |
    "$k" create -f - -o jsonpath='{.metadata.uid}')
cleanup_rehearsal() {
    # Check ownership locally and bind the API deletion to the original UID.
    local identity
    identity=$("$k" get namespace "$OPENAQ_NAMESPACE" -o jsonpath='{.metadata.uid}/{.metadata.labels.openaq-rehearsal-owner}')
    if [[ -z "$uid" || "$identity" != "$uid/$owner" ]]; then
        echo 'Rehearsal namespace changed, refusing cleanup' >&2
        return 1
    fi
    printf '{"kind":"DeleteOptions","apiVersion":"v1","preconditions":{"uid":"%s"}}' "$uid" |
        "$k" delete --raw "/api/v1/namespaces/$OPENAQ_NAMESPACE" -f - >/dev/null
    "$k" wait --for=delete "namespace/$OPENAQ_NAMESPACE" --timeout=120s
    echo "Cleaned $OPENAQ_NAMESPACE"
    rm -rf -- "$tmp"
}
trap cleanup_rehearsal EXIT
k8s/local/build.sh
k8s/local/deploy.sh
python3 k8s/local/smoke.py
python3 k8s/local/access.py
k8s/local/restart.sh
python3 k8s/local/restore_check.py "$tmp/latest.bson.gz.aes"
echo "Verified $OPENAQ_NAMESPACE at $(date -Iseconds)"
