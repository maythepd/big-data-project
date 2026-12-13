#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
k() { ./kube.sh "$@"; }
k wait --for=condition=Ready nodes --all --timeout=120s
k -n kube-system rollout status deployment/coredns --timeout=180s
k -n kube-system rollout status deployment/local-path-provisioner --timeout=180s
for image in mongo:8.0.4 apache/kafka:3.9.0 openaq-latest:3.5.9; do
    if ! docker image inspect "$image" >/dev/null 2>&1; then
        if [[ "$image" == openaq-* ]]; then
            echo 'Run k8s/local/build.sh first' >&2
            exit 1
        fi
        docker pull "$image"
    fi
    local_id=$(docker image inspect "$image" --format '{{.Id}}')
    ref="docker.io/$image"
    if [[ "$image" != */* ]]; then ref="docker.io/library/$image"; fi
    node_id=$(docker exec k3d-openaq-server-0 ctr -n k8s.io images ls |
        awk -v ref="$ref" '$1 == ref {print $3}')
    if [[ "$local_id" == "$node_id" ]]; then
        echo "Already imported $image"
        continue
    fi
    docker save "$image" | docker exec -i k3d-openaq-server-0 ctr -n k8s.io images import -
done
k create namespace "${OPENAQ_NAMESPACE:-openaq-demo}" --dry-run=client -o yaml | k apply -f -
if [[ -z $(k get secret demo-mongo --ignore-not-found -o name) ]]; then
    openssl rand -hex 24 | tr -d '\n' | k create secret generic demo-mongo --from-file=password=/dev/stdin
fi
k apply -f services.yaml
for app in kafka mongo; do k rollout status "deployment/$app" --timeout=180s; done
k exec deploy/kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic air-quality-demo --partitions 3 --replication-factor 1
python3 access.py --bootstrap
k apply -f consumer.yaml
k rollout status deployment/consumer --timeout=180s
k get pods,pvc
