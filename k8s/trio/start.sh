#!/usr/bin/env bash
source "$(dirname "$0")/env.sh"
umask 077
mkdir -p "$config_dir"
if docker inspect --type container "$server" >/dev/null 2>&1; then
    k3d cluster start "$cluster"
else
    k3d cluster create "$cluster" --servers 1 --agents 2 --no-lb \
      --servers-memory 1900m --agents-memory 1800m \
      --api-port "127.0.0.1:$port" --image rancher/k3s:v1.34.5-k3s1 \
      --kubeconfig-update-default=false --kubeconfig-switch-context=false \
      --k3s-arg '--disable=traefik,servicelb@server:0' \
      --k3s-arg '--kube-controller-manager-arg=node-monitor-grace-period=20s@server:0' --wait --timeout 180s
fi
k3d kubeconfig get "$cluster" > "$KUBECONFIG.tmp"
mv "$KUBECONFIG.tmp" "$KUBECONFIG"
k wait --for=condition=Ready nodes --all --timeout=120s
k get nodes
[[ $(k get nodes -o name |wc -l) == 3 ]]
for node in "$server" "$worker" "k3d-$cluster-agent-1"; do
    bytes=$(docker inspect -f '{{.HostConfig.Memory}}' "$node")
    (( bytes > 0 && bytes <= 1900*1024*1024 ))
done
k get ns openaq >/dev/null 2>&1 || k create ns openaq
