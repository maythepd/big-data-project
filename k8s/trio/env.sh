set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
export OPENAQ_CLUSTER=openaq-trio OPENAQ_NAMESPACE=openaq
cluster=openaq-trio port=6552
config_dir="${XDG_DATA_HOME:-$HOME/.local/share}/$cluster-k3d"
server="k3d-$cluster-server-0"
worker="k3d-$cluster-agent-0"
export KUBECONFIG=$config_dir/kubeconfig
k() { k8s/trio/kube.sh "$@"; }
import_image() {
    local image=$1 node
    shift
    for node in "$@"; do
        docker save "$image" | docker exec -i "$node" ctr -n k8s.io images import -
    done
}
# Immediately after a restart the Kafka resource can report the previous status
# while Strimzi is still recreating one of the three broker pods.
wait_brokers() {
    local deadline=$((SECONDS + 240)) status
    while (( SECONDS < deadline )); do
        if status=$(k get pods openaq-dual-{0,1,2} -o jsonpath='{range .items[*]}{.status.conditions[?(@.type=="Ready")].status}{" "}{end}' 2>/dev/null) &&
           [[ "$status" == "True True True " ]]; then
            k get pods openaq-dual-{0,1,2}
            return
        fi
        sleep 4
    done
    echo "Timed out waiting for all three Kafka pods" >&2
    return 1
}
