#!/usr/bin/env bash
# Run after smoke.py on a quiet demo topic.
set -euo pipefail
cd "$(dirname "$0")"
k() { ./kube.sh "$@"; }
snapshot() {
    k exec deploy/consumer -- python3 -c '
from pathlib import Path
import json
root = Path("/state/openaq/checkpoints/latest_readings")
batch = max(int(f.name) for f in (root/"commits").iterdir() if f.name.isdigit())
offsets = json.loads((root/"offsets"/str(batch)).read_text().splitlines()[-1])
print(json.loads((root/"metadata").read_text())["id"], batch, sum(offsets["air-quality-demo"].values()), offsets)'
}
before=$(snapshot)
echo "Before: $before"
k rollout restart deployment/consumer
k rollout status deployment/consumer --timeout=180s
python3 smoke.py
for i in {1..20}; do
    after=$(snapshot)
    read -r id1 batch1 count1 _ <<< "$before"
    read -r id2 batch2 count2 _ <<< "$after"
    if [[ "$id1" == "$id2" ]] && (( batch2 == batch1 + 1 && count2 == count1 + 1 )); then
        echo "After: $after"
        exit 0
    fi
    sleep 2
done
echo "Unexpected checkpoint: $after" >&2
exit 1
