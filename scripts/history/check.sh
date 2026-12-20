#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mode=${1:-test}
case "$mode" in test|serve) ;; *) echo 'Use test or serve'; exit 2 ;; esac
code=$(realpath ../..)
root=${AIR_QUALITY_WORKSPACE:-$(dirname "$code")}
export AIR_QUALITY_WORKSPACE="$root"
test -f "$root/big-data-project/.env"
test -d "$root/kaggle-aqi/results/ml_kaggle_2y_v1/gold/ml"
test -d "$root/openaq_lake/gold"
test -z "$(docker ps -q --filter name=k3d-openaq)"

export PYTHONPATH="$code" LAKE_DIR="$root/openaq_lake" OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 ARROW_NUM_THREADS=1 PYTHONDONTWRITEBYTECODE=1
test "$(awk '/MemAvailable/{print $2}' /proc/meminfo)" -gt 4300000
test "$(docker inspect -f '{{.State.Status}}' mongo)" = exited
tmp=$(mktemp -d)
cid=''
started=no
cleanup(){
 if [[ "$started" == yes ]]; then docker stop mongo >/dev/null; fi
 if [[ -n "$cid" ]]; then docker stop "$cid" >/dev/null; fi
 rmdir "$tmp/socket" "$tmp"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
mkdir -m 777 "$tmp/socket"
cid=$(docker run --pull never --rm -d --network none --memory=640m --memory-swap=640m --cpus=1 --mount type=bind,source="$tmp/socket",target=/socket mongo:8.0.4 mongod --bind_ip 127.0.0.1 --unixSocketPrefix /socket --filePermissions 0777 --wiredTigerCacheSizeGB 0.25)
sock="$tmp/socket/mongodb-27017.sock"
for i in {1..50}; do test -S "$sock" && break; sleep .2; done
test -S "$sock"
docker start mongo >/dev/null
started=yes
python3 -u snapshot.py "$sock"
docker stop mongo >/dev/null
started=no
if [[ "$mode" == serve ]]; then
    export MONGODB_URI="$(python3 -c 'import sys,urllib.parse;print("mongodb://"+urllib.parse.quote(sys.argv[1],safe="")+"/?directConnection=true")' "$sock")"
    echo 'Demo lịch sử trên http://127.0.0.1:18934 · Live là bản chụp. Ctrl+C để dừng.'
    python3 -m streamlit run "$code/src/dashboard/app.py" --server.address=127.0.0.1 --server.port=18934 --server.headless=true --browser.gatherUsageStats=false
else
    python3 -u check_filters.py "$sock"
    python3 -u verify.py "$sock"
fi
