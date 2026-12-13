#!/usr/bin/env bash
# Run from the project root against a fixed, reconciled v1.2 snapshot.
set -euo pipefail
source_lake=$(realpath "${1:?Usage: bash scripts/experiments/audit_silver_history.sh SOURCE NEW_DESTINATION}")
out=$(realpath -m "${2:?Provide a new destination outside the source}")
case "$out/" in
  "$source_lake/"*) echo "Destination must be outside the source" >&2; exit 2 ;;
esac
mkdir "$out"
export LAKE_DIR="$out" SPARK_LOCAL_IP=127.0.0.1 TZ=Asia/Bangkok
export PYSPARK_PYTHON="$(command -v python3)"
export PYSPARK_SUBMIT_ARGS='--master local[3] --driver-memory 1800m --conf spark.sql.shuffle.partitions=24 --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false pyspark-shell'
if [[ -n "${SPARK_HOME:-}" ]]; then
    export PYTHONPATH="$PWD:$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH:-}"
fi
python3 -c 'import sys; sys.exit(0 if __debug__ else "Enable Python assertions")'
python3 -m src.bench.check_r13_baseline "$source_lake" "$out/baseline.json"
python3 -m src.bench.scan_r15 "$source_lake" "$out/numeric" --workers 3
python3 -m src.bench.r15_impact "$source_lake" "$out/numeric"
python3 -m src.bench.screen_history "$source_lake" "$out/keys"
python3 -c 'import json,sys; print(" ".join(sorted(json.load(open(sys.argv[1])))))' "$out/baseline.json" > "$out/months.txt"
read -ra months < "$out/months.txt"
python3 -m src.bench.r13_impact "$source_lake" "$out/keys" "${months[@]}"
python3 -m src.bench.history_results "$out"
python3 -m src.bench.trace_r13_aqi "$source_lake" "$out"
