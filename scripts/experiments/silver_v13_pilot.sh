#!/usr/bin/env bash
# Run from the project root. A fresh destination is mandatory.
set -euo pipefail
source_lake=$(realpath "${1:?Usage: bash scripts/experiments/silver_v13_pilot.sh SOURCE NEW_DESTINATION}")
export LAKE_DIR
LAKE_DIR=$(realpath -m "${2:?Choose a new directory outside SOURCE}")
export SPARK_LOCAL_IP=127.0.0.1 TZ=Asia/Bangkok
export PYSPARK_PYTHON="$(command -v python3)"
export PYSPARK_SUBMIT_ARGS='--master local[2] --driver-memory 1300m --conf spark.sql.shuffle.partitions=4 --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false pyspark-shell'
if [[ -n "${SPARK_HOME:-}" ]]; then
    export PYTHONPATH="$PWD:$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH:-}"
fi
python3 -c 'import sys; sys.exit(0 if __debug__ else "Enable Python assertions for this experiment")'
python3 -m src.bench.prepare_silver_pilot "$source_lake" "$LAKE_DIR"
python3 -m src.silver.build_silver --months 2013-05 2026-10
python3 -m src.silver.flag_temporal_outliers --months 2013-05 2026-10 --run-id flags13
python3 -m src.silver.validate_silver --workers 1
python3 -m src.gold.build_gold --months 2013-05 2026-10 --stream none --run-id hourly13
python3 -m src.gold.validate_gold --months 2013-05 2026-10 --run-id verify13
python3 -m src.gold.build_aqi_daily --months 2026-10 --run-id aqi13
python3 -m src.bench.check_station_trace "$LAKE_DIR"
python3 -m src.bench.transformation_audit "$LAKE_DIR/reports/transform13" --lake "$source_lake"
python3 -m src.bench.verify_silver_pilot "$source_lake" "$LAKE_DIR" | tee "$LAKE_DIR/reports/comparison.json"
python3 -m src.bench.scan_duplicate_risk "$source_lake" | tee "$LAKE_DIR/reports/duplicate_risk.json"
