#!/usr/bin/env bash
# Run one isolated local check. Fail closed when the user memory controller is unavailable.
set -euo pipefail
cd "$(dirname "$0")/../.."
case "${1:-}" in
  sample) set -- python3 -m src.bench.stability_sample "${2:?source lake required}" "$PWD/../silver-stability" ;;
  scale) set -- python3 -m src.bench.scale_review "$PWD/../silver-stability" ;;
  verify) set -- python3 -m src.bench.verify_identity "${2:?source lake required}" ;;
  identity) set -- python3 -m src.bench.identity_review "${2:?source lake required}" ;;
  review) set -- python3 -m src.bench.rule_review "${2:?source lake required}" "$PWD/../silver-stability" ;;
  audit) set -- python3 -m src.bench.stability_audit "$PWD/../silver-stability" ;;
  test) set -- bash -ec '
    python3 -m pytest -q tests --ignore=tests/test_silver_v13.py --ignore=tests/test_rule_stability.py --ignore=tests/test_stream_windows.py
    python3 -m pytest -q tests/test_rule_stability.py tests/test_stream_windows.py
    python3 -m pytest -q tests/test_silver_v13.py
  ' ;;
  *) echo 'Usage: bash scripts/experiments/silver_stability.sh sample <lake> | audit | scale | verify <lake> | identity <lake> | review <lake> | test' >&2; exit 2 ;;
esac
: "${SPARK_HOME:?set SPARK_HOME first}"
systemd-run --user --unit=openaq-stability --quiet --wait --collect --pipe --working-directory="$PWD" \
  -p MemoryHigh=1408M -p MemoryMax=1536M -p MemorySwapMax=0 -p OOMPolicy=kill \
  -p TasksMax=440 -p CPUQuota=180% -p RuntimeMaxSec=900 \
  --setenv=PATH="$PATH" --setenv=SPARK_HOME="$SPARK_HOME" --setenv=JAVA_HOME="${JAVA_HOME:-}" \
  --setenv=OPENBLAS_NUM_THREADS=1 --setenv=OMP_NUM_THREADS=1 --setenv=SPARK_LOCAL_IP=127.0.0.1 \
  --setenv=LAKE_DIR="$PWD/../silver-stability" --setenv=PYSPARK_PYTHON="$(command -v python3)" \
  --setenv=PYTHONPATH="$PWD:$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH:-}" \
  --setenv=PYSPARK_SUBMIT_ARGS="--master local[1] --driver-memory 640m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 --conf spark.sql.shuffle.partitions=3 --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false pyspark-shell" \
  bash -ec '
    cg=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)
    test "$(cat "$cg/memory.max")" = 1610612736
    test "$(cat "$cg/memory.swap.max")" = 0
    report_usage() { cat "$cg/memory.peak" "$cg/memory.events" >&2; }
    trap report_usage EXIT
    "$@"
  ' bash "$@"
