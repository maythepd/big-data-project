#!/usr/bin/env bash
# From a clean isolated directory, replay the scoped RC2 audit in separate JVMs.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${SPARK_HOME:?set SPARK_HOME first}"
dest="$PWD/../silver-rc2-shadow"
sha256sum -c docs/silver-stability.sha256
test -d ../full-r13-r15/keys/matched_keys
test ! -L "$dest"
mkdir -p "$dest"
if [[ ! -d "$dest/silver" ]]; then
    mkdir "$dest/silver"
    cp -r ../openaq_lake/silver/{dim_location,dim_sensor_unit} "$dest/silver/"
fi
if [[ -e "$dest/scope" ]]; then
    echo 'Existing scope. Keep the prior results and use a fresh workspace for a new replay.' >&2
    exit 1
fi
run_shadow_stage() {
    systemd-run --user --quiet --unit=openaq-stability --wait --collect --pipe --working-directory="$PWD" \
      -p MemoryHigh=1228M -p MemoryMax=1536M -p MemorySwapMax=0 -p OOMPolicy=kill \
      -p TasksMax=440 -p CPUQuota=180% -p RuntimeMaxSec=900 \
      --setenv=PATH="$PATH" --setenv=SPARK_HOME="$SPARK_HOME" --setenv=JAVA_HOME="${JAVA_HOME:-}" \
      --setenv=OPENBLAS_NUM_THREADS=1 --setenv=OMP_NUM_THREADS=1 --setenv=SPARK_LOCAL_IP=127.0.0.1 \
      --setenv=LAKE_DIR="$dest" --setenv=PYSPARK_PYTHON="$(command -v python3)" --setenv=TZ=Asia/Bangkok \
      --setenv=PYTHONPATH="$PWD:$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-0.10.9.7-src.zip:${PYTHONPATH:-}" \
      --setenv=PYSPARK_SUBMIT_ARGS="--master local[1] --driver-memory 640m --conf spark.driver.extraJavaOptions=-XX:ActiveProcessorCount=2 --conf spark.sql.shuffle.partitions=3 --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false pyspark-shell" \
      bash -ec '
        cg=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)
        test "$(cat "$cg/memory.max")" = 1610612736
        test "$(cat "$cg/memory.swap.max")" = 0
        report_usage() { cat "$cg/memory.peak" "$cg/memory.events" >&2; }
        trap report_usage EXIT
        python3 -m "$@"
      ' bash "$@"
}
run_shadow_stage src.bench.shadow_inputs
run_shadow_stage src.bench.shadow_build build
run_shadow_stage src.bench.shadow_build temporal
run_shadow_stage src.bench.shadow_gold
run_shadow_stage src.bench.shadow_aqi
