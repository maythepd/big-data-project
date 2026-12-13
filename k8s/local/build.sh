#!/usr/bin/env bash
# Build from an allowlist. Keep the lake, developer environment and secrets outside Docker.
set -euo pipefail
cd "$(dirname "$0")/../.."
cache="${XDG_DATA_HOME:-$HOME/.local/share}/openaq-k3d/jars"
mkdir -p "$cache"
for path in org/apache/spark/spark-{sql-kafka-0-10,token-provider-kafka-0-10}_2.12/3.5.9 \
            org/apache/kafka/kafka-clients/3.4.1 org/apache/commons/commons-pool2/2.11.1; do
    prefix=${path%/*}
    jar="${prefix##*/}-${path##*/}.jar"
    if [[ ! -s "$cache/$jar" ]]; then
        curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/$path/$jar" -o "$cache/$jar.partial"
        mv "$cache/$jar.partial" "$cache/$jar"
    fi
done
(cd "$cache" && sha256sum -c -) < k8s/local/jars.sha256
docker image inspect openaq-spark:latest >/dev/null 2>&1 || docker build -t openaq-spark:latest docker/spark
ctx=$(mktemp -d)
trap 'rm -rf -- "$ctx"' EXIT
mkdir -p "$ctx/src/common" "$ctx/src/streaming" "$ctx/jars"
cp src/__init__.py "$ctx/src/"
cp src/common/{__init__,config,schema}.py "$ctx/src/common/"
cp src/streaming/{__init__,consumer}.py "$ctx/src/streaming/"
while read -r hash jar; do cp "$cache/$jar" "$ctx/jars/"; done < k8s/local/jars.sha256
# Docker COPY preserves the host modes. UID 185 needs to traverse these
# directories and read the allowlisted sources and jars even under umask 077.
find "$ctx/src" "$ctx/jars" -type d -exec chmod 0755 {} +
find "$ctx/src" "$ctx/jars" -type f -exec chmod 0644 {} +
docker build -f k8s/local/Dockerfile -t openaq-latest:3.5.9 "$ctx"
docker run --rm --network none --memory 128m --user 185:185 --entrypoint /bin/sh openaq-latest:3.5.9 \
    -ec 'for file in /app/src/streaming/consumer.py /app/src/common/config.py /opt/spark/jars/*kafka*.jar; do test -r "$file"; done'
