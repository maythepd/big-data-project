#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
forecast=${FORECAST_DIR:-../../../big-data-project-forecast}
ctx=$(mktemp -d)
trap 'rm -rf -- "$ctx"' EXIT
mkdir -p "$ctx/src/common" "$ctx/src/streaming" "$ctx/config/schemas"
cp "$forecast"/src/common/{__init__,config,contract}.py "$ctx/src/common/"
cp "$forecast"/src/streaming/{__init__,validator,autoscaler}.py "$ctx/src/streaming/"
cp "$forecast"/config/schemas/openaq_v{2,3}.json "$ctx/config/schemas/"
cp "$forecast"/src/__init__.py "$ctx/src/"
git -C "$forecast" rev-parse HEAD
docker build -t openaq-validator:k8 -f - "$ctx" <<'DOCKER'
FROM python:3.12-slim
RUN pip install --no-cache-dir kafka-python==3.0.11 jsonschema==4.23.0 python-dotenv requests
WORKDIR /app
COPY . .
ENV PYTHONUNBUFFERED=1
USER 10001
ENTRYPOINT ["python","-m","src.streaming.validator"]
DOCKER
docker save openaq-validator:k8 | docker exec -i k3d-openaq-server-0 ctr -n k8s.io images import -
