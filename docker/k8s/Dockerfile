# One image for the Kubernetes deployment (k8s/): the stream validator and Locust, with the code
# built in (Compose mounts the repo at /app instead; a cluster node has no copy of it).
#   docker build -f docker/k8s/Dockerfile -t openaq-app:dev .
FROM python:3.12-slim
RUN pip install --no-cache-dir "kafka-python>=3.0" "jsonschema==4.23.0" python-dotenv requests "locust==2.32.4"
WORKDIR /app
COPY src/ src/
COPY config/ config/
COPY loadtest/ loadtest/
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
# a non-root user, as most clusters require
RUN useradd --uid 10001 app
USER 10001
