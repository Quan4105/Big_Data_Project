# P9-T1: API + seed image (python slim, no Spark/Java). One image serves the API (uvicorn) and the Kubernetes seed / wait jobs.
# Build from the repository root:  docker build -f deploy/api/Dockerfile -t adaptive-rec/api:<tag> .
FROM python:3.11-slim-bookworm

ENV PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app/src:/app

# only what the API, the seed script and the readiness wait import (no pyspark; the Parquet fallback needs pyarrow)
RUN pip install "fastapi>=0.110.0" "uvicorn>=0.28.0" "cassandra-driver>=3.29.0" "kafka-python-ng>=2.2.2" "prometheus-client>=0.20" "pyarrow>=15.0.0,<19.0.0" "numpy==1.26.4"

WORKDIR /app
COPY src ./src
COPY api ./api
COPY config ./config
COPY scripts/seed_cassandra.py scripts/wait_for_seed.py ./scripts/
COPY deploy/cassandra/init.cql ./deploy/cassandra/init.cql
COPY data/sample/fixture_als_overrides.json ./data/sample/fixture_als_overrides.json
COPY deploy/k8s/seed-data ./seed-data

RUN useradd -r -u 10001 app && chown -R app /app
USER app
EXPOSE 8000
CMD ["uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
