# spark-runner image (Plan 2 P1-T1, D-03): every Spark job runs in this container on the
# Compose network. The repo is bind-mounted at /app at run time; the copy below only
# exists so `pip install -e .` can resolve dependencies at build time.
FROM python:3.11-slim-bookworm

ENV DEBIAN_FRONTEND=noninteractive \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    JAVA_HOME=/opt/java \
    GIT_OPTIONAL_LOCKS=0

# openjdk-17 for Spark; procps for Spark's shell scripts (ps); curl for health probes;
# git so evidence provenance works inside the container (REVIEW-P0-2 N2).
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps curl git \
 && rm -rf /var/lib/apt/lists/* \
 # Architecture-independent JAVA_HOME (amd64 on Windows, arm64 on Apple silicon).
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java \
 # The bind-mounted repo is owned by the host user; trust it. `input` makes CRLF
 # working trees (Windows core.autocrlf=true) compare clean against the LF index,
 # so provenance inside the container matches the host.
 && git config --system --add safe.directory /app \
 && git config --system core.autocrlf input

WORKDIR /app
COPY pyproject.toml ./
COPY src ./src
RUN pip install -e ".[stream]"

CMD ["python", "-c", "import pyspark; print(pyspark.__version__)"]
