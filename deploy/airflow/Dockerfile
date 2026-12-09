# P11-T2: Airflow (pinned 2.9.3) + the docker CLI and compose plugin copied from the official docker CLI image.
# The container talks to the HOST Docker daemon through the mounted socket and starts `spark-runner` jobs next to the other services.
FROM docker:27-cli AS docker-cli

FROM apache/airflow:2.9.3-python3.11
USER root
COPY --from=docker-cli /usr/local/bin/docker /usr/local/bin/docker
COPY --from=docker-cli /usr/local/libexec/docker/cli-plugins/docker-compose /usr/local/libexec/docker/cli-plugins/docker-compose
USER airflow
