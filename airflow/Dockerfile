# Airflow image for the Customer 360 pipeline. Build context is the repo root (see
# docker-compose.yml); .dockerignore keeps everything but the lockfile and this folder's
# requirements out of the context.
#
# Two Python environments, on purpose:
#   1. Airflow's own (the base image): scheduler, API server, DAG parsing, Cosmos.
#   2. /opt/c360-venv, built from uv.lock: the pipeline code (ingestion, Spark, dbt).
# Tasks run the project's CLIs with the second one as subprocesses. dbt and Airflow pin
# overlapping libraries differently, so installing both in one environment is a known
# source of conflicts; separately, the tasks run exactly the versions the tests and `make`
# use. The project code itself never imports Airflow.
FROM apache/airflow:3.4.0-python3.11

USER root
# Java for Spark (PySpark 4.3 runs on 17 or 21; 21 matches the laptop setup in Phase 3).
# The base image is Debian 13, which packages OpenJDK 21. The symlink gives JAVA_HOME
# one path on both arm64 (Mac) and amd64 (GitHub Actions).
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && ln -s "/usr/lib/jvm/java-21-openjdk-$(dpkg --print-architecture)" /usr/lib/jvm/java-21 \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21

# The project venv, exactly as pinned in uv.lock (no dev tools, no project install: the
# code is mounted at /opt/c360 at runtime). Built on the image's base Python 3.11
# (/usr/python), the same interpreter Airflow's own venv (/home/airflow/.local) sits on.
COPY --from=ghcr.io/astral-sh/uv:0.12.17 /uv /usr/local/bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/c360-venv \
    UV_PYTHON_DOWNLOADS=never \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy
COPY pyproject.toml uv.lock .python-version /opt/c360-build/
# --no-cache: keep uv's download cache out of the layer (it would double the image size).
RUN cd /opt/c360-build \
    && uv sync --frozen --no-dev --no-install-project --no-cache \
        --python /usr/python/bin/python3.11

USER airflow
# Airflow's environment: Cosmos (+ pytest for the DAG tests), held to the versions Airflow
# 3.4.0 was released and tested with. Slack and the standard operators ship with the image.
COPY airflow/requirements.txt /opt/c360-build/airflow-requirements.txt
RUN pip install --no-cache-dir "apache-airflow==3.4.0" \
    -r /opt/c360-build/airflow-requirements.txt \
    --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.11.txt"
