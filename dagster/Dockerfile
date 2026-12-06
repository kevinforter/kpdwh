FROM docker.io/library/python:3.12-slim

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# rclone für das Archiv nach Google Drive
RUN apt-get update \
    && apt-get install -y --no-install-recommends rclone ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/dagster/app

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY dagster_home/dagster.yaml ${DAGSTER_HOME}/dagster.yaml
COPY workspace.yaml .
COPY kpdw ./kpdw

EXPOSE 3000
