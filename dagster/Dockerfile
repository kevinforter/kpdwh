# Build-Kontext ist das Repo-Root (wegen transform/): docker build -f dagster/Dockerfile .
FROM docker.io/library/python:3.12-slim

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false

# rclone für das Archiv nach Google Drive
RUN apt-get update \
    && apt-get install -y --no-install-recommends rclone ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/dagster/app

COPY dagster/requirements.txt .
RUN pip install -r requirements.txt

COPY dagster/dagster_home/dagster.yaml ${DAGSTER_HOME}/dagster.yaml
COPY dagster/workspace.yaml .
COPY dagster/kpdw ./kpdw

# dbt-Projekt; manifest.json beim Build erzeugen (braucht keine Verbindung, Profil hat Platzhalter)
COPY transform /opt/dagster/transform
RUN cd /opt/dagster/transform && dbt parse --profiles-dir . && rm -rf logs

EXPOSE 3000
