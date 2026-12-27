"""Dagster-Assets: Mart-Tabellen nach MotherDuck kopieren, damit AvaDash dort statt auf Databricks liest.

- Ein Asset pro Mart-Tabelle: motherduck/<datenbank>/<data product>/<tabelle>, Gruppe motherduck, direkt hinter dem
  dbt-Asset <data product>/mart/<tabelle>. Die Liste kommt aus dem dbt-Manifest.
- Sensor motherduck_after_dbt (startet gestoppt): kopiert nach einem erfolgreichen dbt-Job nur die Marts der
  Data Products dieses Jobs. Das Warehouse läuft dann ohnehin noch.
- Eigener Job statt Teil der dbt-Jobs: Fällt MotherDuck aus, laufen dbt und die Folge-Sensoren trotzdem weiter.

Details, Datenbanken und Lizenztrennung: docs/motherduck.md

Benötigte Umgebungsvariablen: DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH, MOTHERDUCK_TOKEN
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import json
import os
import tempfile
from pathlib import Path

import dagster as dg

from kpdw.motherduck_core import connect_motherduck, download, marts_from_manifest, upload
from kpdw.transform import (
    dbt_project,
    lawinen_ausland_dbt_job,
    lawinenunfaelle_dbt_job,
    meteoschweiz_dbt_job,
    meteoschweiz_historical_backfill_job,
    openmeteo_dbt_job,
    slf_dbt_job,
)

GROUP = "motherduck"

TABLES = {
    dg.AssetKey(["motherduck", t.database, t.product, t.name]): t
    for t in marts_from_manifest(json.loads(Path(dbt_project.manifest_path).read_text()))
}

# dbt-Job -> Data Products, deren Marts er neu baut
PRODUCTS_BY_JOB = {
    meteoschweiz_dbt_job.name: ("meteoschweiz",),
    meteoschweiz_historical_backfill_job.name: ("meteoschweiz",),
    slf_dbt_job.name: ("slf",),
    openmeteo_dbt_job.name: ("openmeteo",),
    lawinen_ausland_dbt_job.name: ("euregio", "anena"),
    lawinenunfaelle_dbt_job.name: ("lawinenunfaelle",),
}


def _env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise dg.Failure(f"Umgebungsvariable {name} fehlt (dagster/.env)", allow_retries=False)
    return value


@dg.multi_asset(
    specs=[
        dg.AssetSpec(key, deps=[dg.AssetKey([t.product, "mart", t.name])], group_name=GROUP, skippable=True)
        for key, t in TABLES.items()
    ],
    can_subset=True,
    retry_policy=dg.RetryPolicy(max_retries=2, delay=60),
)
def motherduck_marts(context: dg.AssetExecutionContext):
    """Gewählte Mart-Tabellen aus Databricks laden und in MotherDuck ersetzen."""
    from databricks import sql

    token = _env("MOTHERDUCK_TOKEN")
    host = _env("DATABRICKS_HOST").replace("https://", "").strip("/")
    selected = [(key, t) for key, t in TABLES.items() if key in context.selected_asset_keys]
    errors = []

    with tempfile.TemporaryDirectory(prefix="motherduck_") as tmp:
        files = []
        with sql.connect(
            server_hostname=host, http_path=_env("DATABRICKS_HTTP_PATH"), access_token=_env("DATABRICKS_TOKEN")
        ) as connection, connection.cursor() as cursor:
            for key, table in selected:
                try:
                    files.append((key, table, download(cursor, table, Path(tmp))))
                except Exception as err:  # eine kaputte Tabelle soll die anderen nicht aufhalten
                    errors.append(f"{table.source}: {err}")

        # Ab hier braucht es das Warehouse nicht mehr.
        con = connect_motherduck(token)
        try:
            for key, table, path in files:
                try:
                    rows = upload(con, table, path)
                except Exception as err:
                    errors.append(f"{table.target}: {err}")
                    continue
                context.log.info(f"{table.target}: {rows} Zeilen")
                yield dg.MaterializeResult(asset_key=key, metadata={"dagster/row_count": rows})
        finally:
            con.close()

    if errors:
        raise dg.Failure("Nicht kopiert (MotherDuck behält dort den letzten Stand):\n" + "\n".join(errors))


motherduck_export_job = dg.define_asset_job(
    "motherduck_export_job", selection=dg.AssetSelection.groups(GROUP), description="Alle Marts nach MotherDuck."
)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[
        meteoschweiz_dbt_job, meteoschweiz_historical_backfill_job, slf_dbt_job, openmeteo_dbt_job,
        lawinen_ausland_dbt_job, lawinenunfaelle_dbt_job,
    ],
    request_job=motherduck_export_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Kopiert nach einem erfolgreichen dbt-Job die Marts seiner Data Products nach MotherDuck.",
)
def motherduck_after_dbt(context: dg.RunStatusSensorContext):
    products = PRODUCTS_BY_JOB[context.dagster_run.job_name]
    return dg.RunRequest(
        run_key=context.dagster_run.run_id,
        asset_selection=[key for key, t in TABLES.items() if t.product in products],
    )
