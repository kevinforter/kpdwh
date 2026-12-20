"""dbt-Projekt (transform/) als Dagster-Assets: Data Products meteoschweiz, slf, openmeteo, euregio, anena und
lawinenunfaelle (Unfälle CH/AT/FR aus den Marts von slf, euregio und anena).

- Jedes dbt-Modell und jeder Seed wird ein Asset mit Key <catalog>/<schema>/<tabelle>,
  z. B. meteoschweiz/mart/fct_weather_daily, gruppiert nach Data Product (Gruppe meteoschweiz bzw. slf).
- Die dbt-Sources heissen wie die raw-Assets (raw_meteoschweiz/smn_data_landing …), dadurch hängt die
  Lineage direkt an den Landing-Assets.
- Gerechnet wird auf dem Databricks SQL Warehouse; Dagster schickt nur `dbt build`.
- Sensoren: Nach einem erfolgreichen Rohdaten-Job startet der dbt-Job des Produkts (beide starten gestoppt).
- meteoschweiz_historical_backfill_job: lädt die MeteoSchweiz-Historie (…_d_historical) in Batches in stg und
  mart nach (dbt run-operation backfill_meteoschweiz_historical). Nach einem historical-Backfill der raw-Assets
  von Hand starten.

Benötigte Umgebungsvariablen: DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH, KPDW_CATALOG
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import json
import os
from pathlib import Path
from typing import Any, List, Mapping, Optional

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from kpdw.lawinen_ausland import lawinen_ausland_job
from kpdw.meteoschweiz import meteoschweiz_job
from kpdw.openmeteo import openmeteo_job
from kpdw.slf import slf_daily_job, slf_weekly_job

# Im Image liegt das Projekt unter /opt/dagster/transform, im Repo unter <root>/transform.
DBT_PROJECT_DIR = Path(os.environ.get("KPDW_DBT_PROJECT_DIR", Path(__file__).resolve().parents[2] / "transform"))

dbt_project = DbtProject(project_dir=DBT_PROJECT_DIR, profiles_dir=DBT_PROJECT_DIR)
# Nur bei `dagster dev`: manifest.json neu erzeugen. Im Image erledigt das `dbt parse` beim Build.
dbt_project.prepare_if_dev()

DATA_PRODUCTS = ("meteoschweiz", "slf", "openmeteo", "euregio", "anena", "lawinenunfaelle")


class KpdwDbtTranslator(DagsterDbtTranslator):
    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> dg.AssetKey:
        if dbt_resource_props["resource_type"] == "source":
            # Default [source_name, table] = Key des raw-Assets aus Dagster
            return super().get_asset_key(dbt_resource_props)
        return dg.AssetKey(
            [dbt_resource_props["database"], dbt_resource_props["schema"], dbt_resource_props["alias"]]
        )

    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> Optional[str]:
        database = dbt_resource_props.get("database")
        return database if database in DATA_PRODUCTS else "dbt"


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=KpdwDbtTranslator())
def kpdw_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


dbt_resource = DbtCliResource(project_dir=dbt_project)

meteoschweiz_dbt_job = dg.define_asset_job(
    "meteoschweiz_dbt_job", selection=dg.AssetSelection.groups("meteoschweiz")
)
slf_dbt_job = dg.define_asset_job("slf_dbt_job", selection=dg.AssetSelection.groups("slf"))
openmeteo_dbt_job = dg.define_asset_job("openmeteo_dbt_job", selection=dg.AssetSelection.groups("openmeteo"))
# Euregio und ANENA kommen aus demselben Rohdaten-Job (lawinen_ausland_job), darum ein gemeinsamer dbt-Job.
lawinen_ausland_dbt_job = dg.define_asset_job(
    "lawinen_ausland_dbt_job", selection=dg.AssetSelection.groups("euregio", "anena")
)
# Lawinenunfälle CH/AT/FR: hat keine Rohdaten, sondern liest die Marts von slf, euregio und anena.
lawinenunfaelle_dbt_job = dg.define_asset_job(
    "lawinenunfaelle_dbt_job", selection=dg.AssetSelection.groups("lawinenunfaelle")
)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[meteoschweiz_job],
    request_job=meteoschweiz_dbt_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Startet dbt für das Data Product meteoschweiz nach einem erfolgreichen meteoschweiz_job.",
)
def meteoschweiz_dbt_after_raw(context: dg.RunStatusSensorContext):
    return dg.RunRequest(run_key=context.dagster_run.run_id)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[slf_daily_job, slf_weekly_job],
    request_job=slf_dbt_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Startet dbt für das Data Product slf nach einem erfolgreichen slf_daily_job oder slf_weekly_job.",
)
def slf_dbt_after_raw(context: dg.RunStatusSensorContext):
    return dg.RunRequest(run_key=context.dagster_run.run_id)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[openmeteo_job],
    request_job=openmeteo_dbt_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Startet dbt für das Data Product openmeteo nach einem erfolgreichen openmeteo_job.",
)
def openmeteo_dbt_after_raw(context: dg.RunStatusSensorContext):
    return dg.RunRequest(run_key=context.dagster_run.run_id)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[lawinen_ausland_job],
    request_job=lawinen_ausland_dbt_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Startet dbt für die Data Products euregio und anena nach einem erfolgreichen lawinen_ausland_job.",
)
def lawinen_ausland_dbt_after_raw(context: dg.RunStatusSensorContext):
    return dg.RunRequest(run_key=context.dagster_run.run_id)


@dg.run_status_sensor(
    run_status=dg.DagsterRunStatus.SUCCESS,
    monitored_jobs=[slf_dbt_job, lawinen_ausland_dbt_job],
    request_job=lawinenunfaelle_dbt_job,
    default_status=dg.DefaultSensorStatus.STOPPED,
    description="Baut lawinenunfaelle neu, nachdem slf_dbt_job oder lawinen_ausland_dbt_job erfolgreich lief.",
)
def lawinenunfaelle_dbt_after_upstream(context: dg.RunStatusSensorContext):
    return dg.RunRequest(run_key=context.dagster_run.run_id)


class MeteoSchweizBackfillConfig(dg.Config):
    batch_size: int = 15  # Stationsdateien pro Merge; kleiner, wenn das Warehouse trotzdem abbricht
    networks: List[str] = ["smn", "smn_precip"]


@dg.op(description="MeteoSchweiz-Historie in Batches in meteoschweiz.stg.measurements_daily und mart.fct_weather_daily mergen.")
def meteoschweiz_historical_backfill(
    context: dg.OpExecutionContext, config: MeteoSchweizBackfillConfig, dbt: DbtCliResource
) -> None:
    args = json.dumps({"batch_size": config.batch_size, "networks": config.networks})
    invocation = dbt.cli(
        ["run-operation", "backfill_meteoschweiz_historical", "--args", args], manifest=dbt_project.manifest_path
    )
    for event in invocation.stream_raw_events():
        message = event.raw_event.get("info", {}).get("msg")
        if message:
            context.log.info(message)


@dg.job(description="MeteoSchweiz-Historie nachladen (nach dem historical-Backfill der raw-Assets, im Januar wiederholen).")
def meteoschweiz_historical_backfill_job():
    meteoschweiz_historical_backfill()
