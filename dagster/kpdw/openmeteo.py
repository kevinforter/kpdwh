"""Dagster-Asset: Open-Meteo-Wetter rund um jeden Lawinenunfall ins Landing laden.

Asset raw_openmeteo/accident_weather_landing (Details: docs/openmeteo.md):
  - liest die Unfälle aus slf.mart.fct_avalanche_accident (SQL Warehouse),
  - lässt die weg, die schon Wetter haben (openmeteo.stg.accident_weather und das Landing),
  - holt pro Unfall die Tageswerte vom Unfalltag und den 3 Tagen davor (Open-Meteo-Archiv, ab 1940),
  - schreibt eine JSONL-Datei pro Lauf: /Volumes/<KPDW_CATALOG>/raw_openmeteo/landing/accident_weather/load_date=…/

Inkrementell: Jeder Lauf holt höchstens max_requests Unfälle (tödliche zuerst). Der wöchentliche Lauf
ergänzt neue Unfälle und arbeitet einen allfälligen Rest ab.

Benötigte Umgebungsvariablen: DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_HTTP_PATH, KPDW_CATALOG
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import os
from datetime import datetime
from typing import List, Set
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.openmeteo_core import (
    DATASET,
    SCHEMA,
    VOLUME,
    accidents_sql,
    ensure_landing_volume,
    fetch_records,
    landing_dir,
    parse_accident_rows,
    select_pending,
    to_jsonl,
    write_batch,
)

TZ = ZoneInfo("Europe/Zurich")
GROUP = "raw_openmeteo"


class OpenMeteoAccidentConfig(dg.Config):
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD
    max_requests: int = 3000  # Unfälle pro Lauf (Gratis-Limit: 5000/Stunde, 10 000/Tag)
    workers: int = 4  # parallele Anfragen
    slf_catalog: str = "slf"  # Data Product mit mart.fct_avalanche_accident
    openmeteo_catalog: str = "openmeteo"  # Data Product mit stg.accident_weather (schon geholte Unfälle)


def _warehouse_id() -> str:
    http_path = os.environ.get("DATABRICKS_HTTP_PATH", "").rstrip("/")
    if "/warehouses/" not in http_path:
        raise dg.Failure("DATABRICKS_HTTP_PATH fehlt oder zeigt nicht auf ein SQL Warehouse (/sql/1.0/warehouses/<id>)")
    return http_path.rsplit("/", 1)[1]


def _query(client, warehouse_id: str, sql: str) -> List[list]:
    """SQL auf dem Warehouse ausführen und alle Zeilen holen (Werte als Strings)."""
    from databricks.sdk.service.sql import StatementState

    response = client.statement_execution.execute_statement(
        statement=sql, warehouse_id=warehouse_id, wait_timeout="50s"
    )
    while response.status and response.status.state in (StatementState.PENDING, StatementState.RUNNING):
        response = client.statement_execution.get_statement(response.statement_id)
    if not response.status or response.status.state != StatementState.SUCCEEDED:
        error = response.status.error.message if response.status and response.status.error else "unbekannt"
        raise RuntimeError(f"SQL fehlgeschlagen: {error}")

    rows = list((response.result and response.result.data_array) or [])
    next_chunk = response.result.next_chunk_index if response.result else None
    while next_chunk is not None:
        chunk = client.statement_execution.get_statement_result_chunk_n(response.statement_id, next_chunk)
        rows.extend(chunk.data_array or [])
        next_chunk = chunk.next_chunk_index
    return rows


def _done_keys(context: dg.AssetExecutionContext, client, warehouse_id: str, catalog: str, openmeteo_catalog: str) -> Set[str]:
    """Unfälle, deren Wetter schon in stg oder (noch nicht verarbeitet) im Landing liegt."""
    keys: Set[str] = set()
    sources = {
        "stg": f"select accident_key from {openmeteo_catalog}.stg.accident_weather",
        "landing": (
            "select distinct accident_key from read_files("
            f"'/Volumes/{catalog}/{SCHEMA}/{VOLUME}/{DATASET}/load_date=*/*.jsonl', "
            "format => 'json', schema => 'accident_key string')"
        ),
    }
    for name, sql in sources.items():
        try:
            found = {row[0] for row in _query(client, warehouse_id, sql) if row and row[0]}
        except Exception as exc:  # erster Lauf: Tabelle bzw. Dateien gibt es noch nicht
            context.log.info(f"{name}: keine bisherigen Unfälle ({str(exc)[:120]})")
            continue
        context.log.info(f"{name}: {len(found)} Unfälle haben schon Wetter")
        keys |= found
    return keys


@dg.asset(
    name="accident_weather_landing",
    key_prefix=[GROUP],
    group_name=GROUP,
    kinds={"databricks", "json"},
    deps=[dg.AssetKey(["slf", "mart", "fct_avalanche_accident"])],
    description="Open-Meteo-Archiv (ERA5, ab 1940): Tageswerte Neuschnee, Niederschlag, Temperatur und Wind "
    "vom Unfalltag und den 3 Tagen davor, pro Lawinenunfall (JSONL).",
)
def accident_weather_landing(
    context: dg.AssetExecutionContext, config: OpenMeteoAccidentConfig
) -> dg.MaterializeResult:
    from databricks.sdk import WorkspaceClient

    catalog = os.environ["KPDW_CATALOG"]
    load_date = config.load_date or datetime.now(TZ).date().isoformat()
    client = WorkspaceClient()
    warehouse_id = _warehouse_id()

    if ensure_landing_volume(client, catalog):
        context.log.info(f"Schema/Volume {catalog}.{SCHEMA}.{VOLUME} angelegt")

    accidents = parse_accident_rows(_query(client, warehouse_id, accidents_sql(config.slf_catalog)))
    done = _done_keys(context, client, warehouse_id, catalog, config.openmeteo_catalog)
    pending = select_pending(accidents, done, config.max_requests)
    context.log.info(f"{len(accidents)} Unfälle mit Koordinaten, {len(pending)} werden jetzt geholt")

    metadata = {"load_date": load_date, "accidents_total": len(accidents), "accidents_requested": len(pending)}
    if not pending:
        return dg.MaterializeResult(metadata={**metadata, "accidents_written": 0})

    errors: List[str] = []
    records = list(
        fetch_records(
            pending,
            workers=config.workers,
            on_error=lambda a, exc: errors.append(f"{a.accident_key}: {str(exc)[:200]}"),
        )
    )
    for message in errors[:20]:
        context.log.warning(message)
    if not records:
        raise dg.Failure(f"Keine Antwort von Open-Meteo ({len(errors)} Fehler)")

    directory = landing_dir(catalog, load_date)
    batch = "accident_weather_" + datetime.now(TZ).strftime("%H%M%S")
    path = write_batch(client, directory, batch, to_jsonl(records), len(records))
    context.log.info(f"{len(records)} Unfälle nach {path}, {len(errors)} Fehler")

    return dg.MaterializeResult(
        metadata={**metadata, "accidents_written": len(records), "errors": len(errors), "path": path}
    )


openmeteo_assets = [accident_weather_landing]

openmeteo_job = dg.define_asset_job("openmeteo_job", selection=dg.AssetSelection.assets(*openmeteo_assets))

# Montag 09:00, nach slf_weekly_job (07:00) und dessen dbt-Lauf: neue Unfälle bekommen ihr Wetter.
# Startet gestoppt: erst von Hand materialisieren.
openmeteo_schedule = dg.ScheduleDefinition(
    job=openmeteo_job, cron_schedule="0 9 * * 1", execution_timezone="Europe/Zurich"
)
