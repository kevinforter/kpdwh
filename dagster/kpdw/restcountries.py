"""Dagster-Asset: REST Countries (API v5) als erste Quelle ins Landing laden.

Ablage (unverändert, eine Datei pro API-Seite):
  /Volumes/<KPDW_CATALOG>/raw_restcountries/landing/countries/load_date=YYYY-MM-DD/countries_offset=0000.json

Benötigte Umgebungsvariablen (siehe .env.example):
  DATABRICKS_HOST, DATABRICKS_TOKEN, KPDW_CATALOG
  RESTCOUNTRIES_API_KEY   Key von restcountries.com (Gratis-Konto reicht)
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import os
from datetime import datetime
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.restcountries_core import ensure_landing_volume, fetch_all_pages, landing_dir, write_partition

TZ = ZoneInfo("Europe/Zurich")


class RestCountriesConfig(dg.Config):
    page_limit: int = 100  # Gratis-Plan: max. 100 pro Seite
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD


@dg.asset(
    key_prefix=["raw_restcountries"],
    group_name="raw_restcountries",
    kinds={"databricks", "json"},
    description="Alle Länder von REST Countries v5, unverändert als JSON-Seiten im Landing-Volume.",
)
def countries_landing(context: dg.AssetExecutionContext, config: RestCountriesConfig) -> dg.MaterializeResult:
    from databricks.sdk import WorkspaceClient

    catalog = os.environ["KPDW_CATALOG"]
    api_key = os.environ.get("RESTCOUNTRIES_API_KEY", "")
    load_date = config.load_date or datetime.now(TZ).date().isoformat()
    directory = landing_dir(catalog, load_date)

    pages, total = fetch_all_pages(api_key, limit=config.page_limit)
    context.log.info(f"{total} Länder in {len(pages)} Seiten geholt")

    client = WorkspaceClient()
    if ensure_landing_volume(client, catalog):
        context.log.info(f"Schema/Volume {catalog}.raw_restcountries.landing angelegt")
    written = write_partition(client, directory, pages)
    context.log.info(f"Geschrieben nach {directory}")

    return dg.MaterializeResult(
        metadata={
            "path": directory,
            "load_date": load_date,
            "countries": total,
            "files": len(pages),
            "bytes": written,
        }
    )


restcountries_job = dg.define_asset_job("restcountries_job", selection=[countries_landing])

# Täglich 02:30, startet gestoppt: erst einmal von Hand materialisieren, dann im UI einschalten.
restcountries_schedule = dg.ScheduleDefinition(
    job=restcountries_job,
    cron_schedule="30 2 * * *",
    execution_timezone="Europe/Zurich",
)
