"""Dagster-Assets: MeteoSchweiz OGD (SwissMetNet) ins Landing laden.

Zwei Collections, je zwei Assets (Gruppe raw_meteoschweiz):
  smn_meta_landing / smn_precip_meta_landing   Stationen, Parameter, Dateninventar (3 CSVs)
  smn_data_landing / smn_precip_data_landing   Messwerte pro Station, Standard: Tageswerte «recent»

Ablage (unverändert, Originaldateinamen, plus _manifest.json pro Partition):
  /Volumes/<KPDW_CATALOG>/raw_meteoschweiz/landing/<datensatz>/load_date=YYYY-MM-DD/<datei>.csv
  datensatz = smn_meta, smn_d_recent, smn_precip_d_recent, … (siehe meteoschweiz_core.dataset_name)

Benötigte Umgebungsvariablen (siehe .env.example):
  DATABRICKS_HOST, DATABRICKS_TOKEN, KPDW_CATALOG   (MeteoSchweiz selbst braucht keinen Key)
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import os
from datetime import datetime
from typing import List
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.meteoschweiz_core import (
    COLLECTIONS,
    dataset_name,
    download,
    ensure_landing_volume,
    landing_dir,
    list_items,
    list_meta_files,
    select_data_files,
    validate_selection,
    write_partition,
)

TZ = ZoneInfo("Europe/Zurich")
GROUP = "raw_meteoschweiz"


class MeteoSchweizMetaConfig(dg.Config):
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD


class MeteoSchweizDataConfig(dg.Config):
    # t = 10 min, h = Stunde, d = Tag, m = Monat, y = Jahr
    granularities: List[str] = ["d"]
    # now = seit Mitternacht, recent = 1.1. bis gestern, historical = ganze Reihe (für Backfill)
    period: str = "recent"
    stations: List[str] = []  # leer = alle, sonst z. B. ["abo", "sma"]
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD


def _load_date(value: str) -> str:
    return value or datetime.now(TZ).date().isoformat()


def _client(catalog: str, context: dg.AssetExecutionContext):
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    if ensure_landing_volume(client, catalog):
        context.log.info(f"Schema/Volume {catalog}.raw_meteoschweiz.landing angelegt")
    return client


def _meta_asset(prefix: str, collection: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"{prefix}_meta_landing",
        key_prefix=[GROUP],
        group_name=GROUP,
        kinds={"databricks", "csv"},
        description=f"Metadaten von {collection} (Stationen, Parameter, Dateninventar), unverändert als CSV.",
    )
    def _asset(context: dg.AssetExecutionContext, config: MeteoSchweizMetaConfig) -> dg.MaterializeResult:
        catalog = os.environ["KPDW_CATALOG"]
        load_date = _load_date(config.load_date)
        directory = landing_dir(catalog, dataset_name(prefix), load_date)

        files = list_meta_files(collection)
        result = write_partition(_client(catalog, context), directory, download(files))
        context.log.info(f"{result.files} Dateien nach {directory}")
        return dg.MaterializeResult(
            metadata={
                "path": directory,
                "load_date": load_date,
                "files": result.files,
                "bytes": result.bytes,
            }
        )

    return _asset


def _data_asset(prefix: str, collection: str) -> dg.AssetsDefinition:
    @dg.asset(
        name=f"{prefix}_data_landing",
        key_prefix=[GROUP],
        group_name=GROUP,
        kinds={"databricks", "csv"},
        description=(
            f"Messwerte von {collection}, eine CSV pro Station. Standard: Tageswerte «recent» "
            "(1.1. bis gestern); Granularität, Periode und Stationen per Config."
        ),
    )
    def _asset(context: dg.AssetExecutionContext, config: MeteoSchweizDataConfig) -> dg.MaterializeResult:
        validate_selection(config.granularities, config.period)
        catalog = os.environ["KPDW_CATALOG"]
        load_date = _load_date(config.load_date)

        items = list_items(collection)
        selection = select_data_files(items, config.granularities, config.period, config.stations)
        context.log.info(f"{len(items)} Stationen im Katalog, Auswahl: { {k: len(v) for k, v in selection.items()} }")
        if not selection:
            raise dg.Failure(f"keine passenden Dateien für {config.granularities}/{config.period} in {collection}")

        client = _client(catalog, context)
        metadata: dict = {"load_date": load_date, "stations_in_catalog": len(items)}
        for key, files in sorted(selection.items()):
            g, _, period = key.partition("_")
            directory = landing_dir(catalog, dataset_name(prefix, g, period or None), load_date)
            result = write_partition(client, directory, download(files))
            context.log.info(
                f"{key}: {result.files} Dateien, {result.bytes} Bytes nach {directory}"
                + (f", {result.checksum_mismatches} Checksummen-Abweichungen" if result.checksum_mismatches else "")
            )
            metadata[f"{key}_path"] = directory
            metadata[f"{key}_files"] = result.files
            metadata[f"{key}_bytes"] = result.bytes
        return dg.MaterializeResult(metadata=metadata)

    return _asset


meteoschweiz_assets = [
    factory(prefix, collection) for prefix, collection in COLLECTIONS.items() for factory in (_meta_asset, _data_asset)
]

meteoschweiz_job = dg.define_asset_job("meteoschweiz_job", selection=dg.AssetSelection.groups(GROUP))

# Täglich 14:00: «recent» enthält dann sicher den Vortag. Startet gestoppt: erst von Hand materialisieren.
meteoschweiz_schedule = dg.ScheduleDefinition(
    job=meteoschweiz_job,
    cron_schedule="0 14 * * *",
    execution_timezone="Europe/Zurich",
)
