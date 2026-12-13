"""Dagster-Assets: SLF-Datenservice (Schnee, Lawinen) ins Landing laden.

Sechs Assets in der Gruppe raw_slf (Details und Entscheide in docs/slf.md):
  stations_landing              IMIS- und Messfeld-Stationen (2 CSVs)
  live_measurements_landing     Live-API: IMIS 30-min-Werte und Niederschlag (24 h), Tageswerte (7 Tage), Messfelder
  bulletin_landing              Lawinenbulletin CAAML v5, neueste Ausgaben (Backfill per Config)
  imis_archive_landing          IMIS-Tageswerte daily_snow.csv; Halbstundenwerte pro Station nur per Config
  study_plot_archive_landing    manuelle Messfelder, ganze Reihe aller Stationen (all-stations.csv)
  avalanche_accidents_landing   Lawinenunfälle seit 1970/71 und tödliche seit 1936/37 (EnviDat)

Ablage (unverändert, Originaldateinamen, plus _manifest.json pro Partition):
  /Volumes/<KPDW_CATALOG>/raw_slf/landing/<datensatz>/load_date=YYYY-MM-DD/<datei>

Benötigte Umgebungsvariablen: DATABRICKS_HOST, DATABRICKS_TOKEN, KPDW_CATALOG (SLF selbst braucht keinen Key)
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import os
from datetime import datetime
from itertools import chain
from typing import Dict, Iterable, List, Tuple
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.slf_core import (
    ENVIDAT_PACKAGES,
    IMIS_DAILY_SNOW,
    STUDY_PLOT_ALL,
    RemoteFile,
    bulletin_files,
    download,
    ensure_landing_volume,
    envidat_files,
    is_empty_bulletin_page,
    landing_dir,
    list_imis_station_files,
    live_files,
    single_file,
    station_files,
    validate_bulletin,
    write_partition,
)

TZ = ZoneInfo("Europe/Zurich")
GROUP = "raw_slf"


class SlfConfig(dg.Config):
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD


class SlfLiveConfig(SlfConfig):
    datasets: List[str] = []  # leer = alle Endpunkte, z. B. ["imis_measurements_24h"]


class SlfBulletinConfig(SlfConfig):
    languages: List[str] = ["de"]  # de, fr, it, en
    formats: List[str] = ["json"]  # json (CAAML v5), geojson (mit Polygonen der Regionen)
    limit: int = 10  # Ausgaben pro Seite (morgens und abends je eine)
    pages: int = 1  # Backfill: mehr Seiten = weiter zurück, stoppt bei der ersten leeren Seite


class SlfImisArchiveConfig(SlfConfig):
    daily_snow: bool = True  # daily_snow.csv, ~55 MB, alle Stationen
    # Halbstundenwerte pro Station (~25–50 MB je Datei, alle zusammen ~10 GB): [] = keine, ["*"] = alle
    by_station: List[str] = []
    include_pluvio: bool = True  # auch <CODE>_pluvio.csv (Niederschlag)


def _load_date(value: str) -> str:
    return value or datetime.now(TZ).date().isoformat()


def _client(catalog: str, context: dg.AssetExecutionContext):
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    if ensure_landing_volume(client, catalog):
        context.log.info(f"Schema/Volume {catalog}.{GROUP}.landing angelegt")
    return client


def _write_downloads(
    context: dg.AssetExecutionContext,
    load_date: str,
    downloads: Dict[str, Iterable[Tuple[RemoteFile, bytes]]],
) -> dg.MaterializeResult:
    """downloads: Datensatz -> (Generator von) (Datei, Inhalt); geladen wird erst beim Schreiben."""
    catalog = os.environ["KPDW_CATALOG"]
    client = _client(catalog, context)
    metadata: dict = {"load_date": load_date}
    for dataset, items in downloads.items():
        directory = landing_dir(catalog, dataset, load_date)
        result = write_partition(client, directory, items)
        context.log.info(f"{dataset}: {result.files} Dateien, {result.bytes} Bytes nach {directory}")
        metadata[f"{dataset}_path"] = directory
        metadata[f"{dataset}_files"] = result.files
        metadata[f"{dataset}_bytes"] = result.bytes
    return dg.MaterializeResult(metadata=metadata)


def _write_datasets(
    context: dg.AssetExecutionContext, load_date: str, datasets: Dict[str, List[RemoteFile]]
) -> dg.MaterializeResult:
    return _write_downloads(context, load_date, {dataset: download(files) for dataset, files in datasets.items()})


def _asset(name: str, description: str, kinds: set):
    return dg.asset(
        name=name, key_prefix=[GROUP], group_name=GROUP, kinds={"databricks", *kinds}, description=description
    )


@_asset("stations_landing", "IMIS-Stationen und manuelle Messfelder (stations.csv), unverändert.", {"csv"})
def stations_landing(context: dg.AssetExecutionContext, config: SlfConfig) -> dg.MaterializeResult:
    return _write_datasets(context, _load_date(config.load_date), station_files())


@_asset(
    "live_measurements_landing",
    "Live-API measurement-api.slf.ch: IMIS 30-min-Werte und Niederschlag der letzten 24 h, "
    "IMIS-Tageswerte der letzten 7 Tage, Messfelder der letzten 24 h (JSON).",
    {"json"},
)
def live_measurements_landing(context: dg.AssetExecutionContext, config: SlfLiveConfig) -> dg.MaterializeResult:
    return _write_datasets(context, _load_date(config.load_date), live_files(config.datasets))


@_asset(
    "bulletin_landing",
    "Lawinenbulletin (CAAML v5) über bulletin-list, neueste Ausgaben zuerst; Backfill über pages.",
    {"json"},
)
def bulletin_landing(context: dg.AssetExecutionContext, config: SlfBulletinConfig) -> dg.MaterializeResult:
    validate_bulletin(config.languages, config.formats, config.limit, config.pages)
    # Pro Sprache blättern, bis eine Seite leer ist (Ende der Historie); alle Sprachen in einen Ordner pro Format.
    downloads = {
        f"bulletin_{fmt}": chain.from_iterable(
            download(bulletin_files(lang, fmt, config.limit, config.pages), stop_when=is_empty_bulletin_page)
            for lang in config.languages
        )
        for fmt in config.formats
    }
    return _write_downloads(context, _load_date(config.load_date), downloads)


@_asset(
    "imis_archive_landing",
    "IMIS-Archiv measurement-data.slf.ch: Tageswerte aller Stationen (daily_snow.csv); "
    "Halbstundenwerte pro Station nur per Config (by_station).",
    {"csv"},
)
def imis_archive_landing(context: dg.AssetExecutionContext, config: SlfImisArchiveConfig) -> dg.MaterializeResult:
    datasets: Dict[str, List[RemoteFile]] = {}
    if config.daily_snow:
        datasets["imis_daily_snow"] = single_file(IMIS_DAILY_SNOW)
    if config.by_station:
        files = list_imis_station_files(config.by_station, config.include_pluvio)
        context.log.info(f"{len(files)} Stationsdateien, laut Liste {sum(f.size or 0 for f in files)} Bytes")
        datasets["imis_by_station"] = files
    if not datasets:
        raise dg.Failure("nichts ausgewählt: daily_snow ist aus und by_station leer")
    return _write_datasets(context, _load_date(config.load_date), datasets)


@_asset(
    "study_plot_archive_landing",
    "Manuelle Messfelder (HS, HN_1D, HNW_1D), ganze Reihe aller Stationen (all-stations.csv, ~90 MB).",
    {"csv"},
)
def study_plot_archive_landing(context: dg.AssetExecutionContext, config: SlfConfig) -> dg.MaterializeResult:
    return _write_datasets(
        context, _load_date(config.load_date), {"study_plot_measurements": single_file(STUDY_PLOT_ALL)}
    )


@_asset(
    "avalanche_accidents_landing",
    "Lawinenunfälle Schweiz seit 1970/71 und tödliche Lawinenunfälle seit 1936/37 (EnviDat, alle CSV-Ressourcen).",
    {"csv"},
)
def avalanche_accidents_landing(context: dg.AssetExecutionContext, config: SlfConfig) -> dg.MaterializeResult:
    datasets = {dataset: envidat_files(package) for dataset, package in ENVIDAT_PACKAGES.items()}
    return _write_datasets(context, _load_date(config.load_date), datasets)


slf_daily_assets = [live_measurements_landing, bulletin_landing]
slf_weekly_assets = [stations_landing, imis_archive_landing, study_plot_archive_landing, avalanche_accidents_landing]
slf_assets = [*slf_daily_assets, *slf_weekly_assets]

slf_daily_job = dg.define_asset_job("slf_daily_job", selection=dg.AssetSelection.assets(*slf_daily_assets))
slf_weekly_job = dg.define_asset_job("slf_weekly_job", selection=dg.AssetSelection.assets(*slf_weekly_assets))

# Täglich 18:30: Abendbulletin (17:00) ist draussen, Live-Werte decken die letzten 24 h ab.
# Wöchentlich Montag 07:00: Stationen, Archiv-Dumps (ganze Reihen) und Unfälle ändern sich langsam.
# Beide starten gestoppt: erst von Hand materialisieren.
slf_daily_schedule = dg.ScheduleDefinition(
    job=slf_daily_job, cron_schedule="30 18 * * *", execution_timezone="Europe/Zurich"
)
slf_weekly_schedule = dg.ScheduleDefinition(
    job=slf_weekly_job, cron_schedule="0 7 * * 1", execution_timezone="Europe/Zurich"
)
