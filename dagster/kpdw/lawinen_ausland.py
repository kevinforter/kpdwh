"""Dagster-Assets: Lawinenereignisse aus Österreich/Euregio und Frankreich ins Landing laden.

Zwei Assets (Details und Entscheide in docs/lawinen-ausland.md):
  raw_euregio/incidents_landing        avalanche.report: Lawinenereignisse Tirol (ab 1992), Kärnten,
                                       Südtirol, Trentino; ein JSON pro Region und Saison
  raw_anena/accidents_landing          ANENA: Lawinenunfälle Frankreich als XLSX (ab 1980/81),
                                       optional die PDF-Jahresbilanzen

Ablage (unverändert, plus _manifest.json pro Partition):
  /Volumes/<KPDW_CATALOG>/raw_euregio/landing/incidents/load_date=YYYY-MM-DD/incidents_<region>_<saison>.json
  /Volumes/<KPDW_CATALOG>/raw_anena/landing/accidents/load_date=YYYY-MM-DD/<originaldateiname>.xlsx

Italien (AINEVA) bietet keine Unfalldaten an, nur Lawinenbulletins; darum hier nicht dabei.

Benötigte Umgebungsvariablen: DATABRICKS_HOST, DATABRICKS_TOKEN, KPDW_CATALOG (die Quellen brauchen keinen Key)
"""

# Kein `from __future__ import annotations`: bricht dg.Config (siehe CI-Fix vom Dez 2026).

import os
import time
from datetime import datetime
from typing import Iterable, Iterator, List, Tuple
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.lawinen_ausland_core import (
    ANENA_SCHEMA,
    EUREGIO_SCHEMA,
    VOLUME,
    anena_files,
    check_incidents,
    http_get_with_retries,
    incident_files,
    landing_dir,
    resolve_seasons,
    validate_regions,
)
from kpdw.slf_core import RemoteFile, download, ensure_landing_volume, write_partition

TZ = ZoneInfo("Europe/Zurich")


class EuregioConfig(dg.Config):
    load_date: str = ""  # leer = heute (Europe/Zurich), sonst YYYY-MM-DD
    regions: List[str] = []  # leer = AT-07, AT-02, IT-32-BZ, IT-32-TN
    # Saisons als Startjahr. Werte <= 0 zählen ab der laufenden Saison (0 = laufende, -1 = letzte).
    # Standard: laufende und zwei vorherige Saisons (12 Anfragen), weil Meldungen oft Monate später verifiziert
    # werden. Historie einmalig per Config: season_from: 1992 (gut 140 Anfragen).
    season_from: int = -2
    season_to: int = 0
    pause_seconds: float = 2.0  # Fair Use: Abstand zwischen den Anfragen
    timeout_seconds: float = 60  # pro Anfrage; Netzwerkfehler werden 4-mal wiederholt (30, 60, 120, 240 s)


class AnenaConfig(dg.Config):
    load_date: str = ""
    include_pdfs: bool = False  # auch die PDF-Jahresbilanzen (2013/14–2023/24) und die 50-Jahre-Broschüre


def _load_date(value: str) -> str:
    return value or datetime.now(TZ).date().isoformat()


def _client(context: dg.AssetExecutionContext, catalog: str, schema: str, comment: str):
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient()
    if ensure_landing_volume(client, catalog, schema=schema, volume=VOLUME, comment=comment):
        context.log.info(f"Schema/Volume {catalog}.{schema}.{VOLUME} angelegt")
    return client


def _paced(files: Iterable[RemoteFile], pause: float) -> Iterator[RemoteFile]:
    """Pause vor jeder Anfrage ausser der ersten (download() holt die Dateien erst beim Durchlaufen)."""
    for i, remote in enumerate(files):
        if i and pause > 0:
            time.sleep(pause)
        yield remote


@dg.asset(
    name="incidents_landing",
    key_prefix=[EUREGIO_SCHEMA],
    group_name=EUREGIO_SCHEMA,
    kinds={"databricks", "json"},
    description="avalanche.report: Lawinenereignisse Tirol (ab 1992), Kärnten, Südtirol, Trentino; "
    "ein JSON pro Region und Saison, unverändert. CC BY 4.0 ausser LAWIS-Importe vor 1.10.2026.",
)
def euregio_incidents_landing(context: dg.AssetExecutionContext, config: EuregioConfig) -> dg.MaterializeResult:
    load_date = _load_date(config.load_date)
    regions = validate_regions(config.regions)
    seasons = resolve_seasons(config.season_from, config.season_to, datetime.now(TZ).date())
    files = incident_files(regions, seasons)
    context.log.info(f"{len(files)} Anfragen: Regionen {regions}, Saisons {seasons[0]}–{seasons[-1]}")

    counts: dict = {}
    http_get = http_get_with_retries(timeout=config.timeout_seconds, log=context.log.warning)

    def checked() -> Iterator[Tuple[RemoteFile, bytes]]:
        for i, (remote, body) in enumerate(download(_paced(files, config.pause_seconds), http_get=http_get), 1):
            counts[remote.name] = check_incidents(body, remote)
            context.log.debug(f"{i}/{len(files)} {remote.name}: {counts[remote.name]} Ereignisse")
            yield remote, body

    catalog = os.environ["KPDW_CATALOG"]
    client = _client(context, catalog, EUREGIO_SCHEMA, "Rohdaten avalanche.report, Lawinenereignisse (Dagster)")
    directory = landing_dir(catalog, EUREGIO_SCHEMA, "incidents", load_date)
    result = write_partition(client, directory, checked())

    per_region = {r: sum(n for name, n in counts.items() if name.startswith(f"incidents_{r}_")) for r in regions}
    context.log.info(f"{result.files} Dateien, {result.bytes} Bytes nach {directory}; Ereignisse {per_region}")
    return dg.MaterializeResult(
        metadata={
            "load_date": load_date,
            "path": directory,
            "files": result.files,
            "bytes": result.bytes,
            "incidents": sum(counts.values()),
            **{f"incidents_{r}": n for r, n in per_region.items()},
        }
    )


@dg.asset(
    name="accidents_landing",
    key_prefix=[ANENA_SCHEMA],
    group_name=ANENA_SCHEMA,
    kinds={"databricks", "excel"},
    description="ANENA: Lawinenunfälle Frankreich (XLSX-Exporte der Unfalldatenbank ab 1980/81 und Tabelle "
    "der letzten Saison), Links werden jedes Mal von der Seite gelesen. Optional PDF-Jahresbilanzen.",
)
def anena_accidents_landing(context: dg.AssetExecutionContext, config: AnenaConfig) -> dg.MaterializeResult:
    load_date = _load_date(config.load_date)
    files = anena_files(config.include_pdfs)
    context.log.info(f"{len(files)} Dateien auf der ANENA-Seite: {[f.name for f in files]}")

    catalog = os.environ["KPDW_CATALOG"]
    client = _client(context, catalog, ANENA_SCHEMA, "Rohdaten ANENA, Lawinenunfälle Frankreich (Dagster)")
    directory = landing_dir(catalog, ANENA_SCHEMA, "accidents", load_date)
    http_get = http_get_with_retries(log=context.log.warning)
    result = write_partition(client, directory, download(_paced(files, 1.0), http_get=http_get))
    context.log.info(f"{result.files} Dateien, {result.bytes} Bytes nach {directory}")
    return dg.MaterializeResult(
        metadata={"load_date": load_date, "path": directory, "files": result.files, "bytes": result.bytes}
    )


lawinen_ausland_assets = [euregio_incidents_landing, anena_accidents_landing]

lawinen_ausland_job = dg.define_asset_job(
    "lawinen_ausland_job", selection=dg.AssetSelection.assets(*lawinen_ausland_assets)
)

# Wöchentlich Montag 04:15: Unfalldaten ändern sich langsam, und avalanche.report wünscht Massenabrufe
# ausserhalb der Spitzenzeiten. Startet gestoppt: erst von Hand materialisieren.
lawinen_ausland_schedule = dg.ScheduleDefinition(
    job=lawinen_ausland_job, cron_schedule="15 4 * * 1", execution_timezone="Europe/Zurich"
)
