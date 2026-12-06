"""Dagster-Asset: Landing-Dateien älter als N Tage nach Google Drive archivieren.

Benötigte Umgebungsvariablen (siehe .env.example):
  DATABRICKS_HOST, DATABRICKS_TOKEN   Zugriff auf die Managed Volumes
  KPDW_CATALOG                        Unity-Catalog-Catalog, z. B. kpdwp
  KPDW_ARCHIVE_REMOTE                 rclone-Ziel, Standard: gdrive:kpdw-archive
  RCLONE_CONFIG_GDRIVE_*              rclone-Remote «gdrive» (Typ, Scope, Token)
"""

from __future__ import annotations

import os
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg

from kpdw.archive_core import (
    archive_partition,
    find_expired_partitions,
    human_bytes,
    landing_roots,
    summarize,
)

TZ = ZoneInfo("Europe/Zurich")


class ArchiveConfig(dg.Config):
    retention_days: int = 30
    dry_run: bool = False  # True: nur auflisten, nichts kopieren oder löschen
    delete_after_upload: bool = True


@dg.asset(
    group_name="maintenance",
    kinds={"databricks", "googledrive"},
    description="Verschiebt load_date-Partitionen älter als retention_days aus den Landing-Volumes nach Google Drive.",
)
def landing_archive(context: dg.AssetExecutionContext, config: ArchiveConfig) -> dg.MaterializeResult:
    from databricks.sdk import WorkspaceClient

    catalog = os.environ["KPDW_CATALOG"]
    remote = os.environ.get("KPDW_ARCHIVE_REMOTE", "gdrive:kpdw-archive")
    cutoff = datetime.now(TZ).date() - timedelta(days=config.retention_days)

    client = WorkspaceClient()
    roots = landing_roots(client, catalog)
    context.log.info(f"Prüfe {len(roots)} Landing-Volumes, Stichtag {cutoff} (älter wird archiviert)")

    partitions = [p for root in roots for p in find_expired_partitions(client, root, cutoff)]
    context.log.info(f"{len(partitions)} abgelaufene Partitionen gefunden")

    if config.dry_run:
        listing = "\n".join(f"- `{p.relative}`" for p in partitions) or "_keine_"
        return dg.MaterializeResult(
            metadata={
                "dry_run": True,
                "cutoff": str(cutoff),
                "partitions_found": len(partitions),
                "partitions": dg.MetadataValue.md(listing),
            }
        )

    results, failures = [], []
    with tempfile.TemporaryDirectory(prefix="kpdw-archive-") as tmp:
        for partition in partitions:
            try:
                result = archive_partition(
                    client,
                    partition,
                    remote,
                    Path(tmp),
                    delete=config.delete_after_upload,
                )
                results.append(result)
                context.log.info(
                    f"Archiviert: {partition.relative} ({result.files} Dateien, {human_bytes(result.bytes)})"
                )
            except Exception as exc:  # eine kaputte Partition soll die anderen nicht blockieren
                failures.append(partition.relative)
                context.log.error(f"Fehler bei {partition.relative}: {exc}")

    if failures:
        raise dg.Failure(
            description=f"{len(failures)} Partition(en) nicht archiviert – im Volume belassen.",
            metadata={"failed": dg.MetadataValue.md("\n".join(f"- `{f}`" for f in failures))},
        )

    return dg.MaterializeResult(
        metadata={
            "cutoff": str(cutoff),
            "remote": remote,
            "partitions_archived": len(results),
            "files_archived": sum(r.files for r in results),
            "bytes_archived": sum(r.bytes for r in results),
            "details": dg.MetadataValue.md(summarize(results) if results else "_nichts zu tun_"),
        }
    )


landing_archive_job = dg.define_asset_job("landing_archive_job", selection=[landing_archive])

# Startet bewusst gestoppt: erst im UI einmal mit dry_run testen, dann einschalten.
landing_archive_schedule = dg.ScheduleDefinition(
    job=landing_archive_job,
    cron_schedule="15 3 * * *",
    execution_timezone="Europe/Zurich",
)
