"""Kernlogik für das Archivieren alter Landing-Partitionen.

Ablauf pro abgelaufener Partition (Ordner ``load_date=YYYY-MM-DD``):
  1. Dateien aus dem Managed Volume in ein temporäres Verzeichnis laden
  2. per rclone nach Google Drive kopieren
  3. per ``rclone check --one-way`` prüfen, dass alles angekommen ist
  4. erst dann im Volume löschen (Dateien, danach leere Ordner)

Bewusst ohne Dagster-Import, damit sich die Logik mit einem Fake-Client testen lässt.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Callable, Iterable, Sequence

LOAD_DATE_RE = re.compile(r"^load_date=(\d{4}-\d{2}-\d{2})$")
VOLUMES_PREFIX = "/Volumes/"

RunCmd = Callable[[Sequence[str]], None]


def default_run_cmd(cmd: Sequence[str]) -> None:
    subprocess.run(list(cmd), check=True, capture_output=True, text=True)


@dataclass(frozen=True)
class Partition:
    path: str  # z. B. /Volumes/kpdwp/raw_acled/landing/events/load_date=2026-10-01
    load_date: date

    @property
    def relative(self) -> str:
        """Pfad ohne ``/Volumes/`` – so wird er auch im Archiv abgelegt."""
        return self.path[len(VOLUMES_PREFIX):] if self.path.startswith(VOLUMES_PREFIX) else self.path.lstrip("/")


@dataclass
class PartitionResult:
    partition: Partition
    files: int = 0
    bytes: int = 0
    deleted: bool = False


@dataclass
class _Listing:
    files: list[tuple[str, int]] = field(default_factory=list)  # (pfad, grösse)
    dirs: list[str] = field(default_factory=list)  # Unterordner, tiefste zuletzt angehängt


def _name(entry) -> str:
    return entry.name or entry.path.rstrip("/").rsplit("/", 1)[-1]


def landing_roots(client, catalog: str, schema_prefix: str = "raw_", volume_name: str = "landing") -> list[str]:
    """Alle ``/Volumes/<catalog>/raw_*/landing``, die tatsächlich existieren."""
    roots = []
    for schema in client.schemas.list(catalog_name=catalog):
        if not schema.name.startswith(schema_prefix):
            continue
        volumes = {v.name for v in client.volumes.list(catalog_name=catalog, schema_name=schema.name)}
        if volume_name in volumes:
            roots.append(f"{VOLUMES_PREFIX}{catalog}/{schema.name}/{volume_name}")
    return sorted(roots)


def find_expired_partitions(client, root: str, cutoff: date) -> list[Partition]:
    """Sucht rekursiv nach ``load_date=``-Ordnern, deren Datum vor ``cutoff`` liegt.

    In gefundene ``load_date``-Ordner wird nicht weiter abgestiegen.
    """
    expired: list[Partition] = []
    stack = [root.rstrip("/")]
    while stack:
        current = stack.pop()
        for entry in client.files.list_directory_contents(current):
            if not entry.is_directory:
                continue
            path = entry.path.rstrip("/")
            match = LOAD_DATE_RE.match(_name(entry))
            if match:
                try:
                    load_date = date.fromisoformat(match.group(1))
                except ValueError:
                    continue  # ungültiges Datum: lieber liegen lassen
                if load_date < cutoff:
                    expired.append(Partition(path=path, load_date=load_date))
            else:
                stack.append(path)
    return sorted(expired, key=lambda p: (p.path))


def _list_recursive(client, directory: str) -> _Listing:
    listing = _Listing()
    stack = [directory]
    while stack:
        current = stack.pop()
        for entry in client.files.list_directory_contents(current):
            path = entry.path.rstrip("/")
            if entry.is_directory:
                listing.dirs.append(path)
                stack.append(path)
            else:
                listing.files.append((path, entry.file_size or 0))
    return listing


def archive_partition(
    client,
    partition: Partition,
    remote: str,
    workdir: Path,
    *,
    delete: bool = True,
    run_cmd: RunCmd = default_run_cmd,
) -> PartitionResult:
    """Archiviert eine Partition nach ``<remote>/<relativer Pfad>`` und löscht sie danach im Volume."""
    result = PartitionResult(partition=partition)
    listing = _list_recursive(client, partition.path)
    local_dir = workdir / partition.relative
    local_dir.mkdir(parents=True, exist_ok=True)

    try:
        for path, size in listing.files:
            target = local_dir / path[len(partition.path) + 1:]
            target.parent.mkdir(parents=True, exist_ok=True)
            response = client.files.download(path)
            with target.open("wb") as fh:
                shutil.copyfileobj(response.contents, fh)
            result.files += 1
            result.bytes += size or target.stat().st_size

        dest = f"{remote.rstrip('/')}/{partition.relative}"
        run_cmd(["rclone", "copy", str(local_dir), dest])
        # bricht mit Fehler ab, falls im Archiv etwas fehlt oder abweicht -> dann wird nichts gelöscht
        run_cmd(["rclone", "check", str(local_dir), dest, "--one-way"])

        if delete:
            for path, _ in listing.files:
                client.files.delete(path)
            # tiefste Ordner zuerst, zum Schluss die Partition selbst
            for directory in sorted(listing.dirs, key=lambda d: d.count("/"), reverse=True):
                client.files.delete_directory(directory)
            client.files.delete_directory(partition.path)
            result.deleted = True
    finally:
        shutil.rmtree(local_dir, ignore_errors=True)

    return result


def human_bytes(n: int) -> str:
    size = float(n)
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if size < 1024 or unit == "TB":
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{n} B"


def summarize(results: Iterable[PartitionResult]) -> str:
    lines = ["| Partition | Dateien | Grösse | gelöscht |", "|---|---:|---:|:---:|"]
    for r in results:
        lines.append(
            f"| `{r.partition.relative}` | {r.files} | {human_bytes(r.bytes)} | {'✓' if r.deleted else '–'} |"
        )
    return "\n".join(lines)
