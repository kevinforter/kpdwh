"""Kernlogik für MeteoSchweiz OGD (SwissMetNet): Dateien über die STAC-API finden und unverändert ablegen.

- STAC-API: ``https://data.geo.admin.ch/api/stac/v1/collections/<collection>``
  - Collection-Assets: Metadaten (``*_meta_stations.csv``, ``*_meta_parameters.csv``, ``*_meta_datainventory.csv``)
  - Items (eins pro Station, ``/items?limit=..``, Blättern über den ``next``-Link):
    Assets ``ogd-smn_<station>_<granularität>[_<periode>[_<jahr>-<jahr>]].csv``
- Granularität: ``t`` (10 min), ``h`` (Stunde), ``d`` (Tag), ``m`` (Monat), ``y`` (Jahr).
- Periode (nur t/h/d): ``now`` (seit Mitternacht), ``recent`` (1.1. bis gestern),
  ``historical`` (ganze Messreihe; bei t/h in Jahrzehnt-Dateien). m und y gibt es nur als eine Datei.
- Keine Auth nötig. Die CSVs werden als Rohbytes gespeichert (ELT: Transformation erst in dbt).

Bewusst ohne Dagster- und requests-Import, damit die Tests mit reinem pytest laufen.
"""

from __future__ import annotations

import hashlib
import io
import json
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Callable, Iterable, Iterator

STAC_BASE = "https://data.geo.admin.ch/api/stac/v1"
USER_AGENT = "kpdw-dagster"
SCHEMA = "raw_meteoschweiz"
VOLUME = "landing"
MANIFEST = "_manifest.json"  # Unterstrich: Spark/Auto Loader ignorieren die Datei beim Lesen

# Kurzname (Ordner im Landing) -> STAC-Collection
COLLECTIONS = {
    "smn": "ch.meteoschweiz.ogd-smn",
    "smn_precip": "ch.meteoschweiz.ogd-smn-precip",
}
GRANULARITIES = ("t", "h", "d", "m", "y")
PERIODS = ("now", "recent", "historical")
_WITHOUT_PERIOD = {"m", "y"}

ASSET_RE = re.compile(
    r"^ogd-smn(?:-precip)?_(?P<station>[a-z0-9]+)_(?P<granularity>[thdmy])"
    r"(?:_(?P<period>now|recent|historical)(?:_(?P<decade>\d{4}-\d{4}))?)?\.csv$"
)

# (url, headers) -> (status, body)
HttpGet = Callable[[str, dict], "tuple[int, bytes]"]


class MeteoSchweizError(RuntimeError):
    pass


def default_http_get(url: str, headers: dict, timeout: float = 60) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:  # 4xx/5xx: Status und Body an den Aufrufer geben
        return exc.code, exc.read()


@dataclass(frozen=True)
class RemoteFile:
    name: str  # Dateiname = Asset-Key, z. B. ogd-smn_abo_d_recent.csv
    href: str
    station: str | None = None  # None bei Collection-Metadaten
    checksum: str | None = None  # STAC file:checksum (Multihash, 1220… = SHA-256)
    updated: str | None = None


def landing_dir(catalog: str, dataset: str, load_date: str) -> str:
    return f"/Volumes/{catalog}/{SCHEMA}/{VOLUME}/{dataset}/load_date={load_date}"


def dataset_name(prefix: str, granularity: str | None = None, period: str | None = None) -> str:
    """Ordnername im Landing: smn_meta, smn_d_recent, smn_precip_h_historical, smn_m …"""
    if granularity is None:
        return f"{prefix}_meta"
    if granularity in _WITHOUT_PERIOD:
        return f"{prefix}_{granularity}"
    return f"{prefix}_{granularity}_{period}"


def validate_selection(granularities: Iterable[str], period: str) -> None:
    unknown = [g for g in granularities if g not in GRANULARITIES]
    if unknown:
        raise MeteoSchweizError(f"unbekannte Granularität {unknown}, erlaubt: {', '.join(GRANULARITIES)}")
    if period not in PERIODS:
        raise MeteoSchweizError(f"unbekannte Periode {period!r}, erlaubt: {', '.join(PERIODS)}")


def _get(url: str, http_get: HttpGet, sleep: Callable[[float], None], max_retries: int = 3) -> bytes:
    headers = {"User-Agent": USER_AGENT}
    for attempt in range(max_retries + 1):
        status, body = http_get(url, headers)
        if (status == 429 or status >= 500) and attempt < max_retries:
            sleep(5 * (attempt + 1))
            continue
        break
    if status != 200:
        raise MeteoSchweizError(f"HTTP {status} für {url}: {body[:200].decode('utf-8', 'replace')}")
    return body


def _get_json(url: str, http_get: HttpGet, sleep: Callable[[float], None]) -> dict:
    return json.loads(_get(url, http_get, sleep))


def _remote_file(key: str, asset: dict, station: str | None) -> RemoteFile:
    return RemoteFile(
        name=key,
        href=asset["href"],
        station=station,
        checksum=asset.get("file:checksum"),
        updated=asset.get("updated"),
    )


def list_meta_files(
    collection: str, *, http_get: HttpGet = default_http_get, sleep: Callable[[float], None] = time.sleep
) -> list[RemoteFile]:
    """Die Metadaten-CSVs einer Collection (Stationen, Parameter, Dateninventar)."""
    data = _get_json(f"{STAC_BASE}/collections/{collection}", http_get, sleep)
    files = [
        _remote_file(key, asset, None)
        for key, asset in sorted((data.get("assets") or {}).items())
        if key.endswith(".csv")
    ]
    if not files:
        raise MeteoSchweizError(f"keine Metadaten-CSVs in {collection} gefunden")
    return files


def list_items(
    collection: str,
    *,
    limit: int = 100,
    max_pages: int = 20,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
) -> list[dict]:
    """Alle Items (= Stationen) einer Collection, über den ``next``-Link geblättert."""
    url: str | None = f"{STAC_BASE}/collections/{collection}/items?{urllib.parse.urlencode({'limit': limit})}"
    items: list[dict] = []
    for _ in range(max_pages):
        page = _get_json(url, http_get, sleep)
        items.extend(page.get("features") or [])
        url = next((link["href"] for link in page.get("links", []) if link.get("rel") == "next"), None)
        if not url:
            break
    else:
        raise MeteoSchweizError(f"mehr als {max_pages} Seiten Items in {collection} – Abbruch, bitte prüfen")
    if not items:
        raise MeteoSchweizError(f"keine Stationen in {collection} gefunden")
    return items


def select_data_files(
    items: Iterable[dict],
    granularities: Iterable[str],
    period: str,
    stations: Iterable[str] = (),
) -> dict[str, list[RemoteFile]]:
    """Wählt pro Datensatz (z. B. ``d_recent``) die passenden Station-Dateien aus.

    Rückgabe: {(granularität, periode)-Schlüssel wie "d_recent" oder "m": [RemoteFile, …]}
    """
    wanted = set(granularities)
    only = {s.lower() for s in stations}
    selected: dict[str, list[RemoteFile]] = {}
    for item in items:
        station = item.get("id", "").lower()
        if only and station not in only:
            continue
        for key, asset in sorted((item.get("assets") or {}).items()):
            match = ASSET_RE.match(key)
            if not match or match["granularity"] not in wanted:
                continue
            g = match["granularity"]
            if g not in _WITHOUT_PERIOD and match["period"] != period:
                continue
            selection = g if g in _WITHOUT_PERIOD else f"{g}_{period}"
            selected.setdefault(selection, []).append(_remote_file(key, asset, station))
    return selected


def sha256_multihash(body: bytes) -> str:
    """STAC ``file:checksum``-Format: 0x12 (SHA-256), 0x20 (32 Bytes), dann der Hash als Hex."""
    return "1220" + hashlib.sha256(body).hexdigest()


def download(
    files: Iterable[RemoteFile],
    *,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
) -> Iterator[tuple[RemoteFile, bytes]]:
    """Lädt die Dateien nacheinander (Generator, damit nie alles gleichzeitig im RAM liegt)."""
    for remote in files:
        yield remote, _get(remote.href, http_get, sleep)


def _already_exists(exc: Exception) -> bool:
    """Databricks meldet «existiert schon» je nach Objekt als AlreadyExists, ResourceAlreadyExists oder BadRequest."""
    return type(exc).__name__ in {"AlreadyExists", "ResourceAlreadyExists"} or "already exists" in str(exc).lower()


def _create(create: Callable[[], object]) -> bool:
    """Ruft create() auf. False statt Fehler, wenn ein paralleler Lauf das Objekt eben angelegt hat."""
    try:
        create()
    except Exception as exc:
        if _already_exists(exc):
            return False
        raise
    return True


def ensure_landing_volume(client, catalog: str, schema: str = SCHEMA, volume: str = VOLUME) -> bool:
    """Legt Schema und Managed Volume an, falls sie fehlen. True, wenn etwas neu angelegt wurde.

    Idempotent auch bei parallel laufenden Assets: «already exists» zwischen Prüfung und Anlegen wird ignoriert.
    """
    from databricks.sdk.service.catalog import VolumeType

    created = False
    if schema not in {s.name for s in client.schemas.list(catalog_name=catalog)}:
        created |= _create(
            lambda: client.schemas.create(
                name=schema, catalog_name=catalog, comment="Rohdaten MeteoSchweiz OGD (Dagster)"
            )
        )
    if volume not in {v.name for v in client.volumes.list(catalog_name=catalog, schema_name=schema)}:
        created |= _create(
            lambda: client.volumes.create(
                catalog_name=catalog, schema_name=schema, name=volume, volume_type=VolumeType.MANAGED
            )
        )
    return created


@dataclass
class SyncResult:
    files: int = 0
    bytes: int = 0
    checksum_mismatches: int = 0  # Datei hat sich zwischen Katalog und Download geändert (bei now/recent normal)
    deleted: int = 0


def write_partition(client, directory: str, downloads: Iterable[tuple[RemoteFile, bytes]]) -> SyncResult:
    """Schreibt Datei für Datei in die load_date-Partition, danach ``_manifest.json``.

    Ein zweiter Lauf am selben Tag ersetzt die Partition: Dateien, die nicht mehr dazugehören, werden gelöscht.
    """
    try:
        existing = {e.path.rstrip("/") for e in client.files.list_directory_contents(directory) if not e.is_directory}
    except Exception:  # Ordner existiert noch nicht
        existing = set()

    result, manifest, written = SyncResult(), [], set()
    for remote, body in downloads:
        path = f"{directory}/{remote.name}"
        client.files.upload(path, io.BytesIO(body), overwrite=True)
        sha = sha256_multihash(body)
        if remote.checksum and remote.checksum.lower() != sha:
            result.checksum_mismatches += 1
        manifest.append(
            {
                "file": remote.name,
                "station": remote.station,
                "href": remote.href,
                "bytes": len(body),
                "checksum": sha,
                "stac_checksum": remote.checksum,
                "stac_updated": remote.updated,
            }
        )
        written.add(path)
        result.files += 1
        result.bytes += len(body)

    if not manifest:
        raise MeteoSchweizError(f"keine Dateien für {directory} – nichts geschrieben")

    manifest_path = f"{directory}/{MANIFEST}"
    client.files.upload(manifest_path, io.BytesIO(json.dumps(manifest, indent=1).encode()), overwrite=True)
    written.add(manifest_path)

    for path in sorted(existing - written):  # Reste eines früheren Laufs am selben Tag
        client.files.delete(path)
        result.deleted += 1
    return result
