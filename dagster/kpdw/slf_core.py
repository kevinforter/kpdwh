"""Kernlogik für den SLF-Datenservice: offene Dateien und API-Antworten finden und unverändert ablegen.

Quellen (alle ohne Registrierung, Lizenz CC BY 4.0, Quellenangabe «SLF»):

- Messdaten-Archiv (Apache-Verzeichnislisten, täglich nachgeführt), ``https://measurement-data.slf.ch``
  - ``/imis/stations.csv``, ``/study-plot/stations.csv``                  Stationen
  - ``/imis/data/daily_snow_values/daily_snow.csv``                       IMIS-Tageswerte HS/HN_1D, alle Stationen
  - ``/imis/data/by_station/<CODE>.csv`` und ``<CODE>_pluvio.csv``        IMIS-Halbstundenwerte, ganze Reihe (~10 GB)
  - ``/study-plot/data/all-stations.csv``                                 manuelle Messfelder, alle Stationen
- Live-API ``https://measurement-api.slf.ch/public/api/...`` (JSON, letzte 24 h bzw. 1/3/7 Tage)
- Lawinenbulletin CAAML ``https://aws.slf.ch/api/bulletin-list/caaml/<lang>/<json|geojson>?limit=&offset=``
- Lawinenunfälle auf EnviDat (CKAN): ``https://www.envidat.ch/api/action/package_show?id=<paket>``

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

DATA_BASE = "https://measurement-data.slf.ch"
API_BASE = "https://measurement-api.slf.ch/public/api"
BULLETIN_BASE = "https://aws.slf.ch/api"
ENVIDAT_API = "https://www.envidat.ch/api/action"
USER_AGENT = "kpdw-dagster"
SCHEMA = "raw_slf"
VOLUME = "landing"
MANIFEST = "_manifest.json"  # Unterstrich: Spark/Auto Loader ignorieren die Datei beim Lesen

# Datensatz (Ordner im Landing) -> Datei im Messdaten-Archiv
STATION_FILES = {
    "imis_stations": f"{DATA_BASE}/imis/stations.csv",
    "study_plot_stations": f"{DATA_BASE}/study-plot/stations.csv",
}
IMIS_DAILY_SNOW = f"{DATA_BASE}/imis/data/daily_snow_values/daily_snow.csv"
IMIS_BY_STATION = f"{DATA_BASE}/imis/data/by_station/"
STUDY_PLOT_ALL = f"{DATA_BASE}/study-plot/data/all-stations.csv"

# Datensatz -> Pfad der Live-API (period_in_days nur wo die API es kennt: 1, 3 oder 7)
LIVE_ENDPOINTS = {
    "imis_measurements_24h": "imis/measurements",
    "imis_precipitation_24h": "imis/measurements-precipitation",
    "imis_daily_snow_api": "imis/daily-snow?period_in_days=7",
    "study_plot_measurements_24h": "study-plot/measurements",
}

# Datensatz -> EnviDat-Paket
ENVIDAT_PACKAGES = {
    "avalanche_accidents": "avalanche-accidents-in-switzerland-since-1970-71",
    "fatal_avalanche_accidents": "fatal-avalanche-accidents-in-switzerland-since-1936-37",
}

BULLETIN_LANGUAGES = ("de", "fr", "it", "en")
BULLETIN_FORMATS = ("json", "geojson")

# Zeile im Apache-Autoindex: <a href="ADE2.csv">ADE2.csv</a>   09-Dec-2026 08:30   6676651
_INDEX_RE = re.compile(
    r'<a href="(?P<href>[^"?/]+\.csv)">[^<]*</a>\s+(?P<modified>\d{2}-[A-Za-z]{3}-\d{4} \d{2}:\d{2})\s+(?P<size>\d+)'
)
_STATION_FILE_RE = re.compile(r"^(?P<station>[A-Z0-9]+?)(?P<pluvio>_pluvio)?\.csv$")

# (url, headers) -> (status, body)
HttpGet = Callable[[str, dict], "tuple[int, bytes]"]


class SlfError(RuntimeError):
    pass


def default_http_get(url: str, headers: dict, timeout: float = 300) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:  # 4xx/5xx: Status und Body an den Aufrufer geben
        return exc.code, exc.read()


@dataclass(frozen=True)
class RemoteFile:
    name: str  # Dateiname im Landing
    href: str
    station: str | None = None
    modified: str | None = None  # laut Quelle (Verzeichnisliste bzw. EnviDat last_modified)
    size: int | None = None  # laut Quelle, None wenn unbekannt


def landing_dir(catalog: str, dataset: str, load_date: str) -> str:
    return f"/Volumes/{catalog}/{SCHEMA}/{VOLUME}/{dataset}/load_date={load_date}"


def _get(url: str, http_get: HttpGet, sleep: Callable[[float], None], max_retries: int = 3) -> bytes:
    headers = {"User-Agent": USER_AGENT}
    for attempt in range(max_retries + 1):
        status, body = http_get(url, headers)
        if (status == 429 or status >= 500) and attempt < max_retries:
            sleep(5 * (attempt + 1))
            continue
        break
    if status != 200:
        raise SlfError(f"HTTP {status} für {url}: {body[:200].decode('utf-8', 'replace')}")
    return body


def _get_json(url: str, http_get: HttpGet, sleep: Callable[[float], None]):
    return json.loads(_get(url, http_get, sleep))


# --- Messdaten-Archiv --------------------------------------------------------


def station_files() -> dict[str, list[RemoteFile]]:
    return {dataset: [RemoteFile(name=href.rsplit("/", 1)[1], href=href)] for dataset, href in STATION_FILES.items()}


def single_file(href: str) -> list[RemoteFile]:
    return [RemoteFile(name=href.rsplit("/", 1)[1], href=href)]


def parse_index(html: str, base: str) -> list[RemoteFile]:
    """CSV-Dateien aus einer Apache-Verzeichnisliste (Name, Änderungsdatum, Grösse)."""
    files = []
    for m in _INDEX_RE.finditer(html):
        name = urllib.parse.unquote(m["href"])
        station = _STATION_FILE_RE.match(name)
        files.append(
            RemoteFile(
                name=name,
                href=urllib.parse.urljoin(base, m["href"]),
                station=station["station"] if station else None,
                modified=m["modified"],
                size=int(m["size"]),
            )
        )
    return files


def list_imis_station_files(
    stations: Iterable[str] = ("*",),
    include_pluvio: bool = True,
    *,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
) -> list[RemoteFile]:
    """IMIS-Halbstundenwerte pro Station aus ``by_station/``. ``["*"]`` = alle Stationen."""
    wanted = {s.upper() for s in stations}
    html = _get(IMIS_BY_STATION, http_get, sleep).decode("utf-8", "replace")
    files = parse_index(html, IMIS_BY_STATION)
    if not files:
        raise SlfError(f"keine CSV-Dateien in {IMIS_BY_STATION} gefunden – Format der Verzeichnisliste geändert?")
    selected = [
        f
        for f in files
        if ("*" in wanted or (f.station or "").upper() in wanted)
        and (include_pluvio or not f.name.endswith("_pluvio.csv"))
    ]
    missing = sorted(wanted - {"*"} - {(f.station or "").upper() for f in files})
    if missing:
        raise SlfError(f"unbekannte IMIS-Stationen {missing}")
    return selected


# --- Live-API ----------------------------------------------------------------


def live_files(datasets: Iterable[str] = ()) -> dict[str, list[RemoteFile]]:
    """Ein JSON pro Endpunkt der Live-API. Leer = alle Endpunkte."""
    wanted = list(datasets) or list(LIVE_ENDPOINTS)
    unknown = [d for d in wanted if d not in LIVE_ENDPOINTS]
    if unknown:
        raise SlfError(f"unbekannte Live-Datensätze {unknown}, erlaubt: {', '.join(LIVE_ENDPOINTS)}")
    return {d: [RemoteFile(name=f"{d}.json", href=f"{API_BASE}/{LIVE_ENDPOINTS[d]}")] for d in wanted}


# --- Lawinenbulletin ---------------------------------------------------------


def validate_bulletin(languages: Iterable[str], formats: Iterable[str], limit: int, pages: int) -> None:
    bad_lang = [x for x in languages if x not in BULLETIN_LANGUAGES]
    if bad_lang:
        raise SlfError(f"unbekannte Sprache {bad_lang}, erlaubt: {', '.join(BULLETIN_LANGUAGES)}")
    bad_fmt = [x for x in formats if x not in BULLETIN_FORMATS]
    if bad_fmt:
        raise SlfError(f"unbekanntes Format {bad_fmt}, erlaubt: {', '.join(BULLETIN_FORMATS)}")
    if limit < 1 or pages < 1:
        raise SlfError("limit und pages müssen mindestens 1 sein")


def bulletin_files(language: str, fmt: str, limit: int = 10, pages: int = 1) -> list[RemoteFile]:
    """Bulletin-Liste (neueste zuerst), eine Datei pro Seite. Mehrere Seiten = Backfill der Historie."""
    files = []
    for page in range(pages):
        query = urllib.parse.urlencode({"limit": limit, "offset": page * limit})
        files.append(
            RemoteFile(
                name=f"bulletins_{language}_{fmt}_offset{page * limit:05d}.json",
                href=f"{BULLETIN_BASE}/bulletin-list/caaml/{language}/{fmt}?{query}",
            )
        )
    return files


def is_empty_bulletin_page(body: bytes) -> bool:
    """Ende der Historie: leere Liste bzw. Collections ohne Bulletins/Features."""
    try:
        data = json.loads(body)
    except ValueError:
        return False
    if not isinstance(data, list):
        return False
    return all(not (c.get("bulletins") or c.get("features")) for c in data if isinstance(c, dict))


# --- EnviDat (Lawinenunfälle) ------------------------------------------------


def envidat_files(
    package: str,
    *,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
) -> list[RemoteFile]:
    """Alle CSV-Ressourcen eines EnviDat-Pakets (CKAN ``package_show``)."""
    url = f"{ENVIDAT_API}/package_show?{urllib.parse.urlencode({'id': package})}"
    data = _get_json(url, http_get, sleep)
    if not data.get("success"):
        raise SlfError(f"EnviDat package_show für {package} nicht erfolgreich: {str(data.get('error'))[:200]}")
    files = []
    for res in data["result"].get("resources") or []:
        href = res.get("url") or ""
        name = urllib.parse.unquote(href.rsplit("/", 1)[-1])
        if (res.get("format") or "").lower() != "csv" and not name.lower().endswith(".csv"):
            continue
        files.append(
            RemoteFile(
                name=name,
                href=href,
                modified=res.get("last_modified") or res.get("metadata_modified"),
                size=res.get("size") if isinstance(res.get("size"), int) else None,
            )
        )
    if not files:
        raise SlfError(f"keine CSV-Ressourcen im EnviDat-Paket {package}")
    return files


# --- Download und Ablage -----------------------------------------------------


def download(
    files: Iterable[RemoteFile],
    *,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
    stop_when: Callable[[bytes], bool] | None = None,
) -> Iterator[tuple[RemoteFile, bytes]]:
    """Lädt die Dateien nacheinander (Generator, damit nie alles gleichzeitig im RAM liegt).

    ``stop_when(body)`` True: diese und alle weiteren Dateien auslassen (z. B. leere Bulletin-Seite).
    """
    for remote in files:
        body = _get(remote.href, http_get, sleep)
        if stop_when and stop_when(body):
            return
        yield remote, body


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


def ensure_landing_volume(
    client,
    catalog: str,
    schema: str = SCHEMA,
    volume: str = VOLUME,
    comment: str = "Rohdaten SLF-Datenservice (Dagster)",
) -> bool:
    """Legt Schema und Managed Volume an, falls sie fehlen. True, wenn etwas neu angelegt wurde.

    Idempotent auch bei parallel laufenden Assets: «already exists» zwischen Prüfung und Anlegen wird ignoriert.
    """
    from databricks.sdk.service.catalog import VolumeType

    created = False
    if schema not in {s.name for s in client.schemas.list(catalog_name=catalog)}:
        created |= _create(
            lambda: client.schemas.create(name=schema, catalog_name=catalog, comment=comment)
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
        manifest.append(
            {
                "file": remote.name,
                "station": remote.station,
                "href": remote.href,
                "bytes": len(body),
                "checksum": "sha256:" + hashlib.sha256(body).hexdigest(),
                "source_modified": remote.modified,
                "source_size": remote.size,
            }
        )
        written.add(path)
        result.files += 1
        result.bytes += len(body)

    if not manifest:
        raise SlfError(f"keine Dateien für {directory} – nichts geschrieben")

    manifest_path = f"{directory}/{MANIFEST}"
    client.files.upload(manifest_path, io.BytesIO(json.dumps(manifest, indent=1).encode()), overwrite=True)
    written.add(manifest_path)

    for path in sorted(existing - written):  # Reste eines früheren Laufs am selben Tag
        client.files.delete(path)
        result.deleted += 1
    return result
