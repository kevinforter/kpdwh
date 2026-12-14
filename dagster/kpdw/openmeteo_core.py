"""Kernlogik Open-Meteo: Wetter rund um jeden Lawinenunfall aus dem Reanalyse-Archiv holen.

Quelle: Open-Meteo Historical Weather API ``https://archive-api.open-meteo.com/v1/archive``
(ERA5 / ERA5-Land, ab 1940, ohne Key; Lizenz CC BY 4.0, Quellenangabe «Open-Meteo»; Gratis-Nutzung
nicht kommerziell, Limits ca. 600 Aufrufe/Minute, 5000/Stunde, 10 000/Tag).

Pro Unfall eine Anfrage: Tageswerte vom Unfalltag und den ``DAYS_BEFORE`` Tagen davor, am Ort der
Anrisszone. Die Antwort wird unverändert zusammen mit dem Unfallschlüssel als eine JSON-Zeile abgelegt
(eine JSONL-Datei pro Lauf). Welche Unfälle fehlen, entscheidet der Aufrufer (siehe ``openmeteo.py``).

Bewusst ohne Dagster- und requests-Import, damit die Tests mit reinem pytest laufen.
"""

from __future__ import annotations

import hashlib
import io
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Callable, Iterable, Iterator

ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
USER_AGENT = "kpdw-dagster"
SCHEMA = "raw_openmeteo"
VOLUME = "landing"
DATASET = "accident_weather"

# Reanalyse beginnt am 1940-01-01; davor gibt es keine Werte.
FIRST_DAY = date(1940, 1, 1)
DAYS_BEFORE = 3
DAILY_VARIABLES = (
    "snowfall_sum",  # cm
    "precipitation_sum",  # mm
    "temperature_2m_max",  # °C
    "temperature_2m_min",
    "temperature_2m_mean",
    "wind_speed_10m_max",  # km/h
    "wind_gusts_10m_max",  # km/h
    "wind_direction_10m_dominant",  # °
)
TIMEZONE = "Europe/Zurich"

# (url, headers) -> (status, body)
HttpGet = Callable[[str, dict], "tuple[int, bytes]"]


class OpenMeteoError(RuntimeError):
    pass


def default_http_get(url: str, headers: dict, timeout: float = 60) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


@dataclass(frozen=True)
class Accident:
    accident_key: str
    avalanche_id: str | None
    accident_date: date
    latitude: float
    longitude: float
    is_fatal: bool = False


def landing_dir(catalog: str, load_date: str) -> str:
    return f"/Volumes/{catalog}/{SCHEMA}/{VOLUME}/{DATASET}/load_date={load_date}"


def accidents_sql(slf_catalog: str = "slf") -> str:
    """Unfälle mit Datum und Koordinaten, tödliche und neueste zuerst."""
    return f"""
        select accident_key, avalanche_id, cast(accident_date as string), latitude, longitude, is_fatal
        from {slf_catalog}.mart.fct_avalanche_accident
        where accident_date is not null and latitude is not null and longitude is not null
        order by is_fatal desc, accident_date desc, accident_key
    """


def parse_accident_rows(rows: Iterable[list]) -> list[Accident]:
    """Zeilen aus der Statement-API (alles Strings) in Accident umwandeln; ungültige Zeilen fallen weg."""
    out = []
    for row in rows:
        key, avalanche_id, day, lat, lon, fatal = (list(row) + [None] * 6)[:6]
        try:
            accident = Accident(
                accident_key=str(key),
                avalanche_id=avalanche_id,
                accident_date=date.fromisoformat(str(day)[:10]),
                latitude=float(lat),
                longitude=float(lon),
                is_fatal=str(fatal).lower() == "true",
            )
        except (TypeError, ValueError):
            continue
        if key:
            out.append(accident)
    return out


def select_pending(
    accidents: Iterable[Accident], done_keys: Iterable[str], max_requests: int, today: date | None = None
) -> list[Accident]:
    """Unfälle ohne Wetter, die die Reanalyse abdeckt (ab 1940 + Vorlauf, nicht in der Zukunft)."""
    done = set(done_keys)
    today = today or date.today()
    first = FIRST_DAY + timedelta(days=DAYS_BEFORE)
    pending = [a for a in accidents if a.accident_key not in done and first <= a.accident_date < today]
    return pending[: max(0, max_requests)]


def archive_url(accident: Accident) -> str:
    query = {
        "latitude": f"{accident.latitude:.5f}",
        "longitude": f"{accident.longitude:.5f}",
        "start_date": (accident.accident_date - timedelta(days=DAYS_BEFORE)).isoformat(),
        "end_date": accident.accident_date.isoformat(),
        "daily": ",".join(DAILY_VARIABLES),
        "timezone": TIMEZONE,
    }
    return f"{ARCHIVE_URL}?{urllib.parse.urlencode(query, safe=',')}"


def _get_json(url: str, http_get: HttpGet, sleep: Callable[[float], None], max_retries: int = 4) -> dict:
    headers = {"User-Agent": USER_AGENT}
    for attempt in range(max_retries + 1):
        status, body = http_get(url, headers)
        # 429 = Minuten-/Stundenlimit: länger warten; 5xx: kurz warten
        if status == 429 and attempt < max_retries:
            sleep(60 * (attempt + 1))
            continue
        if status >= 500 and attempt < max_retries:
            sleep(5 * (attempt + 1))
            continue
        break
    if status != 200:
        raise OpenMeteoError(f"HTTP {status} für {url}: {body[:200].decode('utf-8', 'replace')}")
    data = json.loads(body)
    if isinstance(data, dict) and data.get("error"):
        raise OpenMeteoError(f"Open-Meteo-Fehler für {url}: {data.get('reason')}")
    return data


def fetch_record(
    accident: Accident, *, http_get: HttpGet = default_http_get, sleep: Callable[[float], None] = time.sleep
) -> dict:
    """Eine JSON-Zeile: Unfallschlüssel, Anfrage und die unveränderte Antwort."""
    url = archive_url(accident)
    return {
        "accident_key": accident.accident_key,
        "avalanche_id": accident.avalanche_id,
        "accident_date": accident.accident_date.isoformat(),
        "latitude": accident.latitude,
        "longitude": accident.longitude,
        "days_before": DAYS_BEFORE,
        "request_url": url,
        "response": _get_json(url, http_get, sleep),
    }


def fetch_records(
    accidents: list[Accident],
    *,
    workers: int = 4,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
    on_error: Callable[[Accident, Exception], None] | None = None,
) -> Iterator[dict]:
    """Holt die Unfälle mit wenigen parallelen Anfragen. Einzelne Fehler überspringen (on_error), nicht abbrechen."""

    def one(accident: Accident) -> dict | None:
        try:
            return fetch_record(accident, http_get=http_get, sleep=sleep)
        except Exception as exc:  # noqa: BLE001 - ein kaputter Unfall soll den Lauf nicht stoppen
            if on_error:
                on_error(accident, exc)
            return None

    with ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        for record in pool.map(one, accidents):
            if record is not None:
                yield record


def to_jsonl(records: Iterable[dict]) -> bytes:
    return "".join(json.dumps(r, ensure_ascii=False, separators=(",", ":")) + "\n" for r in records).encode()


def ensure_landing_volume(client, catalog: str) -> bool:
    """Legt Schema raw_openmeteo und Volume landing an, falls sie fehlen. True, wenn etwas neu ist."""
    from databricks.sdk.service.catalog import VolumeType

    created = False
    if SCHEMA not in {s.name for s in client.schemas.list(catalog_name=catalog)}:
        client.schemas.create(name=SCHEMA, catalog_name=catalog, comment="Rohdaten Open-Meteo (Dagster)")
        created = True
    if VOLUME not in {v.name for v in client.volumes.list(catalog_name=catalog, schema_name=SCHEMA)}:
        client.volumes.create(catalog_name=catalog, schema_name=SCHEMA, name=VOLUME, volume_type=VolumeType.MANAGED)
        created = True
    return created


def write_batch(client, directory: str, batch_name: str, body: bytes, accidents: int) -> str:
    """Schreibt eine JSONL-Datei pro Lauf und ein eigenes Manifest daneben.

    Anders als bei SLF wird die Partition nicht ersetzt: mehrere Läufe am selben Tag ergänzen sich.
    """
    path = f"{directory}/{batch_name}.jsonl"
    client.files.upload(path, io.BytesIO(body), overwrite=True)
    manifest = {
        "file": f"{batch_name}.jsonl",
        "href": ARCHIVE_URL,
        "accidents": accidents,
        "bytes": len(body),
        "checksum": "sha256:" + hashlib.sha256(body).hexdigest(),
    }
    client.files.upload(
        f"{directory}/_manifest_{batch_name}.json", io.BytesIO(json.dumps(manifest, indent=1).encode()), overwrite=True
    )
    return path
