"""Kernlogik für REST Countries (API v5): alle Länder seitenweise holen und unverändert ablegen.

- API: ``GET https://api.restcountries.com/countries/v5?limit=..&offset=..``
  mit ``Authorization: Bearer <key>``. Antwort: ``{"data": {"objects": [...], "meta": {...}}}``.
- Die alte API (v3.1) ist abgeschaltet und liefert nur noch ``countries.version_deprecated``.
- Jede Seite wird als Rohbytes gespeichert (ELT: keine Transformation hier, erst in dbt).

Bewusst ohne Dagster- und requests-Import, damit die Tests mit reinem pytest laufen.
"""

from __future__ import annotations

import json
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Callable

BASE_URL = "https://api.restcountries.com/countries/v5"
USER_AGENT = "kpdw-dagster"

# (url, headers) -> (status, body)
HttpGet = Callable[[str, dict], "tuple[int, bytes]"]


class RestCountriesError(RuntimeError):
    pass


def default_http_get(url: str, headers: dict, timeout: float = 30) -> tuple[int, bytes]:
    request = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:  # 4xx/5xx: Status und Body an den Aufrufer geben
        return exc.code, exc.read()


@dataclass(frozen=True)
class Page:
    offset: int
    count: int
    body: bytes  # unveränderte API-Antwort

    @property
    def filename(self) -> str:
        return f"countries_offset={self.offset:04d}.json"


def landing_dir(catalog: str, load_date: str, dataset: str = "countries") -> str:
    return f"/Volumes/{catalog}/raw_restcountries/landing/{dataset}/load_date={load_date}"


def _error_message(status: int, body: bytes) -> str:
    try:
        errors = json.loads(body).get("errors") or []
        detail = "; ".join(f"{e.get('code')}: {e.get('message')}" for e in errors)
    except (ValueError, AttributeError):
        detail = body[:200].decode("utf-8", "replace")
    return f"HTTP {status} – {detail or 'ohne Details'}"


def fetch_all_pages(
    api_key: str,
    *,
    limit: int = 100,
    max_pages: int = 50,
    max_retries: int = 3,
    http_get: HttpGet = default_http_get,
    sleep: Callable[[float], None] = time.sleep,
) -> tuple[list[Page], int]:
    """Holt alle Seiten. Gibt (Seiten, total laut API) zurück.

    Bricht ab, wenn die API einen Fehler meldet, die Demo-Daten liefert
    oder die Anzahl Länder nicht zu ``meta.total`` passt.
    """
    if not api_key:
        raise RestCountriesError("RESTCOUNTRIES_API_KEY fehlt")
    headers = {"Authorization": f"Bearer {api_key}", "Accept": "application/json", "User-Agent": USER_AGENT}

    pages: list[Page] = []
    offset, total = 0, None
    for _ in range(max_pages):
        url = f"{BASE_URL}?{urllib.parse.urlencode({'limit': limit, 'offset': offset})}"
        for attempt in range(max_retries + 1):
            status, body = http_get(url, headers)
            if status == 429 and attempt < max_retries:  # max. 20 Requests / 10 s
                sleep(10)
                continue
            break
        if status != 200:
            raise RestCountriesError(_error_message(status, body))

        data = json.loads(body).get("data") or {}
        if "_demo" in data:
            raise RestCountriesError("API liefert Demo-Daten: echten Key in RESTCOUNTRIES_API_KEY setzen")
        objects, meta = data.get("objects", []), data.get("meta", {})
        total = meta.get("total", total)
        pages.append(Page(offset=offset, count=len(objects), body=body))

        offset += len(objects)
        if not meta.get("more") or not objects:
            break
        sleep(0.5)
    else:
        raise RestCountriesError(f"mehr als {max_pages} Seiten – Abbruch, bitte prüfen")

    fetched = sum(p.count for p in pages)
    if total is not None and fetched != total:
        raise RestCountriesError(f"{fetched} Länder geholt, API meldet total={total}")
    return pages, fetched if total is None else total


def ensure_landing_volume(client, catalog: str, schema: str = "raw_restcountries", volume: str = "landing") -> bool:
    """Legt Schema und Managed Volume an, falls sie fehlen. True, wenn etwas neu angelegt wurde."""
    from databricks.sdk.service.catalog import VolumeType

    created = False
    if schema not in {s.name for s in client.schemas.list(catalog_name=catalog)}:
        client.schemas.create(name=schema, catalog_name=catalog, comment="Rohdaten REST Countries (Dagster)")
        created = True
    if volume not in {v.name for v in client.volumes.list(catalog_name=catalog, schema_name=schema)}:
        client.volumes.create(
            catalog_name=catalog, schema_name=schema, name=volume, volume_type=VolumeType.MANAGED
        )
        created = True
    return created


def write_partition(client, directory: str, pages: list[Page]) -> int:
    """Schreibt die Seiten in die load_date-Partition. Ein zweiter Lauf am selben Tag ersetzt sie.

    Gibt die Anzahl geschriebener Bytes zurück.
    """
    import io

    try:
        existing = [e.path for e in client.files.list_directory_contents(directory) if not e.is_directory]
    except Exception:  # Ordner existiert noch nicht
        existing = []
    keep = {f"{directory}/{p.filename}" for p in pages}
    for path in existing:
        if path.rstrip("/") not in keep:
            client.files.delete(path)  # Reste eines früheren Laufs mit mehr Seiten

    written = 0
    for page in pages:
        client.files.upload(f"{directory}/{page.filename}", io.BytesIO(page.body), overwrite=True)
        written += len(page.body)
    return written
