"""Kernlogik Lawinenereignisse Ausland: Euregio/Kärnten (avalanche.report) und Frankreich (ANENA).

Quellen (geprüft Dez 2026, Details in docs/lawinen-ausland.md):

- avalanche.report, JSON-API ``https://avalanche.report/api/incidents?region=<code>&seasonYear=<jahr>``
  - ``seasonYear`` ist das Startjahr der Saison (Saison 2024 = Herbst 2024 bis Sommer 2025).
  - ``region`` ist Pflicht (ohne gibt es HTTP 400). Daten gibt es für AT-07 (Tirol, ab 1992) und AT-02
    (Kärnten); IT-32-BZ und IT-32-TN liefern im Dez 2026 noch leere Listen.
  - Lizenz CC BY 4.0, ausgenommen aus LAWIS importierte Ereignisse vor dem 1.10.2026. Fair-Use-Policy:
    Massenabrufe ausserhalb der Spitzenzeiten, eindeutiger User-Agent.
- ANENA (Association Nationale pour l'Étude de la Neige et des Avalanches), Seite
  ``https://anena.org/accidents/archives-et-donnees-daccidents-davalanche-en-france/``
  - XLSX-Exporte der Unfalldatenbank (Saisons 1980/81–2022/23) und eine Tabelle der letzten Saison.
  - Optional die PDF-Jahresbilanzen (2023/24 gibt es nur als PDF).
  - Keine Lizenz angegeben: nur privat nutzen, Quelle «ANENA» nennen.
  - Die Dateinamen ändern sich bei Updates, darum werden die Links jedes Mal von der Seite gelesen.

Abgelegt wird alles unverändert über ``slf_core.write_partition`` (eine load_date-Partition plus
``_manifest.json``). Bewusst ohne Dagster- und requests-Import, damit die Tests mit reinem pytest laufen.
"""

from __future__ import annotations

import html
import json
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import date
from typing import Callable, Iterable

try:  # im Paket (Dagster) bzw. mit kpdw/ im sys.path (Tests)
    from kpdw.slf_core import HttpGet, RemoteFile, SlfError, _get
except ImportError:  # pragma: no cover
    from slf_core import HttpGet, RemoteFile, SlfError, _get

VOLUME = "landing"

# --- avalanche.report (Euregio Tirol–Südtirol–Trentino, Kärnten) --------------

EUREGIO_SCHEMA = "raw_euregio"
EUREGIO_API = "https://avalanche.report/api/incidents"
EUREGIO_REGIONS = ("AT-07", "AT-02", "IT-32-BZ", "IT-32-TN")
EUREGIO_FIRST_SEASON = 1992  # älteste Saison mit Daten (Tirol)

# --- ANENA (Frankreich) --------------------------------------------------------

ANENA_SCHEMA = "raw_anena"
ANENA_PAGE = "https://anena.org/accidents/archives-et-donnees-daccidents-davalanche-en-france/"
ANENA_UPLOADS = "https://anena.org/wp-content/uploads/"

_HREF_RE = re.compile(r'href="(?P<href>[^"]+)"', re.IGNORECASE)


class LawinenError(SlfError):
    pass


def http_get_with_retries(
    timeout: float = 60,
    retries: int = 4,
    backoff: float = 30,
    *,
    opener: Callable[..., object] = urllib.request.urlopen,
    sleep: Callable[[float], None] = time.sleep,
    log: Callable[[str], None] = lambda msg: None,
) -> HttpGet:
    """http_get wie slf_core.default_http_get, aber Netzwerkfehler (Timeout, Verbindung abgelehnt/abgebrochen)
    werden mit wachsender Pause wiederholt (30, 60, 120, 240 s). HTTP-Status gehen unverändert an den Aufrufer.

    Hintergrund: Der Pi bekam im Dez 2026 bei avalanche.report nach einigen Anfragen einen TCP-Timeout.
    """

    def http_get(url: str, headers: dict) -> tuple[int, bytes]:
        request = urllib.request.Request(url, headers=headers)
        for attempt in range(retries + 1):
            try:
                with opener(request, timeout=timeout) as response:
                    return response.status, response.read()
            except urllib.error.HTTPError as exc:
                return exc.code, exc.read()
            except (urllib.error.URLError, socket.timeout, TimeoutError, ConnectionError) as exc:
                if attempt == retries:
                    raise LawinenError(f"{url} nach {retries + 1} Versuchen nicht erreichbar: {exc}") from exc
                wait = backoff * 2**attempt
                log(f"Netzwerkfehler bei {url} ({exc}), neuer Versuch in {wait:.0f} s")
                sleep(wait)
        raise AssertionError("unreachable")

    return http_get


def landing_dir(catalog: str, schema: str, dataset: str, load_date: str) -> str:
    return f"/Volumes/{catalog}/{schema}/{VOLUME}/{dataset}/load_date={load_date}"


# --- avalanche.report ------------------------------------------------------------


def season_of(day: date) -> int:
    """Startjahr der Lawinensaison (1. Oktober bis 30. September), wie ``seasonYear`` der API."""
    return day.year if day.month >= 10 else day.year - 1


def resolve_seasons(season_from: int, season_to: int, today: date) -> list[int]:
    """0 bei season_to = laufende Saison; negative Werte = so viele Saisons vor der laufenden."""
    current = season_of(today)
    first = season_from if season_from > 0 else current + season_from
    last = season_to if season_to > 0 else current + season_to
    if first < EUREGIO_FIRST_SEASON:
        first = EUREGIO_FIRST_SEASON
    if last > current:
        last = current
    if first > last:
        raise LawinenError(f"leerer Saisonbereich {first}–{last} (laufende Saison {current})")
    return list(range(first, last + 1))


def validate_regions(regions: Iterable[str]) -> list[str]:
    wanted = list(regions) or list(EUREGIO_REGIONS)
    unknown = [r for r in wanted if not re.fullmatch(r"[A-Z]{2}(-[0-9A-Z]{1,3}){1,2}", r)]
    if unknown:
        raise LawinenError(f"ungültige Regionscodes {unknown}, z. B. {', '.join(EUREGIO_REGIONS)}")
    return wanted


def incident_files(regions: Iterable[str], seasons: Iterable[int]) -> list[RemoteFile]:
    """Eine JSON-Datei pro Region und Saison."""
    files = []
    for region in regions:
        for season in seasons:
            query = urllib.parse.urlencode({"region": region, "seasonYear": season})
            files.append(
                RemoteFile(name=f"incidents_{region}_{season}.json", href=f"{EUREGIO_API}?{query}")
            )
    return files


def check_incidents(body: bytes, remote: RemoteFile) -> int:
    """Antwort muss eine JSON-Liste sein (die API liefert bei Fehlern sonst HTML oder ein Objekt)."""
    try:
        data = json.loads(body)
    except ValueError as exc:
        raise LawinenError(f"keine JSON-Antwort für {remote.href}: {body[:120]!r}") from exc
    if not isinstance(data, list):
        raise LawinenError(f"erwartet eine Liste für {remote.href}, bekommen {type(data).__name__}")
    return len(data)


# --- ANENA -------------------------------------------------------------------------


def parse_anena_links(page_html: str, include_pdfs: bool = False) -> list[RemoteFile]:
    """XLSX-Dateien (und auf Wunsch PDFs) aus den Uploads der ANENA-Seite, in Seitenreihenfolge, ohne Duplikate."""
    suffixes = (".xlsx", ".xls", ".csv") + ((".pdf",) if include_pdfs else ())
    files, seen = [], set()
    for m in _HREF_RE.finditer(page_html):
        href = urllib.parse.urljoin(ANENA_PAGE, html.unescape(m["href"]))
        if not href.startswith(ANENA_UPLOADS) or not href.lower().endswith(suffixes) or href in seen:
            continue
        seen.add(href)
        files.append(RemoteFile(name=urllib.parse.unquote(href.rsplit("/", 1)[1]), href=href))
    return files


def anena_files(
    include_pdfs: bool = False,
    *,
    http_get: HttpGet | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> list[RemoteFile]:
    page = _get(ANENA_PAGE, http_get or http_get_with_retries(sleep=sleep), sleep).decode("utf-8", "replace")
    files = parse_anena_links(page, include_pdfs)
    if not any(f.name.lower().endswith((".xlsx", ".xls")) for f in files):
        raise LawinenError(f"keine XLSX-Links auf {ANENA_PAGE} gefunden – Seite umgebaut?")
    return files
