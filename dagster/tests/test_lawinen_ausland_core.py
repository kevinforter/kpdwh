import json
import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from lawinen_ausland_core import (  # noqa: E402
    ANENA_PAGE,
    EUREGIO_API,
    LawinenError,
    RemoteFile,
    anena_files,
    check_incidents,
    http_get_with_retries,
    incident_files,
    landing_dir,
    parse_anena_links,
    resolve_seasons,
    season_of,
    validate_regions,
)

# Ausschnitt der echten ANENA-Seite (Dez 2026), gekürzt
ANENA_HTML = """<p><a href="https://anena.org/wp-content/uploads/2025/11/Tableau-Accidents-2024-2025-Site-Internet.xlsx">
Tableau mis à jour (12/11/2025) des accidents d’avalanche de la saison 2024-2025</a></p>
<a href="https://anena.org/wp-content/uploads/2026/03/Accidents-Avalanche-1980-1990-ANENA-BD-Sphinx-maj20240320-Internet.xlsx">1980-1990</a>
<a href="https://anena.org/wp-content/uploads/2026/03/Accidents-Avalanche-1980-1990-ANENA-BD-Sphinx-maj20240320-Internet.xlsx">doppelt</a>
<a href="https://anena.org/wp-content/uploads/2025/02/Bilan-accidentologie-avalanche_2324.pdf">Bilan 23/24</a>
<a href="https://example.org/fremd.xlsx">fremd</a>
<a href="/wp-content/uploads/2024/03/Bilan_Accidents_20222023.pdf">relativ</a>
<a href="https://anena.org/boutique/">Shop</a>
"""


def fake_http(routes):
    calls = []

    def http_get(url, headers):
        calls.append(url)
        assert headers["User-Agent"] == "kpdw-dagster"
        if url not in routes:
            return 404, b"not found"
        body = routes[url]
        return 200, body.encode() if isinstance(body, str) else body

    return http_get, calls


def test_season_of_starts_in_october():
    assert season_of(date(2024, 11, 23)) == 2024
    assert season_of(date(2025, 2, 28)) == 2024
    assert season_of(date(2025, 9, 30)) == 2024
    assert season_of(date(2025, 10, 1)) == 2025


def test_resolve_seasons_absolute_relative_and_clamped():
    today = date(2026, 12, 19)
    assert resolve_seasons(2024, 0, today) == [2024, 2025, 2026]
    assert resolve_seasons(-1, 0, today) == [2025, 2026]
    assert resolve_seasons(1980, 2030, today)[0] == 1992
    assert resolve_seasons(1980, 2030, today)[-1] == 2026
    with pytest.raises(LawinenError):
        resolve_seasons(2026, 2025, today)


def test_validate_regions_default_and_bad_codes():
    assert validate_regions([]) == ["AT-07", "AT-02", "IT-32-BZ", "IT-32-TN"]
    assert validate_regions(["AT-07"]) == ["AT-07"]
    with pytest.raises(LawinenError):
        validate_regions(["tirol"])


def test_incident_files_one_per_region_and_season():
    files = incident_files(["AT-07", "IT-32-BZ"], [2024, 2025])
    assert [f.name for f in files] == [
        "incidents_AT-07_2024.json",
        "incidents_AT-07_2025.json",
        "incidents_IT-32-BZ_2024.json",
        "incidents_IT-32-BZ_2025.json",
    ]
    assert files[0].href == f"{EUREGIO_API}?region=AT-07&seasonYear=2024"


def test_check_incidents_accepts_lists_only():
    remote = RemoteFile(name="x.json", href="https://avalanche.report/api/incidents?region=AT-07&seasonYear=2024")
    assert check_incidents(json.dumps([{"id": "a"}, {"id": "b"}]).encode(), remote) == 2
    assert check_incidents(b"[]", remote) == 0
    with pytest.raises(LawinenError):
        check_incidents(b"<!doctype html><html>", remote)
    with pytest.raises(LawinenError):
        check_incidents(b'{"error": "region missing"}', remote)


def test_parse_anena_links_xlsx_only_by_default():
    files = parse_anena_links(ANENA_HTML)
    assert [f.name for f in files] == [
        "Tableau-Accidents-2024-2025-Site-Internet.xlsx",
        "Accidents-Avalanche-1980-1990-ANENA-BD-Sphinx-maj20240320-Internet.xlsx",
    ]


def test_parse_anena_links_with_pdfs_resolves_relative_links():
    names = [f.name for f in parse_anena_links(ANENA_HTML, include_pdfs=True)]
    assert "Bilan-accidentologie-avalanche_2324.pdf" in names
    assert "Bilan_Accidents_20222023.pdf" in names
    assert "fremd.xlsx" not in names


def test_anena_files_fails_when_page_has_no_xlsx():
    http_get, _ = fake_http({ANENA_PAGE: "<html>umgebaut</html>"})
    with pytest.raises(LawinenError):
        anena_files(http_get=http_get, sleep=lambda s: None)
    http_get, calls = fake_http({ANENA_PAGE: ANENA_HTML})
    assert len(anena_files(http_get=http_get, sleep=lambda s: None)) == 2
    assert calls == [ANENA_PAGE]


def test_landing_dir():
    assert (
        landing_dir("raw", "raw_euregio", "incidents", "2026-12-21")
        == "/Volumes/raw/raw_euregio/landing/incidents/load_date=2026-12-21"
    )


class _Resp:
    status = 200

    def __init__(self, body):
        self.body = body

    def read(self):
        return self.body

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


def test_http_get_retries_network_errors_with_backoff():
    import urllib.error

    attempts, waits = [], []

    def opener(request, timeout):
        attempts.append(timeout)
        if len(attempts) < 3:
            raise urllib.error.URLError(TimeoutError(110, "Connection timed out"))
        return _Resp(b"[]")

    http_get = http_get_with_retries(timeout=60, opener=opener, sleep=waits.append)
    assert http_get("https://avalanche.report/api/incidents", {}) == (200, b"[]")
    assert waits == [30, 60]
    assert attempts == [60, 60, 60]


def test_http_get_gives_up_after_retries():
    def opener(request, timeout):
        raise TimeoutError(110, "Connection timed out")

    http_get = http_get_with_retries(retries=2, opener=opener, sleep=lambda s: None)
    with pytest.raises(LawinenError, match="nach 3 Versuchen"):
        http_get("https://avalanche.report/api/incidents", {})


def test_http_get_passes_http_errors_through():
    import io
    import urllib.error

    def opener(request, timeout):
        raise urllib.error.HTTPError(request.full_url, 400, "Bad Request", {}, io.BytesIO(b"region missing"))

    http_get = http_get_with_retries(opener=opener, sleep=lambda s: pytest.fail("kein Retry bei HTTP-Status"))
    assert http_get("https://avalanche.report/api/incidents", {}) == (400, b"region missing")
