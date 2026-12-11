import json
import sys
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import parse_qs, urlparse

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from restcountries_core import (  # noqa: E402
    Page,
    RestCountriesError,
    fetch_all_pages,
    landing_dir,
    write_partition,
)

COUNTRIES = [{"names": {"common": f"Land {i:03d}"}, "codes": {"alpha_3": f"L{i:02d}"}} for i in range(250)]


def fake_api(countries=COUNTRIES, total=None, responses_before=()):
    """Simuliert GET /countries/v5 mit limit/offset; optional zuerst feste (status, body)-Antworten."""
    calls, queued = [], list(responses_before)

    def http_get(url, headers):
        calls.append((url, headers))
        if queued:
            return queued.pop(0)
        q = parse_qs(urlparse(url).query)
        limit, offset = int(q["limit"][0]), int(q["offset"][0])
        objects = countries[offset : offset + limit]
        meta = {
            "total": len(countries) if total is None else total,
            "count": len(objects),
            "limit": limit,
            "offset": offset,
            "more": offset + len(objects) < len(countries),
        }
        return 200, json.dumps({"data": {"objects": objects, "meta": meta}}).encode()

    return http_get, calls


def test_fetches_all_pages_and_keeps_raw_bytes():
    http_get, calls = fake_api()
    pages, total = fetch_all_pages("rc_live_x", limit=100, http_get=http_get, sleep=lambda s: None)

    assert total == 250
    assert [(p.offset, p.count) for p in pages] == [(0, 100), (100, 100), (200, 50)]
    assert [p.filename for p in pages][0] == "countries_offset=0000.json"
    assert calls[0][1]["Authorization"] == "Bearer rc_live_x"
    # Rohdaten unverändert: Bytes sind genau die API-Antwort
    assert json.loads(pages[2].body)["data"]["objects"][0]["names"]["common"] == "Land 200"


def test_missing_key_fails_early():
    with pytest.raises(RestCountriesError, match="RESTCOUNTRIES_API_KEY"):
        fetch_all_pages("", http_get=lambda u, h: pytest.fail("kein Request erwartet"))


def test_api_error_is_reported():
    body = json.dumps({"errors": [{"code": "auth.invalid_key", "message": "bad key"}]}).encode()
    http_get, _ = fake_api(responses_before=[(401, body)])
    with pytest.raises(RestCountriesError, match="HTTP 401.*auth.invalid_key"):
        fetch_all_pages("rc_live_x", http_get=http_get, sleep=lambda s: None)


def test_rate_limit_is_retried():
    http_get, calls = fake_api(responses_before=[(429, b"{}")])
    waits = []
    pages, total = fetch_all_pages("rc_live_x", http_get=http_get, sleep=waits.append)
    assert total == 250 and len(calls) == 4 and waits[0] == 10


def test_demo_data_is_rejected():
    body = json.dumps({"data": {"_demo": "sample", "objects": [], "meta": {}}}).encode()
    http_get, _ = fake_api(responses_before=[(200, body)])
    with pytest.raises(RestCountriesError, match="Demo"):
        fetch_all_pages("rc_live_demo", http_get=http_get)


def test_total_mismatch_fails():
    http_get, _ = fake_api(total=251)
    with pytest.raises(RestCountriesError, match="total=251"):
        fetch_all_pages("rc_live_x", http_get=http_get, sleep=lambda s: None)


def test_landing_dir_follows_convention():
    assert landing_dir("kpdwp", "2026-12-11") == "/Volumes/kpdwp/raw_restcountries/landing/countries/load_date=2026-12-11"


class FakeFiles:
    def __init__(self, files):
        self.files = dict(files)

    def list_directory_contents(self, directory):
        prefix = directory.rstrip("/") + "/"
        if not any(f.startswith(prefix) for f in self.files):
            raise FileNotFoundError(directory)
        for f in sorted(self.files):
            if f.startswith(prefix):
                yield SimpleNamespace(path=f, is_directory=False)

    def upload(self, path, contents, overwrite=False):
        assert overwrite
        self.files[path] = contents.read()

    def delete(self, path):
        del self.files[path]


def test_write_partition_replaces_previous_run_of_same_day():
    d = landing_dir("kpdwp", "2026-12-11")
    files = FakeFiles({f"{d}/countries_offset=0000.json": b"alt", f"{d}/countries_offset=0300.json": b"alt"})
    pages = [Page(0, 100, b"neu0"), Page(100, 50, b"neu1")]

    written = write_partition(SimpleNamespace(files=files), d, pages)

    assert written == 8
    assert files.files == {f"{d}/countries_offset=0000.json": b"neu0", f"{d}/countries_offset=0100.json": b"neu1"}


def test_write_partition_into_new_folder():
    d = landing_dir("kpdwp", "2026-12-12")
    files = FakeFiles({})
    write_partition(SimpleNamespace(files=files), d, [Page(0, 1, b"x")])
    assert files.files == {f"{d}/countries_offset=0000.json": b"x"}
