import json
import sys
import urllib.parse
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from openmeteo_core import (  # noqa: E402
    ARCHIVE_URL,
    DAILY_VARIABLES,
    Accident,
    OpenMeteoError,
    accidents_sql,
    archive_url,
    fetch_record,
    fetch_records,
    landing_dir,
    parse_accident_rows,
    select_pending,
    to_jsonl,
    write_batch,
)

RESPONSE = {
    "latitude": 46.78383,
    "longitude": 9.741519,
    "elevation": 2105.0,
    "daily_units": {"time": "iso8601", "snowfall_sum": "cm"},
    "daily": {"time": ["1999-02-18", "1999-02-19", "1999-02-20", "1999-02-21"], "snowfall_sum": [13.7, 6.1, 10.8, 8.3]},
}


def accident(key="k1", day=date(1999, 2, 21), fatal=True):
    return Accident(key, "A1", day, 46.8, 9.8, fatal)


def test_landing_dir():
    assert landing_dir("raw", "2026-12-14") == "/Volumes/raw/raw_openmeteo/landing/accident_weather/load_date=2026-12-14"


def test_accidents_sql_uses_catalog():
    assert "slfx.mart.fct_avalanche_accident" in accidents_sql("slfx")


def test_parse_accident_rows_skips_invalid():
    rows = [
        ["k1", "A1", "1999-02-21", "46.8", "9.8", "true"],
        ["k2", None, "2001-01-05", "46.5", "7.9", "false"],
        ["k3", "A3", "kein datum", "46.5", "7.9", "false"],
        ["k4", "A4", "2001-01-05", None, "7.9", "false"],
    ]
    parsed = parse_accident_rows(rows)
    assert [a.accident_key for a in parsed] == ["k1", "k2"]
    assert parsed[0].is_fatal and not parsed[1].is_fatal
    assert parsed[1].accident_date == date(2001, 1, 5)


def test_select_pending_filters_done_range_and_limit():
    accidents = [
        accident("done"),
        accident("old", date(1938, 1, 10)),
        accident("edge", date(1940, 1, 3)),  # Vorlauf reicht vor 1940
        accident("ok1", date(1940, 1, 4)),
        accident("future", date(2030, 1, 1)),
        accident("ok2"),
        accident("ok3"),
    ]
    pending = select_pending(accidents, {"done"}, max_requests=2, today=date(2026, 12, 14))
    assert [a.accident_key for a in pending] == ["ok1", "ok2"]


def test_archive_url_covers_days_before():
    url = archive_url(accident())
    parsed = urllib.parse.urlparse(url)
    q = urllib.parse.parse_qs(parsed.query)
    assert f"{parsed.scheme}://{parsed.netloc}{parsed.path}" == ARCHIVE_URL
    assert q["start_date"] == ["1999-02-18"] and q["end_date"] == ["1999-02-21"]
    assert q["daily"] == [",".join(DAILY_VARIABLES)]
    assert q["timezone"] == ["Europe/Zurich"]


def test_fetch_record_retries_rate_limit():
    calls, sleeps = [], []

    def http(url, headers):
        calls.append(url)
        assert headers["User-Agent"]
        return (429, b"limit") if len(calls) == 1 else (200, json.dumps(RESPONSE).encode())

    record = fetch_record(accident(), http_get=http, sleep=sleeps.append)
    assert len(calls) == 2 and sleeps == [60]
    assert record["accident_key"] == "k1"
    assert record["response"]["daily"]["snowfall_sum"][0] == 13.7


def test_fetch_record_raises_on_api_error():
    def http(url, headers):
        return 400, json.dumps({"error": True, "reason": "bad"}).encode()

    with pytest.raises(OpenMeteoError):
        fetch_record(accident(), http_get=http, sleep=lambda s: None)


def test_fetch_records_skips_failures():
    errors = []

    def http(url, headers):
        if "latitude=46.50000" in url:
            return 400, b'{"error":true,"reason":"x"}'
        return 200, json.dumps(RESPONSE).encode()

    good = accident("good")
    bad = Accident("bad", None, date(1999, 2, 21), 46.5, 9.8)
    records = list(fetch_records([good, bad], workers=2, http_get=http, sleep=lambda s: None,
                                 on_error=lambda a, e: errors.append(a.accident_key)))
    assert [r["accident_key"] for r in records] == ["good"]
    assert errors == ["bad"]


def test_to_jsonl_one_line_per_record():
    body = to_jsonl([{"a": 1}, {"a": "ü"}]).decode()
    assert body.splitlines() == ['{"a":1}', '{"a":"ü"}']


def test_write_batch_uploads_file_and_manifest():
    uploads = {}

    class Files:
        def upload(self, path, stream, overwrite):
            uploads[path] = stream.read()

    client = SimpleNamespace(files=Files())
    path = write_batch(client, "/Volumes/raw/raw_openmeteo/landing/accident_weather/load_date=2026-12-14", "b1", b'{"x":1}\n', 1)
    assert path.endswith("/b1.jsonl")
    manifest = json.loads(uploads[path.replace("b1.jsonl", "_manifest_b1.json")])
    assert manifest["accidents"] == 1 and manifest["checksum"].startswith("sha256:")
