import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from slf_core import (  # noqa: E402
    API_BASE,
    BULLETIN_BASE,
    ENVIDAT_API,
    IMIS_BY_STATION,
    MANIFEST,
    RemoteFile,
    SlfError,
    bulletin_files,
    download,
    ensure_landing_volume,
    envidat_files,
    is_empty_bulletin_page,
    landing_dir,
    list_imis_station_files,
    live_files,
    parse_index,
    station_files,
    validate_bulletin,
    write_partition,
)

INDEX_HTML = """<html><head><title>Index of /imis/data/by_station/</title></head><body>
<h1>Index of /imis/data/by_station/</h1><hr><pre><a href="../">../</a>
<a href="ADE2.csv">ADE2.csv</a>                                           09-Dec-2026 08:30             6676651
<a href="ADE2_pluvio.csv">ADE2_pluvio.csv</a>                                    09-Dec-2026 08:30             9194423
<a href="WFJ2.csv">WFJ2.csv</a>                                           09-Dec-2026 09:02            50821348
</pre><hr></body></html>
"""


def fake_http(routes, failures=()):
    """routes: url -> body (bytes, str oder JSON-Objekt); failures: (status, body), die zuerst kommen."""
    calls, queued = [], list(failures)

    def http_get(url, headers):
        calls.append(url)
        assert headers["User-Agent"] == "kpdw-dagster"
        if queued:
            return queued.pop(0)
        if url not in routes:
            return 404, b"not found"
        body = routes[url]
        if isinstance(body, str):
            body = body.encode()
        elif not isinstance(body, bytes):
            body = json.dumps(body).encode()
        return 200, body

    return http_get, calls


def no_sleep(_):
    pass


# --- Pfade / Listen ----------------------------------------------------------


def test_landing_dir():
    assert landing_dir("kpdwp", "imis_daily_snow", "2026-12-13") == (
        "/Volumes/kpdwp/raw_slf/landing/imis_daily_snow/load_date=2026-12-13"
    )


def test_station_files():
    files = station_files()
    assert set(files) == {"imis_stations", "study_plot_stations"}
    assert files["imis_stations"][0].name == "stations.csv"
    assert files["study_plot_stations"][0].href.endswith("/study-plot/stations.csv")


def test_parse_index():
    files = parse_index(INDEX_HTML, IMIS_BY_STATION)
    assert [f.name for f in files] == ["ADE2.csv", "ADE2_pluvio.csv", "WFJ2.csv"]
    assert files[1] == RemoteFile(
        name="ADE2_pluvio.csv",
        href=IMIS_BY_STATION + "ADE2_pluvio.csv",
        station="ADE2",
        modified="09-Dec-2026 08:30",
        size=9194423,
    )


def test_list_imis_station_files_filters():
    http_get, _ = fake_http({IMIS_BY_STATION: INDEX_HTML})
    files = list_imis_station_files(["wfj2", "ade2"], include_pluvio=False, http_get=http_get, sleep=no_sleep)
    assert [f.name for f in files] == ["ADE2.csv", "WFJ2.csv"]
    files = list_imis_station_files(["*"], http_get=http_get, sleep=no_sleep)
    assert len(files) == 3


def test_list_imis_station_files_unknown_station():
    http_get, _ = fake_http({IMIS_BY_STATION: INDEX_HTML})
    with pytest.raises(SlfError, match="XYZ1"):
        list_imis_station_files(["XYZ1"], http_get=http_get, sleep=no_sleep)


def test_list_imis_station_files_empty_index():
    http_get, _ = fake_http({IMIS_BY_STATION: "<html>neues Layout</html>"})
    with pytest.raises(SlfError, match="Verzeichnisliste"):
        list_imis_station_files(["*"], http_get=http_get, sleep=no_sleep)


def test_live_files():
    files = live_files()
    assert len(files) == 4
    assert files["imis_measurements_24h"][0].href == f"{API_BASE}/imis/measurements"
    assert files["imis_daily_snow_api"][0].href.endswith("daily-snow?period_in_days=7")
    assert list(live_files(["study_plot_measurements_24h"])) == ["study_plot_measurements_24h"]
    with pytest.raises(SlfError, match="unbekannte Live"):
        live_files(["foo"])


# --- Bulletin ----------------------------------------------------------------


def test_bulletin_files_pages():
    files = bulletin_files("de", "json", limit=10, pages=3)
    assert [f.name for f in files] == [
        "bulletins_de_json_offset00000.json",
        "bulletins_de_json_offset00010.json",
        "bulletins_de_json_offset00020.json",
    ]
    assert files[2].href == f"{BULLETIN_BASE}/bulletin-list/caaml/de/json?limit=10&offset=20"


def test_validate_bulletin():
    validate_bulletin(["de", "fr"], ["json", "geojson"], 10, 1)
    with pytest.raises(SlfError, match="Sprache"):
        validate_bulletin(["rm"], ["json"], 10, 1)
    with pytest.raises(SlfError, match="Format"):
        validate_bulletin(["de"], ["xml"], 10, 1)
    with pytest.raises(SlfError, match="mindestens 1"):
        validate_bulletin(["de"], ["json"], 10, 0)


def test_is_empty_bulletin_page():
    assert is_empty_bulletin_page(b"[]")
    assert is_empty_bulletin_page(b'[{"bulletins": []}]')
    assert is_empty_bulletin_page(b'[{"type": "FeatureCollection", "features": []}]')
    assert not is_empty_bulletin_page(b'[{"bulletins": [{"bulletinID": "x"}]}]')
    assert not is_empty_bulletin_page(b'{"bulletins": []}')  # unerwartete Form: lieber speichern
    assert not is_empty_bulletin_page(b"kein json")


def test_download_stops_at_empty_page():
    files = bulletin_files("de", "json", limit=10, pages=3)
    http_get, calls = fake_http(
        {
            files[0].href: [{"bulletins": [{"bulletinID": "a"}]}],
            files[1].href: [],
            files[2].href: [{"bulletins": [{"bulletinID": "zu weit"}]}],
        }
    )
    got = list(download(files, http_get=http_get, sleep=no_sleep, stop_when=is_empty_bulletin_page))
    assert [f.name for f, _ in got] == ["bulletins_de_json_offset00000.json"]
    assert len(calls) == 2


# --- EnviDat -----------------------------------------------------------------


def test_envidat_files_only_csv():
    package = "avalanche-accidents-in-switzerland-since-1970-71"
    base = "https://www.envidat.ch/dataset/x/resource"
    http_get, _ = fake_http(
        {
            f"{ENVIDAT_API}/package_show?id={package}": {
                "success": True,
                "result": {
                    "resources": [
                        {"url": f"{base}/1/download/accidents.csv", "format": "CSV", "last_modified": "2025-02-17"},
                        {"url": f"{base}/2/download/readme.pdf", "format": "PDF"},
                        {"url": f"{base}/3/download/version2_accidents.csv", "format": "", "size": 614070},
                    ]
                },
            }
        }
    )
    files = envidat_files(package, http_get=http_get, sleep=no_sleep)
    assert [f.name for f in files] == ["accidents.csv", "version2_accidents.csv"]
    assert files[0].modified == "2025-02-17"
    assert files[1].size == 614070


def test_envidat_files_errors():
    http_get, _ = fake_http({f"{ENVIDAT_API}/package_show?id=p": {"success": False, "error": {"message": "Not found"}}})
    with pytest.raises(SlfError, match="nicht erfolgreich"):
        envidat_files("p", http_get=http_get, sleep=no_sleep)
    http_get, _ = fake_http({f"{ENVIDAT_API}/package_show?id=p": {"success": True, "result": {"resources": []}}})
    with pytest.raises(SlfError, match="keine CSV"):
        envidat_files("p", http_get=http_get, sleep=no_sleep)


# --- Download ----------------------------------------------------------------


def test_download_retries_then_fails():
    remote = RemoteFile(name="a.csv", href="https://x/a.csv")
    http_get, calls = fake_http({"https://x/a.csv": b"ok"}, failures=[(503, b""), (429, b"")])
    assert list(download([remote], http_get=http_get, sleep=no_sleep)) == [(remote, b"ok")]
    assert len(calls) == 3

    http_get, _ = fake_http({}, failures=[(500, b"kaputt")] * 4)
    with pytest.raises(SlfError, match="HTTP 500"):
        list(download([remote], http_get=http_get, sleep=no_sleep))


# --- Ablage ------------------------------------------------------------------


class FakeFiles:
    def __init__(self, existing):
        self.store = dict(existing)
        self.deleted = []

    def list_directory_contents(self, directory):
        entries = [SimpleNamespace(path=p, is_directory=False) for p in self.store if p.startswith(directory + "/")]
        if not entries:
            raise FileNotFoundError(directory)
        return entries

    def upload(self, path, stream, overwrite):
        assert overwrite
        self.store[path] = stream.read()

    def delete(self, path):
        self.deleted.append(path)
        del self.store[path]


def test_write_partition_replaces_partition():
    d = landing_dir("kpdwp", "imis_by_station", "2026-12-13")
    files = FakeFiles({f"{d}/OLD1.csv": b"alt"})
    remote = RemoteFile(
        name="ADE2.csv", href="https://x/ADE2.csv", station="ADE2", modified="09-Dec-2026 08:30", size=3
    )
    result = write_partition(SimpleNamespace(files=files), d, [(remote, b"a;b")])

    assert (result.files, result.bytes, result.deleted) == (1, 3, 1)
    assert files.store[f"{d}/ADE2.csv"] == b"a;b"
    manifest = json.loads(files.store[f"{d}/{MANIFEST}"])
    assert manifest[0]["station"] == "ADE2"
    assert manifest[0]["source_modified"] == "09-Dec-2026 08:30"
    assert manifest[0]["checksum"].startswith("sha256:")


def test_write_partition_without_files_fails():
    d = landing_dir("kpdwp", "bulletin_json", "2026-12-13")
    with pytest.raises(SlfError, match="keine Dateien"):
        write_partition(SimpleNamespace(files=FakeFiles({})), d, [])


# --- Schema/Volume -----------------------------------------------------------


class BadRequest(Exception):  # wie databricks.sdk.errors.BadRequest
    pass


class AlreadyExists(Exception):  # wie databricks.sdk.errors.AlreadyExists
    pass


def fake_catalog_client(schema_error=None, volume_error=None):
    created = []

    def create(kind, error):
        def _create(**kwargs):
            if error:
                raise error
            created.append((kind, kwargs.get("name")))

        return _create

    client = SimpleNamespace(
        schemas=SimpleNamespace(list=lambda catalog_name: [], create=create("schema", schema_error)),
        volumes=SimpleNamespace(list=lambda catalog_name, schema_name: [], create=create("volume", volume_error)),
    )
    return client, created


def test_ensure_landing_volume_creates_missing_objects():
    pytest.importorskip("databricks.sdk")
    client, created = fake_catalog_client()
    assert ensure_landing_volume(client, "kpdwp") is True
    assert created == [("schema", "raw_slf"), ("volume", "landing")]


def test_ensure_landing_volume_tolerates_parallel_create():
    """Mehrere SLF-Assets laufen gleichzeitig: ein anderes hat Schema/Volume eben angelegt."""
    pytest.importorskip("databricks.sdk")
    client, _ = fake_catalog_client(
        schema_error=BadRequest("Schema 'raw_slf' already exists"),
        volume_error=AlreadyExists("Volume 'landing' does exist"),
    )
    assert ensure_landing_volume(client, "kpdwp") is False


def test_ensure_landing_volume_reraises_other_errors():
    pytest.importorskip("databricks.sdk")
    client, _ = fake_catalog_client(schema_error=BadRequest("PERMISSION_DENIED"))
    with pytest.raises(BadRequest, match="PERMISSION_DENIED"):
        ensure_landing_volume(client, "kpdwp")
