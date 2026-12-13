import hashlib
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from meteoschweiz_core import (  # noqa: E402
    MANIFEST,
    STAC_BASE,
    MeteoSchweizError,
    RemoteFile,
    dataset_name,
    download,
    ensure_landing_volume,
    landing_dir,
    list_items,
    list_meta_files,
    select_data_files,
    sha256_multihash,
    validate_selection,
    write_partition,
)

COLLECTION = "ch.meteoschweiz.ogd-smn"
DATA = "https://data.geo.admin.ch/ch.meteoschweiz.ogd-smn"


def station_item(station, extra=()):
    names = [
        f"ogd-smn_{station}_d_historical.csv",
        f"ogd-smn_{station}_d_recent.csv",
        f"ogd-smn_{station}_h_historical_2010-2019.csv",
        f"ogd-smn_{station}_h_historical_2020-2029.csv",
        f"ogd-smn_{station}_h_now.csv",
        f"ogd-smn_{station}_h_recent.csv",
        f"ogd-smn_{station}_m.csv",
        f"ogd-smn_{station}_t_now.csv",
        f"ogd-smn_{station}_y.csv",
        *extra,
    ]
    return {
        "id": station,
        "assets": {
            n: {"href": f"{DATA}/{station}/{n}", "type": "text/csv", "file:checksum": "1220ab", "updated": "x"}
            for n in names
        },
    }


def fake_http(routes, failures=()):
    """routes: url -> body (bytes oder dict); failures: Liste (status, body), die zuerst kommen."""
    calls, queued = [], list(failures)

    def http_get(url, headers):
        calls.append(url)
        if queued:
            return queued.pop(0)
        if url not in routes:
            return 404, b"not found"
        body = routes[url]
        return 200, body if isinstance(body, bytes) else json.dumps(body).encode()

    return http_get, calls


def no_sleep(_):
    pass


# --- Katalog -----------------------------------------------------------------


def test_items_are_paged_via_next_link():
    first = f"{STAC_BASE}/collections/{COLLECTION}/items?limit=2"
    second = f"{STAC_BASE}/collections/{COLLECTION}/items?cursor=abc&limit=2"
    http_get, calls = fake_http(
        {
            first: {"features": [station_item("abo"), station_item("aeg")], "links": [{"rel": "next", "href": second}]},
            second: {"features": [station_item("sma")], "links": [{"rel": "self", "href": second}]},
        }
    )
    items = list_items(COLLECTION, limit=2, http_get=http_get, sleep=no_sleep)
    assert [i["id"] for i in items] == ["abo", "aeg", "sma"]
    assert calls == [first, second]


def test_empty_catalog_fails():
    url = f"{STAC_BASE}/collections/{COLLECTION}/items?limit=100"
    http_get, _ = fake_http({url: {"features": [], "links": []}})
    with pytest.raises(MeteoSchweizError, match="keine Stationen"):
        list_items(COLLECTION, http_get=http_get, sleep=no_sleep)


def test_meta_files_come_from_collection_assets():
    http_get, _ = fake_http(
        {
            f"{STAC_BASE}/collections/{COLLECTION}": {
                "assets": {
                    "ogd-smn_meta_stations.csv": {"href": f"{DATA}/ogd-smn_meta_stations.csv"},
                    "ogd-smn_meta_parameters.csv": {"href": f"{DATA}/ogd-smn_meta_parameters.csv"},
                    "thumbnail.png": {"href": f"{DATA}/thumbnail.png"},
                }
            }
        }
    )
    files = list_meta_files(COLLECTION, http_get=http_get, sleep=no_sleep)
    assert [f.name for f in files] == ["ogd-smn_meta_parameters.csv", "ogd-smn_meta_stations.csv"]
    assert all(f.station is None for f in files)


def test_server_errors_are_retried_then_reported():
    url = f"{STAC_BASE}/collections/{COLLECTION}"
    body = {"assets": {"ogd-smn_meta_stations.csv": {"href": "x"}}}
    http_get, calls = fake_http({url: body}, failures=[(503, b""), (429, b"")])
    waits = []
    assert len(list_meta_files(COLLECTION, http_get=http_get, sleep=waits.append)) == 1
    assert len(calls) == 3 and waits == [5, 10]

    http_get, _ = fake_http({}, failures=[(500, b"boom")] * 4)
    with pytest.raises(MeteoSchweizError, match="HTTP 500"):
        list_meta_files(COLLECTION, http_get=http_get, sleep=no_sleep)


# --- Auswahl -----------------------------------------------------------------


def test_default_selection_is_daily_recent_per_station():
    items = [station_item("abo"), station_item("aeg")]
    selection = select_data_files(items, ["d"], "recent")
    assert list(selection) == ["d_recent"]
    assert [f.name for f in selection["d_recent"]] == ["ogd-smn_abo_d_recent.csv", "ogd-smn_aeg_d_recent.csv"]
    assert selection["d_recent"][0].station == "abo"


def test_historical_hourly_includes_all_decades_and_m_y_have_no_period():
    selection = select_data_files([station_item("abo")], ["h", "m", "y"], "historical")
    assert sorted(selection) == ["h_historical", "m", "y"]
    assert [f.name for f in selection["h_historical"]] == [
        "ogd-smn_abo_h_historical_2010-2019.csv",
        "ogd-smn_abo_h_historical_2020-2029.csv",
    ]


def test_station_filter_and_precip_names():
    precip = {
        "id": "zer",
        "assets": {"ogd-smn-precip_zer_d_recent.csv": {"href": "https://x/zer/ogd-smn-precip_zer_d_recent.csv"}},
    }
    selection = select_data_files([station_item("abo"), precip], ["d"], "recent", stations=["ZER"])
    assert [f.name for f in selection["d_recent"]] == ["ogd-smn-precip_zer_d_recent.csv"]


def test_unknown_files_are_ignored():
    selection = select_data_files([station_item("abo", extra=["readme.txt", "ogd-smn_abo_x_recent.csv"])], ["d"], "recent")
    assert len(selection["d_recent"]) == 1


def test_validate_selection():
    validate_selection(["d", "h"], "recent")
    with pytest.raises(MeteoSchweizError, match="Granularität"):
        validate_selection(["daily"], "recent")
    with pytest.raises(MeteoSchweizError, match="Periode"):
        validate_selection(["d"], "today")


# --- Namen -------------------------------------------------------------------


def test_dataset_names_and_landing_dir():
    assert dataset_name("smn") == "smn_meta"
    assert dataset_name("smn", "d", "recent") == "smn_d_recent"
    assert dataset_name("smn_precip", "m", None) == "smn_precip_m"
    assert (
        landing_dir("kpdwp", "smn_d_recent", "2026-12-12")
        == "/Volumes/kpdwp/raw_meteoschweiz/landing/smn_d_recent/load_date=2026-12-12"
    )


def test_multihash_matches_stac_format():
    assert sha256_multihash(b"abc") == "1220" + hashlib.sha256(b"abc").hexdigest()


# --- Schreiben ---------------------------------------------------------------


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


def test_download_streams_raw_bytes():
    files = [RemoteFile("a.csv", "https://x/a.csv"), RemoteFile("b.csv", "https://x/b.csv")]
    http_get, calls = fake_http({"https://x/a.csv": b"A;1\n", "https://x/b.csv": b"B;2\n"})
    gen = download(files, http_get=http_get, sleep=no_sleep)
    assert calls == []  # lazy: erst beim Iterieren
    assert [(f.name, body) for f, body in gen] == [("a.csv", b"A;1\n"), ("b.csv", b"B;2\n")]


def test_write_partition_replaces_previous_run_and_writes_manifest():
    d = landing_dir("kpdwp", "smn_d_recent", "2026-12-12")
    files = FakeFiles({f"{d}/ogd-smn_abo_d_recent.csv": b"alt", f"{d}/ogd-smn_old_d_recent.csv": b"alt"})
    good = RemoteFile("ogd-smn_abo_d_recent.csv", "https://x/abo", "abo", sha256_multihash(b"neu"))
    changed = RemoteFile("ogd-smn_aeg_d_recent.csv", "https://x/aeg", "aeg", "1220deadbeef")

    result = write_partition(SimpleNamespace(files=files), d, [(good, b"neu"), (changed, b"neu2")])

    assert sorted(files.files) == [
        f"{d}/{MANIFEST}",
        f"{d}/ogd-smn_abo_d_recent.csv",
        f"{d}/ogd-smn_aeg_d_recent.csv",
    ]
    assert files.files[f"{d}/ogd-smn_abo_d_recent.csv"] == b"neu"
    assert (result.files, result.bytes, result.checksum_mismatches, result.deleted) == (2, 7, 1, 1)
    manifest = json.loads(files.files[f"{d}/{MANIFEST}"])
    assert [m["station"] for m in manifest] == ["abo", "aeg"]
    assert manifest[0]["checksum"] == manifest[0]["stac_checksum"]


def test_write_partition_without_files_fails():
    d = landing_dir("kpdwp", "smn_meta", "2026-12-12")
    with pytest.raises(MeteoSchweizError, match="keine Dateien"):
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
            created.append(kind)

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
    assert created == ["schema", "volume"]


def test_ensure_landing_volume_tolerates_parallel_create():
    """Zwei Assets laufen gleichzeitig: das andere hat Schema/Volume eben angelegt."""
    pytest.importorskip("databricks.sdk")
    client, _ = fake_catalog_client(
        schema_error=BadRequest("Schema 'raw_meteoschweiz' already exists"),
        volume_error=AlreadyExists("Volume 'landing' does exist"),
    )
    assert ensure_landing_volume(client, "kpdwp") is False


def test_ensure_landing_volume_reraises_other_errors():
    pytest.importorskip("databricks.sdk")
    client, _ = fake_catalog_client(schema_error=BadRequest("PERMISSION_DENIED"))
    with pytest.raises(BadRequest, match="PERMISSION_DENIED"):
        ensure_landing_volume(client, "kpdwp")
