import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "kpdw"))
from motherduck_core import MartTable, download, marts_from_manifest, upload  # noqa: E402


def node(database, schema, alias, resource_type="model"):
    return {"database": database, "schema": schema, "alias": alias, "resource_type": resource_type}


def test_marts_from_manifest_only_mart_models():
    manifest = {"nodes": {
        "a": node("slf", "mart", "fct_snow_daily"),
        "b": node("slf", "ods", "snow_daily"),
        "c": node("anena", "mart", "x", "test"),
        "d": node("anena", "mart", "fct_avalanche_accident"),
    }}
    assert marts_from_manifest(manifest) == [
        MartTable("anena", "fct_avalanche_accident"), MartTable("slf", "fct_snow_daily"),
    ]


@pytest.mark.parametrize("product, name, database", [
    ("slf", "fct_avalanche_accident", "kpdw"),
    ("lawinenunfaelle", "fct_avalanche_accident_public", "kpdw"),
    # Ohne offene Lizenz: nie in die öffentliche Datenbank
    ("lawinenunfaelle", "fct_avalanche_accident", "kpdw_private"),
    ("lawinenunfaelle", "agg_accident_season", "kpdw_private"),
    ("anena", "fct_avalanche_accident", "kpdw_private"),
    ("euregio", "fct_avalanche_incident", "kpdw_private"),
    ("neues_produkt", "fct_x", "kpdw_private"),
])
def test_license_decides_database(product, name, database):
    assert MartTable(product, name).database == database


@pytest.fixture
def con():
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect()
    con.execute("attach ':memory:' as kpdw")
    return con


def fake_cursor(batches):
    batches = iter(batches)
    return SimpleNamespace(execute=lambda sql: None, fetchmany_arrow=lambda size: next(batches))


def test_download_and_upload_replace_table(con, tmp_path):
    pa = pytest.importorskip("pyarrow")
    table = MartTable("slf", "dim_station")
    one, two, end = pa.table({"id": [1, 2]}), pa.table({"id": [3]}), pa.table({"id": pa.array([], pa.int64())})

    assert upload(con, table, download(fake_cursor([one, two, end]), table, tmp_path)) == 3
    assert upload(con, table, download(fake_cursor([two, end]), table, tmp_path)) == 1
    assert con.execute("select id from kpdw.slf.dim_station").fetchall() == [(3,)]


def test_empty_mart_keeps_last_state(con, tmp_path):
    pa = pytest.importorskip("pyarrow")
    table = MartTable("slf", "dim_station")
    one, end = pa.table({"id": [1]}), pa.table({"id": pa.array([], pa.int64())})
    upload(con, table, download(fake_cursor([one, end]), table, tmp_path))
    with pytest.raises(ValueError, match="leer"):
        upload(con, table, download(fake_cursor([end]), table, tmp_path))
    assert con.execute("select count(*) from kpdw.slf.dim_station").fetchone()[0] == 1
