"""Mart-Tabellen von Databricks nach MotherDuck kopieren (ohne Dagster, darum einzeln testbar).

Ablauf: Zuerst alle Tabellen in Parquet-Dateien laden (danach ist das SQL Warehouse frei), dann jede Datei mit
CREATE OR REPLACE TABLE … AS nach MotherDuck schreiben. Der Tausch ist atomar: Bricht etwas ab, bleibt in
MotherDuck der letzte Stand lesbar.

Lizenz: Nur was in PUBLIC_PRODUCTS oder PUBLIC_TABLES steht, kommt in die Datenbank kpdw. Alles andere, auch jede
neue Tabelle, landet in kpdw_private.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any, Mapping

PUBLIC_DB = "kpdw"
PRIVATE_DB = "kpdw_private"

# Offen lizenzierte Data Products (SLF CC BY 4.0, MeteoSchweiz OGD, Open-Meteo CC BY 4.0)
PUBLIC_PRODUCTS = frozenset({"slf", "meteoschweiz", "openmeteo"})
# Einzelne öffentliche Tabellen aus sonst privaten Data Products
PUBLIC_TABLES = frozenset({("lawinenunfaelle", "fct_avalanche_accident_public")})

BATCH_ROWS = 200_000  # klein genug für den Raspberry Pi


@dataclass(frozen=True)
class MartTable:
    product: str
    name: str

    @property
    def database(self) -> str:
        public = self.product in PUBLIC_PRODUCTS or (self.product, self.name) in PUBLIC_TABLES
        return PUBLIC_DB if public else PRIVATE_DB

    @property
    def source(self) -> str:
        return f"`{self.product}`.`mart`.`{self.name}`"

    @property
    def target(self) -> str:
        return f'"{self.database}"."{self.product}"."{self.name}"'


def marts_from_manifest(manifest: Mapping[str, Any]) -> list[MartTable]:
    """Alle dbt-Modelle im Schema mart, damit neue Marts von selbst mitkommen."""
    tables = {
        MartTable(node["database"], node["alias"])
        for node in manifest["nodes"].values()
        if node["resource_type"] == "model" and node["schema"] == "mart"
    }
    return sorted(tables, key=lambda t: (t.product, t.name))


def download(cursor, table: MartTable, directory: Path) -> Path:
    """Tabelle batchweise (Arrow) aus Databricks in eine Parquet-Datei schreiben."""
    import pyarrow.parquet as pq

    path = directory / f"{table.product}__{table.name}.parquet"
    cursor.execute(f"select * from {table.source}")
    batch = cursor.fetchmany_arrow(BATCH_ROWS)
    with pq.ParquetWriter(path, batch.schema) as writer:
        while batch.num_rows:
            writer.write_table(batch)
            batch = cursor.fetchmany_arrow(BATCH_ROWS)
    return path


def upload(con, table: MartTable, path: Path) -> int:
    """Parquet-Datei als Tabelle nach MotherDuck schreiben (ersetzt den alten Stand), gibt die Zeilenzahl zurück."""
    rows = con.execute("select count(*) from read_parquet(?)", [str(path)]).fetchone()[0]
    if rows == 0:
        # Ein leerer Mart ist fast sicher ein Fehler: den letzten guten Stand behalten.
        raise ValueError(f"{table.source} ist leer, {table.target} bleibt unverändert")
    con.execute(f'create schema if not exists "{table.database}"."{table.product}"')
    file = str(path).replace("'", "''")
    con.execute(f"create or replace table {table.target} as select * from read_parquet('{file}')")
    return rows


def connect_motherduck(token: str):
    import duckdb

    # Wenig Speicher und zwei Threads: läuft auf dem Raspberry Pi neben Postgres und Dagster.
    con = duckdb.connect("md:", config={"motherduck_token": token, "memory_limit": "512MB", "threads": 2})
    for database in (PUBLIC_DB, PRIVATE_DB):
        con.execute(f'create database if not exists "{database}"')
    return con
