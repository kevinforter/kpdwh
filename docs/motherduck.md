# Marts nach MotherDuck

Dagster kopiert die Mart-Tabellen nach jedem erfolgreichen dbt-Job nach MotherDuck. AvaDash liest dort und braucht
Databricks nur noch als Rückfall und für das Unlock-Log. Gerechnet wird weiterhin auf Databricks. Ist das Warehouse
gesperrt, zeigt AvaDash den letzten kopierten Stand.

## Datenbanken und Lizenz

| Datenbank | Inhalt |
|---|---|
| `kpdw` | offen lizenziert: `slf.*`, `meteoschweiz.*`, `openmeteo.*` und `lawinenunfaelle.fct_avalanche_accident_public` |
| `kpdw_private` | alles andere: `anena.*`, `euregio.*`, übrige Tabellen von `lawinenunfaelle` |

Aus `slf.mart.fct_snow_daily` wird `kpdw.slf.fct_snow_daily`. Die Liste der Tabellen kommt aus dem dbt-Manifest, neue
Marts kommen also von selbst mit. Ein neues Data Product landet in `kpdw_private`, bis es in
`dagster/kpdw/motherduck_core.py` unter `PUBLIC_PRODUCTS` steht. AvaDash hat dieselbe Regel in `lib/mart.ts`.

## Ablauf

- Assets `motherduck/<datenbank>/<data product>/<tabelle>`, Gruppe und Job: `motherduck`, `motherduck_export_job`.
- Sensor `motherduck_after_dbt` (startet gestoppt): kopiert nach jedem dbt-Job nur die Marts seiner Data Products.
- Zuerst werden alle Tabellen als Parquet geholt, danach ist das Warehouse frei. Dann ersetzt
  `CREATE OR REPLACE TABLE` jede Tabelle in einem Schritt.
- Ist ein Mart leer oder schlägt eine Tabelle fehl, behält MotherDuck dort den letzten Stand und der Lauf wird rot.

Alle 21 Marts zusammen: rund 1 Minute, etwa 150 MB (Dez 2026, auf dem Mac gemessen). Der grösste ist
`slf.fct_snow_daily` mit 3,2 Mio. Zeilen; der Lauf braucht dafür rund 1 GB RAM.

## Einrichtung

1. In MotherDuck unter *Settings > Integrations > Access Tokens* zwei Read/Write-Tokens anlegen, z. B. `dagster` und
   `avadash`. So lässt sich jeder einzeln sperren.
2. `MOTHERDUCK_TOKEN` (Token `dagster`) in `dagster/.env` eintragen, neues Image holen und starten
   (siehe [raspberry-pi.md](raspberry-pi.md), Updates).
3. In Dagster den Job `motherduck_export_job` einmal starten. Er legt beide Datenbanken an.
4. Sensor `motherduck_after_dbt` einschalten.
5. `MOTHERDUCK_TOKEN` (Token `avadash`) in Vercel und in `.env.local` von AvaDash eintragen und neu deployen.

Die MotherDuck-Organisation liegt in Frankfurt (`eu-central-1`), das ist in AvaDash der Standard.
`duckdb` ist in `requirements.txt` fest auf eine Version gesetzt, die MotherDuck unterstützt.
