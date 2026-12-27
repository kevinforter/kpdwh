# Data Products mit dbt (MeteoSchweiz, SLF, Open-Meteo, Euregio, ANENA, Lawinenunfälle)

dbt rechnet auf dem Databricks SQL Warehouse, Dagster steuert (dagster-dbt). Jedes dbt-Modell ist in Dagster ein
Asset direkt hinter den raw-Assets, die Lineage geht also von der API bis zum Mart.

## Aufbau in Unity Catalog

| Catalog | Schema | Inhalt | Materialisierung |
|---|---|---|---|
| `raw` | `raw_meteoschweiz`, `raw_slf`, `raw_openmeteo`, `raw_euregio`, `raw_anena` | Volume `landing`: Rohdateien von Dagster, 30 Tage | Dateien |
| `meteoschweiz`, `slf`, `openmeteo`, `euregio`, `anena` | `stg` | typisiert, umbenannt, dedupliziert, 1 Zeile pro Quell-Datensatz. **Persistente Historie** | incremental (merge), nie full-refresh |
| | `ods` | konform und integriert: Stationen beider Netze, Langformat mit Einheiten, Bulletin zerlegt | table / view |
| | `mart` | Star-Schema für Auswertungen: `dim_*`, `fct_*` (H3-Zelle als Geo-Brücke) | table / incremental |
| | `meta` | Ladeprotokoll, Frische, dbt-Lauf- und Testresultate, Data Contract, Glossar | view / table / seed |

Tabellenname = Teil des Modellnamens nach `__`: `models/slf/mart/mart_slf__fct_snow_daily.sql` → `slf.mart.fct_snow_daily`.

### MeteoSchweiz (`meteoschweiz.*`)

- `stg.stations`, `stg.parameters` (Meta-CSVs, Windows-1252 → als ISO-8859-1 gelesen), `stg.measurements_daily`
  (Tageswerte im Langformat: Station, Tag, Parameter, Wert; recent + historical, jüngste Ladung gewinnt)
- `ods.station`, `ods.parameter`, `ods.measurement_daily` (View)
- `mart.dim_station` (H3 r8), `mart.dim_parameter`, `mart.dim_date`, `mart.fct_weather_daily` (breit: Temperatur,
  Niederschlag, Schnee, Sonne, Wind; inkrementell)

### SLF (`slf.*`)

- `stg.stations`, `stg.imis_daily_snow`, `stg.study_plot_daily`, `stg.imis_measurements` (Langformat),
  `stg.bulletins` (ganzes CAAML-Bulletin als JSON), `stg.avalanche_accidents`
- `ods.station`, `ods.snow_daily`, `ods.imis_measurement` (View), `ods.bulletin_danger_rating`,
  `ods.bulletin_avalanche_problem`, `ods.avalanche_accident`
- `mart.dim_station`, `mart.dim_date`, `mart.dim_warning_region`, `mart.fct_snow_daily`, `mart.fct_imis_daily`,
  `mart.fct_avalanche_danger_daily`, `mart.fct_avalanche_accident`

### Open-Meteo (`openmeteo.*`)

- `stg.accident_weather`, `ods.accident_weather_daily`, `mart.fct_accident_weather` (Wetter vor jedem
  Lawinenunfall, Join über `accident_key`). Details: [openmeteo.md](openmeteo.md).

### Euregio (`euregio.*`)

Lawinenereignisse von avalanche.report (Tirol ab 1992, Kärnten; Südtirol/Trentino noch leer).

- `stg.incidents` (eine Zeile pro Meldung, Schlüssel = UUID, jüngste Ladung gewinnt; ganze Meldung in
  `incident_json`)
- `ods.incident` (Gefahrenstufe und Lawinengrösse als Zahl, Datum in Lokalzeit, `is_open_license`),
  `ods.incident_avalanche_problem`
- `mart.dim_date`, `mart.fct_avalanche_incident` (H3 r8), `mart.fct_incident_avalanche_problem`

`is_open_license = false` heisst: Ereignis vor dem 1.10.2026, also (fast sicher) LAWIS-Import, nicht CC BY.
Nicht veröffentlichen. Details: [lawinen-ausland.md](lawinen-ausland.md).

### ANENA (`anena.*`)

Lawinenunfälle Frankreich aus den XLSX der ANENA (1980/81–2022/23 und 2024/25; vor 1999/2000 nur tödliche).

- `stg.accidents` (eine Zeile pro Tabellenzeile, ganze Zeile in `record`), `ods.accident` (aktueller Stand pro
  Zeitraum), `mart.dim_date`, `mart.fct_avalanche_accident`

Die XLSX liest das Makro `excel_records` (`transform/macros/excel.sql`): jüngste Partition, jede Datei einzeln mit
`read_files(format => 'excel', headerRows => 1)` (oder Kopfzeile suchen mit `headerRows => 0`), Spaltennamen
klein und ohne Akzente. Die Sphinx-Exporte (18 Spalten) und die Tabelle 2024/25 (37 Spalten) landen in einem
Modell; was eine Datei nicht hat, bleibt NULL. Keine Lizenz angegeben: nur privat.

### Lawinenunfälle CH/AT/FR (`lawinenunfaelle.*`)

Zusammenführung der Unfälle aus `slf`, `euregio` und `anena` (liest nur deren Marts, kein stg):
`ods.accident`, `mart.fct_avalanche_accident` (privat), `mart.fct_avalanche_accident_public` (View, nur
`is_shareable`), `mart.agg_accident_season`, `mart.dim_date`, `meta.unmapped_value`. Mapping der Quellcodes,
Abdeckung und Lizenz in Seeds. Details: [lawinenunfaelle.md](lawinenunfaelle.md).

### meta (pro Produkt)

| Tabelle | Quelle |
|---|---|
| `load_log` | Dateiliste des Landings (Name, Grösse, Zeit), bleibt nach dem Archivieren erhalten |
| `freshness` | letzte Ladung pro Datensatz gegen `datasets.max_age_days` → `ok` / `stale` / `missing` |
| `dbt_run_results` | jedes Modell, jeder Seed und Test pro dbt-Lauf (on-run-end) |
| `data_contract`, `datasets`, `glossary` | Seeds in `transform/seeds/<produkt>/` |

`_manifest.json` lässt sich aus SQL nicht lesen (Spark ignoriert Dateien mit `_` am Anfang); das Ladeprotokoll
kommt deshalb aus der Dateiliste.

## Wie die Rohdateien gelesen werden

`read_files` direkt auf das Volume (Makros in `transform/macros/landing.sql`). CSVs werden zeilenweise gelesen und
pro Datei über die eigene Kopfzeile in eine `map<spaltenname, wert>` umgewandelt. Damit stören unterschiedliche
Spaltensätze pro Station nicht, und eine fehlende Spalte gibt NULL statt Fehler. Inkrementelle Läufe lesen nur
die load_date-Partitionen ab der letzten Ladung minus `landing_lookback_days` (3).

**MeteoSchweiz (seit Patch 0008):** Jede Ladung von `smn_d_recent`, `smn_precip_d_recent` und den Metadaten enthält
den ganzen aktuellen Stand. Darum liest stg nur die **jüngste** `load_date`-Partition (Makro `latest_partition`,
ein `LIST` auf den Ordner, ohne Dateiinhalt). Die Tageswerte werden ohne `from_csv`/map geparst: pro Zeile
`split(';')`, Kopfzeile pro Datei, `posexplode` ins Langformat (Makro `meteoschweiz_daily_long` in
`transform/macros/meteoschweiz.sql`). Vorher las ein Lauf alle ~30 Partitionen (≈ 9000 Dateien) auf einmal, was
auf dem Free-Edition-Warehouse die Executors abstürzen liess (`TASK_FAILED_EXECUTOR_LOSS`, Exit 134).
Falls `LIST` Probleme macht: `--vars '{use_latest_partition: false}'` liest wieder alle Partitionen.

Die **Historie** (`*_d_historical.csv`, gross) liest das normale Modell nicht. Sie wird einmalig bzw. nach einem
historischen raw-Backfill in Batches geladen:

- Dagster: Job `meteoschweiz_historical_backfill_job` starten (Config `batch_size`, Standard 15 Dateien pro Batch,
  `networks: [smn, smn_precip]`).
- oder von Hand: `dbt run-operation backfill_meteoschweiz_historical --args '{batch_size: 10}'`
  (im Container: `docker compose exec daemon dbt run-operation backfill_meteoschweiz_historical
  --project-dir /opt/dagster/transform --profiles-dir /opt/dagster/transform --args '{batch_size: 10}'`).

Das Makro merged jeden Batch in `meteoschweiz.stg.measurements_daily` und danach in `mart.fct_weather_daily`.
Es ist wiederholbar (merge auf `_key`); bricht es ab, einfach mit kleinerem `batch_size` neu starten.
Voraussetzung: die Gruppe `meteoschweiz` wurde einmal materialisiert (stg und mart existieren).

`DBT_THREADS` steht neu auf 2, damit nicht vier schwere Modelle gleichzeitig auf dem kleinen Warehouse laufen.

**Wichtig:** Das Landing hält nur 30 Tage. Die Historie liegt danach nur noch in `stg` (und im Drive-Archiv).
Darum sind die stg-Modelle mit `full_refresh: false` geschützt. Ein `dbt build --full-refresh` baut stg nicht neu.

## Orchestrierung

- Gruppen `meteoschweiz` und `slf` in Dagster, Jobs `meteoschweiz_dbt_job` und `slf_dbt_job` (`dbt build` = run + test).
- Gruppen `euregio` und `anena`, gemeinsamer Job `lawinen_ausland_dbt_job`, Sensor `lawinen_ausland_dbt_after_raw`
  (nach `lawinen_ausland_job`, startet gestoppt).
- Gruppe `lawinenunfaelle`, Job `lawinenunfaelle_dbt_job`, Sensor `lawinenunfaelle_dbt_after_upstream` (nach
  `slf_dbt_job` oder `lawinen_ausland_dbt_job`, startet gestoppt).
- Sensoren `meteoschweiz_dbt_after_raw` (nach `meteoschweiz_job`) und `slf_dbt_after_raw` (nach `slf_daily_job` /
  `slf_weekly_job`). Starten gestoppt. Von Hand materialisierte raw-Assets lösen sie nicht aus.
- Sensor `motherduck_after_dbt`: kopiert nach jedem dbt-Job die Marts nach MotherDuck (startet gestoppt), Details:
  [motherduck.md](motherduck.md).
- Tests stehen zuerst auf `warn` (Formate an echten Dateien bestätigen), Schlüssel-Tests auf `error`.

## Einrichtung

1. Catalogs anlegen (SQL Editor, als Owner des Tokens):
   ```sql
   CREATE CATALOG IF NOT EXISTS meteoschweiz COMMENT 'Data Product MeteoSchweiz (OGD, Quelle: MeteoSchweiz)';
   CREATE CATALOG IF NOT EXISTS slf COMMENT 'Data Product SLF (CC BY 4.0, Quelle: SLF)';
   CREATE CATALOG IF NOT EXISTS euregio COMMENT 'Data Product Euregio-Lawinenereignisse (avalanche.report; LAWIS-Historie nicht offen lizenziert)';
   CREATE CATALOG IF NOT EXISTS anena COMMENT 'Data Product ANENA-Lawinenunfälle Frankreich (keine Lizenz, nur privat)';
   CREATE CATALOG IF NOT EXISTS lawinenunfaelle COMMENT 'Data Product Lawinenunfälle CH/AT/FR (privat; öffentlich nur mart.fct_avalanche_accident_public)';
   ```
   Die Schemas `stg`, `ods`, `mart`, `meta` legt dbt selbst an. Gehört das Token einem anderen Principal als die
   Catalogs, braucht es zusätzlich `GRANT USE CATALOG, CREATE SCHEMA ON CATALOG meteoschweiz TO …` (ebenso `slf`)
   und `GRANT USE CATALOG ON CATALOG raw`, `GRANT USE SCHEMA, READ VOLUME ON SCHEMA raw.raw_meteoschweiz TO …`
   (ebenso `raw.raw_slf`).
2. In `dagster/.env`: `DATABRICKS_HTTP_PATH` (SQL Warehouse → Connection details → HTTP path) ergänzen und prüfen,
   dass `KPDW_CATALOG=raw` ist.
3. Optional lokal testen (Mac, im Repo-Root):
   ```bash
   python3 -m venv .venv && .venv/bin/pip install "dbt-databricks>=1.13,<1.14"
   set -a; source dagster/.env; set +a
   cd transform
   ../.venv/bin/dbt debug --profiles-dir .
   ../.venv/bin/dbt build --profiles-dir . --select tag:meteoschweiz
   ../.venv/bin/dbt build --profiles-dir . --select tag:slf
   ```
4. Committen und pushen. CI baut das Image jetzt aus dem Repo-Root (`docker build -f dagster/Dockerfile .`) und
   erzeugt dabei mit `dbt parse` das Manifest.
5. Pi: `DATABRICKS_HTTP_PATH` auch in `.env` auf dem Pi, dann `docker compose pull && docker compose up -d --no-build`.
6. Im Dagster-UI die Gruppen `meteoschweiz` und `slf` einmal ganz materialisieren, dann einmal den Job
   `meteoschweiz_historical_backfill_job` (Historie). Danach die beiden Sensoren einschalten.
7. Kontrolle:
   ```sql
   SELECT * FROM meteoschweiz.meta.freshness;
   SELECT * FROM slf.meta.freshness;
   SELECT status, resource_type, count(*) FROM slf.meta.dbt_run_results
   WHERE run_started_at > current_date() - 1 GROUP BY ALL;
   ```

## An echten Dateien prüfen (erster Lauf)

Gebaut gegen Doku und Beispiele, nicht gegen die Dateien im Volume. Nach dem ersten Lauf ansehen:

- SLF `stations.csv`, `daily_snow.csv`, `all-stations.csv`: Spaltennamen (erwartet `station_code`, `measure_date`,
  `HS`, `HN_1D`, `HNW_1D`, `lon`, `lat`, `elevation`, `canton_code`, `type`). Spalte `record` in `slf.stg.stations`
  zeigt die ganze Zeile.
- EnviDat-Unfälle, v. a. `fatal_avalanche_accidents`: Trennzeichen und Spalten (`record` in `slf.stg.avalanche_accidents`).
- Bulletin: Struktur der `bulletin-list`-Antwort (`slf.stg.bulletins` leer = anderes Format).
- MeteoSchweiz-Kürzel für Schnee im Niederschlagsnetz (`hto000d0`, `hns000d0`) und Böen (`fu3010d1`) in
  `meteoschweiz.mart.dim_parameter` nachsehen; fehlende Kürzel geben nur leere Spalten.

```sql
-- Kopfzeilen aller SLF-CSVs im Landing
SELECT DISTINCT regexp_extract(_metadata.file_path, '/landing/([^/]+)/', 1) AS dataset, value AS header
FROM read_files('/Volumes/raw/raw_slf/landing/*/load_date=*/*.csv', format => 'text')
WHERE value RLIKE '(^|[,;"])(station_code|avalanche[._]id|date)([,;"]|$)'
LIMIT 50;
```
