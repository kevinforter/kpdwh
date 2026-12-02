# KPDWP – Gratis-Tooling (Vorschläge)

Legende: ⭐ = Empfehlung für den Start · ➕ = sinnvolle Ergänzung · 🔁 = Alternative

## Ingestion (Extract & Load)

| Tool | Bewertung | Warum |
|---|---|---|
| **dlt (dlthub)** ⭐ | Open Source, reine Python-Library | REST-API-Sources mit Pagination, Inkrementalität, Schema-Evolution und Ladeprotokoll out of the box. Schreibt nach Databricks, Parquet auf R2 oder Filesystem. Läuft in jedem Prefect-Flow. Passt ideal zu ACLED, UCDP, REST Countries. |
| Python + `requests`/`httpx` ➕ | – | Für Sonderfälle (STAC-Kacheln, SLF-Spezialformate). |
| `pystac-client` + `rasterio`/GDAL ➕ | Open Source | swissALTI3D und MeteoSchweiz STAC abfragen, Raster verarbeiten. |
| Fivetran Free 🔁 | Free-Plan mit MAR-Limit | Nur sinnvoll, wo es einen fertigen Connector gibt – für diese Quellen eher nicht. |
| Airbyte OSS / Meltano 🔁 | Open Source | Funktioniert, braucht aber eigenes Hosting (Airbyte) bzw. bringt wenig Mehrwert gegenüber dlt. |

## Orchestrierung

| Tool | Bewertung | Warum |
|---|---|---|
| **Prefect Cloud (Free)** ⭐ | bereits im Einsatz | Managed Work Pool → kein eigener Rechner nötig; Retries, Schedules, Blocks für Secrets. |
| GitHub Actions ➕ | gratis für öffentliche Repos, Kontingent für private | Für dbt-Build/Test (CI) und einfache Cron-Jobs. |
| Databricks Jobs ➕ | in Free Edition (max. 5 parallele Tasks) | Für Schritte *innerhalb* Databricks (z. B. `read_files` → bronze, dbt-Task). |
| Dagster OSS / Kestra 🔁 | Open Source | Stark (Asset-Lineage), braucht aber eigenes Hosting. |

## Speicher / Lake

| Tool | Bewertung | Warum |
|---|---|---|
| **Unity Catalog Volumes** ⭐ | in Free Edition | Landing Zone direkt im Catalog, keine externen Credentials nötig. |
| **Cloudflare R2** ⭐ | 10 GB gratis, kein Egress | Unabhängiges Rohdaten-Archiv (Parquet) – DWH bleibt neu aufbaubar, falls das Free-Konto verschwindet. |
| Google Drive ➕ | bereits vorhanden (5 TB) | Nur als Archiv für grosse Raster (swissALTI3D), nicht als Abfrage-Lake. |
| Delta Lake ⭐ | Standard in Databricks | Tabellenformat für bronze–gold. |
| DuckLake / Iceberg 🔁 | Open Source | Interessant, falls später ein zweites Engine (DuckDB) direkt auf R2 arbeiten soll. |

## Transformation

| Tool | Bewertung | Warum |
|---|---|---|
| **dbt Core + dbt-databricks** ⭐ | Open Source | Gesetzt. Läuft gegen das SQL Warehouse; `persist_docs` schreibt Beschreibungen in Unity Catalog. |
| dbt-Packages ⭐ | Open Source | `dbt_utils` (Date Spine, Surrogate Keys), `dbt_expectations` (DQ-Tests), `codegen` (Staging-Modelle generieren). |
| dbt-duckdb ➕ | Open Source | Lokal/CI gegen Beispieldaten testen, ohne Free-Edition-Quota zu verbrauchen. |
| SQLFluff + pre-commit ➕ | Open Source | Einheitlicher SQL-Stil. |
| Databricks Spatial SQL (`ST_*`, `h3_*`) ⭐ | eingebaut | Geo-Joins Stationen ↔ Unfälle ↔ Terrain. |

## Datenqualität & Observability

| Tool | Bewertung | Warum |
|---|---|---|
| **dbt Tests + dbt_expectations** ⭐ | Open Source | Basis-DQ direkt im Modell. |
| **elementary (OSS)** ⭐ | Open Source dbt-Package | Testresultate, Anomalien, Freshness → Tabellen in `meta` + HTML-Report. |
| Soda Core / Great Expectations 🔁 | Open Source | Nur nötig, wenn DQ auch *vor* dbt (Landing) geprüft werden soll. |

## Datenkatalog

| Tool | Bewertung | Warum |
|---|---|---|
| **Unity Catalog** ⭐ | eingebaut | Kommentare, Tags, Lineage, Suche – reicht für den Anfang. |
| **dbt Docs auf GitHub Pages** ⭐ | gratis | Öffentlich/privat lesbarer Katalog mit Lineage-Graph. |
| OpenMetadata / DataHub 🔁 | Open Source | Vollwertiger Katalog (Glossar, Ownership). Braucht Docker-Hosting → später, wenn der Katalog wirklich gross wird. |

## Nutzung / BI

| Tool | Bewertung | Warum |
|---|---|---|
| **Databricks AI/BI Dashboards + Genie** ⭐ | eingebaut | Keine weitere Infrastruktur. |
| Evidence.dev ➕ | Open Source | Markdown + SQL → statische Report-Seite, gut für Karten/Storytelling. |
| Streamlit 🔁 | Open Source | Interaktive Geo-Apps (z. B. Lawinenkarte). |

## CI/CD & Infrastruktur

| Tool | Bewertung | Warum |
|---|---|---|
| **Databricks Asset Bundles** ⭐ | eingebaut (CLI) | Catalog/Schemas/Volumes/Jobs als Code in `infra/`. |
| **GitHub Actions** ⭐ | gratis | `dbt build` auf PR, Deploy auf `main`, dbt Docs → Pages. |
| uv ➕ | Open Source | Schnelles Python-Env-Management für ingestion/ und transform/. |

## Empfohlener Minimal-Stack für den Start

```
Prefect Cloud  →  dlt  →  UC Volume (+ R2-Kopie)  →  dbt (dbt-databricks)  →  Unity Catalog + dbt Docs
                                                      └─ dbt_utils, dbt_expectations, elementary
CI/CD: GitHub Actions + Databricks Asset Bundles
```
