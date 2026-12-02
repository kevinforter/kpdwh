# KPDWP – Architektur-Skizze (v0.1, Dez 2026)

> Ziel: Ein persönlicher Datenkatalog über zwei Themenwelten –
> **Alpin** (SLF, MeteoSchweiz, swissALTI3D) und **Konflikt / Humanitär** (ACLED, UCDP, AWSD) –
> verbunden über gemeinsame Dimensionen (Land, Zeit, Geo).
> Databricks Free Edition = DWH, dbt = Transformation.

## 1. Übersicht

```mermaid
flowchart LR
    subgraph SRC["Quellen"]
        SLF["SLF Datenservice<br/>IMIS, Unfälle, Bulletin"]
        MCH["MeteoSchweiz OGD<br/>STAC API, CSV"]
        ALTI["swissALTI3D<br/>STAC, GeoTIFF/COG"]
        ACLED["ACLED API<br/>OAuth, JSON/CSV"]
        UCDP["UCDP<br/>GED/UCDP CSV + API"]
        AWSD["Aid Worker Security DB<br/>CSV-Export"]
        RC["REST Countries<br/>JSON"]
    end

    subgraph ORCH["Orchestrierung & Ingestion (ausserhalb Databricks)"]
        PF["Prefect Cloud<br/>(Managed Work Pool)"]
        DLT["dlt (dlthub)<br/>Extract + Load"]
        GEO["Raster-Preprocessing<br/>rasterio / GDAL"]
    end

    subgraph LAKE["Landing Zone (Rohdaten, unveränderlich)"]
        R2[("Cloudflare R2<br/>Parquet/JSON/CSV")]
        GD[("Google Drive<br/>Gross-Raster-Archiv")]
    end

    subgraph DBX["Databricks Free Edition – Unity Catalog: kpdwp"]
        VOL[["landing<br/>UC Volume"]]
        BR["bronze<br/>Delta, 1:1 Quelle"]
        SI["silver<br/>bereinigt, typisiert, konform"]
        GO["gold<br/>Marts / Facts & Dims"]
        META["meta<br/>Ladeprotokoll, DQ-Ergebnisse"]
    end

    subgraph DBT["dbt Core + dbt-databricks"]
        MOD["Models · Tests · Docs<br/>(GitHub Actions / Databricks Job)"]
    end

    subgraph USE["Nutzung"]
        DASH["AI/BI Dashboards<br/>+ Genie"]
        ML["ML-Notebooks<br/>(z. B. Lawinen-ML)"]
        CAT["Datenkatalog<br/>Unity Catalog + dbt Docs"]
    end

    SRC --> DLT
    ALTI --> GEO
    PF -. steuert .-> DLT
    PF -. steuert .-> GEO
    PF -. triggert .-> MOD
    DLT --> R2
    DLT --> VOL
    GEO --> GD
    GEO -->|abgeleitete Kennzahlen<br/>Höhe/Neigung/Exposition| VOL
    R2 -->|read_files / COPY INTO| BR
    VOL --> BR
    BR --> SI --> GO
    MOD --- BR
    MOD --- SI
    MOD --- GO
    MOD --> META
    GO --> DASH
    GO --> ML
    SI --> CAT
    GO --> CAT
```

## 2. Wichtige Randbedingungen (Free Edition)

| Einschränkung | Konsequenz für die Architektur |
|---|---|
| Nur Serverless-Compute, ausgehender Internetzugriff nur auf wenige vertrauenswürdige Domains | **API-Calls nicht aus Databricks**, sondern aus Prefect Cloud / GitHub Actions. Databricks liest nur bereits gelandete Dateien. |
| Keine eigenen Workspace-Storage-Locations | Rohdaten primär in ein **UC Volume** schreiben (Files API / Databricks SDK). R2 als zusätzliches, Databricks-unabhängiges Archiv. |
| 1 SQL Warehouse (2X-Small), max. 5 parallele Job-Tasks, 1 aktive Pipeline pro Typ | dbt mit wenigen Threads (2–4), inkrementelle Modelle, Jobs zeitlich staffeln. |
| Fair-Use-Quota, kein SLA, Konto kann bei Inaktivität gelöscht werden | Rohdaten **immer auch ausserhalb** halten (R2/Drive) → DWH jederzeit neu aufbaubar. Code + dbt im Git. |
| Nicht-kommerzielle Nutzung | passt zum Privatprojekt; Lizenzen von ACLED/AWSD ebenfalls beachten (keine Weiterverbreitung der Rohdaten). |

## 3. Schichten & Namenskonvention

Catalog `kpdwp` (bestehende Objekte in `workspace.meteoswiss` / `hive_metastore.raw_data` schrittweise migrieren).

| Schicht | Schema | Inhalt | Wer schreibt | Materialisierung |
|---|---|---|---|---|
| Landing | `kpdwp.landing` (Volumes je Quelle) | Rohdateien, Pfad `/<quelle>/<datensatz>/load_date=YYYY-MM-DD/` | Prefect/dlt | Dateien |
| Bronze | `kpdwp.bronze` | 1:1 Quelle + Metaspalten `_loaded_at`, `_source_file`, `_batch_id`. Tabellen `brz_<quelle>__<datensatz>` | dbt (`read_files`) oder dlt direkt | Delta, append/incremental |
| Silver | `kpdwp.silver` | typisiert, dedupliziert, Koordinaten vereinheitlicht (LV95 → WGS84), ISO3-Ländercodes. `slv_<quelle>__<entität>` | dbt | incremental (merge) |
| Gold | `kpdwp.gold` | konforme Dims & Facts, themenübergreifend: `dim_country`, `dim_date`, `dim_station`, `fct_conflict_event`, `fct_aid_worker_incident`, `fct_weather_daily`, `fct_avalanche_accident` | dbt | table / incremental |
| Meta | `kpdwp.meta` | Ladeprotokoll, dbt-Artefakte, Testresultate (elementary) | Prefect/dbt | Delta |

## 4. Konforme Dimensionen (der "Kitt" des Katalogs)

```mermaid
erDiagram
    DIM_COUNTRY ||--o{ FCT_CONFLICT_EVENT : "iso3"
    DIM_COUNTRY ||--o{ FCT_AID_WORKER_INCIDENT : "iso3"
    DIM_DATE ||--o{ FCT_CONFLICT_EVENT : "event_date"
    DIM_DATE ||--o{ FCT_AID_WORKER_INCIDENT : "incident_date"
    DIM_DATE ||--o{ FCT_WEATHER_DAILY : "date"
    DIM_DATE ||--o{ FCT_AVALANCHE_ACCIDENT : "date"
    DIM_STATION ||--o{ FCT_WEATHER_DAILY : "station_id"
    DIM_TERRAIN_CELL ||--o{ FCT_AVALANCHE_ACCIDENT : "h3_cell"
    DIM_TERRAIN_CELL ||--o{ DIM_STATION : "h3_cell"
    DIM_COUNTRY {
        string iso3 PK
        string name_de
        string region
        string subregion
        geometry centroid
    }
    DIM_TERRAIN_CELL {
        string h3_cell PK
        double elevation_m
        double slope_deg
        string aspect
    }
```

- **`dim_country`** aus REST Countries: Brücke für ACLED, UCDP und AWSD (Ländernamen → ISO3-Mapping als dbt-Seed für Sonderfälle).
- **`dim_date`**: generiert (dbt_utils / eigene Spine), inkl. hydrologischem Jahr und Lawinenwinter (Nov–Mai).
- **Geo-Schlüssel H3**: Punkte (Stationen, Unfälle, Konfliktereignisse) → H3-Zelle (Databricks `h3_*`-Funktionen). swissALTI3D wird **vorab** pro H3-Zelle zu Höhe/Neigung/Exposition aggregiert – das Raster selbst landet nicht im DWH.

## 5. Ladeart pro Quelle (Startvorschlag)

| Quelle | Rhythmus | Muster | Bemerkung |
|---|---|---|---|
| MeteoSchweiz OGD | täglich | inkrementell (STAC-Items nach Datum) | bestehenden Flow wiederverwenden |
| SLF (IMIS, Unfälle, Bulletin) | täglich im Winter / saisonal | inkrementell bzw. Full-Refresh (Unfälle) | Quellenzugang je Datensatz prüfen |
| swissALTI3D | einmalig + bei neuer Version | Batch, Raster → H3-Aggregate | 2 m-Kacheln; nur Alpen-AOI verarbeiten |
| ACLED | wöchentlich | inkrementell über `timestamp` + Deletions-Endpoint | OAuth (myACLED) |
| UCDP | monatlich (Candidate) / jährlich (GED) | Full-Refresh pro Version | Versionsspalte mitführen |
| AWSD | monatlich / manuell | Full-Refresh | CSV-Export, keine offizielle API bekannt |
| REST Countries | monatlich | Full-Refresh (SCD2 via dbt snapshot) | klein, ideal als erste Quelle |

## 6. Vorgeschlagene Repo-Struktur

```
kpdw/
├── docs/                  # Architektur, Tooling, Quellen
├── ingestion/
│   ├── sources/           # dlt-Sources je Quelle (acled.py, ucdp.py, ...)
│   └── flows/             # Prefect-Flows (Scheduling, Retries, Benachrichtigung)
├── transform/             # dbt-Projekt (dbt-databricks)
│   ├── models/bronze|silver|gold
│   ├── seeds/             # Mappings (Ländernamen → ISO3, Kantone, ...)
│   ├── snapshots/
│   └── tests/
└── infra/                 # Databricks Asset Bundle (Jobs, Volumes, Grants)
```

## 7. Nächste Schritte

1. Catalog `kpdwp` + Schemas + Volume `landing` anlegen (Asset Bundle in `infra/`).
2. **REST Countries** als Durchstich: dlt → Volume → bronze → `dim_country` (zeigt den ganzen Weg in klein).
3. dbt-Projekt aufsetzen, mit GitHub Actions bauen, Docs auf GitHub Pages.
4. MeteoSchweiz-Flow in die neue Struktur ziehen.
5. ACLED + UCDP → `fct_conflict_event` (gemeinsames Event-Schema).
6. SLF + swissALTI3D → Lawinen-Facts für das ML-Projekt.
