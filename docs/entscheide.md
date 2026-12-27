# KPDWP – Architekturentscheide (Stand Dez 2026)

Diese Entscheide ersetzen die entsprechenden Teile in `architektur.md` (v0.1).

| Thema | Entscheid | Ersetzt |
|---|---|---|
| Orchestrierung | **Dagster**, selbst gehostet (Podman lokal, später Raspberry Pi) | Prefect Cloud |
| Lake / Landing | **Unity Catalog Managed Volumes** | Cloudflare R2, Google Drive |
| Ladeprinzip | **ELT**: Rohdaten unverändert laden, Transformation nur in **dbt** | – |
| Serving | **MotherDuck**: Kopie der Marts für AvaDash, Details: [motherduck.md](motherduck.md) | AvaDash direkt auf Databricks |
| CI/CD | GitHub Actions: Dagster-Definitionen prüfen, Image nach GHCR (amd64 + arm64); Host zieht das Image | – |

## Namenskonvention

| Schicht | Ort | Inhalt | Wer schreibt |
|---|---|---|---|
| Raw | Catalog `raw`, Schema `raw_<quelle>` (z. B. `raw.raw_meteoschweiz`) | Managed Volume `landing` mit Rohdateien | Dagster |
| Data Product | ein Catalog pro Produkt (`meteoschweiz`, `slf`) mit Schemas `stg` → `ods` → `mart` und `meta` | stg typisiert/dedupliziert (persistente Historie), ods konform, mart Dims & Facts, meta Ladeprotokoll/Frische/Tests/Data Contract | dbt (über dagster-dbt) |

Transformation rechnet auf Databricks (SQL Warehouse), Dagster orchestriert. Details: [dbt.md](dbt.md).

Dateipfad im Volume: `/Volumes/raw/raw_<quelle>/landing/<datensatz>/load_date=YYYY-MM-DD/`

Hinweis: Weil die Rohdaten nicht mehr zusätzlich in R2/Drive liegen, hängt die Wiederherstellbarkeit am Databricks-Konto (Free Edition, kein SLA). Rohdaten sollten deshalb jederzeit neu aus den Quellen ladbar sein.

## Aufbewahrung der Rohdateien

Rohdateien bleiben **30 Tage** im Landing-Volume. Danach verschiebt das Dagster-Asset `landing_archive` sie per rclone nach Google Drive (`gdrive:kpdw-archive/…`) und löscht sie erst nach erfolgreicher Prüfung im Volume. Details: [archiv.md](archiv.md).
