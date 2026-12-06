# KPDWP – Architekturentscheide (Stand Dez 2026)

Diese Entscheide ersetzen die entsprechenden Teile in `architektur.md` (v0.1).

| Thema | Entscheid | Ersetzt |
|---|---|---|
| Orchestrierung | **Dagster**, selbst gehostet (Podman lokal, später Raspberry Pi) | Prefect Cloud |
| Lake / Landing | **Unity Catalog Managed Volumes** | Cloudflare R2, Google Drive |
| Ladeprinzip | **ELT**: Rohdaten unverändert laden, Transformation nur in **dbt** | – |
| CI/CD | GitHub Actions: Dagster-Definitionen prüfen, Image nach GHCR (amd64 + arm64); Host zieht das Image | – |

## Namenskonvention

| Schicht | Schema | Inhalt | Wer schreibt |
|---|---|---|---|
| Raw | `raw_<quelle>` (z. B. `raw_meteoschweiz`, `raw_acled`) | Managed Volume `landing` für Rohdateien + Tabellen 1:1 zur Quelle mit `_loaded_at`, `_source_file` | Dagster |
| Staging | `staging_<quelle>` | typisiert, umbenannt, dedupliziert | dbt |
| Marts | `marts` | konforme Dims & Facts (`dim_country`, `fct_conflict_event`, …) | dbt |

Dateipfad im Volume: `/Volumes/<catalog>/raw_<quelle>/landing/<datensatz>/load_date=YYYY-MM-DD/`

Hinweis: Weil die Rohdaten nicht mehr zusätzlich in R2/Drive liegen, hängt die Wiederherstellbarkeit am Databricks-Konto (Free Edition, kein SLA). Rohdaten sollten deshalb jederzeit neu aus den Quellen ladbar sein.

## Aufbewahrung der Rohdateien

Rohdateien bleiben **30 Tage** im Landing-Volume. Danach verschiebt das Dagster-Asset `landing_archive` sie per rclone nach Google Drive (`gdrive:kpdw-archive/…`) und löscht sie erst nach erfolgreicher Prüfung im Volume. Details: [archiv.md](archiv.md).
