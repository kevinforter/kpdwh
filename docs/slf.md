# Quelle: SLF-Datenservice (Schnee und Lawinen)

Dritte angebundene Quelle. Sechs Dagster-Assets in der Gruppe *raw_slf*. Alles ist offen, ohne Registrierung
und ohne Key, Lizenz **CC BY 4.0** mit Quellenangabe «SLF» (Link auf www.slf.ch). Die APIs sind laut SLF
nicht für hohe Last gebaut: die Assets laden sequenziell, wenige Anfragen pro Lauf.

| Asset | Quelle | Datensatz-Ordner | Inhalt |
|---|---|---|---|
| `raw_slf/stations_landing` | measurement-data.slf.ch | `imis_stations`, `study_plot_stations` | Stationen (Code, Name, WGS84, Höhe, Kanton, Typ) |
| `raw_slf/live_measurements_landing` | measurement-api.slf.ch | `imis_measurements_24h`, `imis_precipitation_24h`, `imis_daily_snow_api`, `study_plot_measurements_24h` | Live-API (JSON): IMIS 30-min-Werte und 10-min-Niederschlag der letzten 24 h, IMIS-Tageswerte der letzten 7 Tage, Messfelder 24 h |
| `raw_slf/bulletin_landing` | aws.slf.ch | `bulletin_json` (`bulletin_geojson`) | Lawinenbulletin CAAML v5 über `bulletin-list`, neueste 10 Ausgaben |
| `raw_slf/imis_archive_landing` | measurement-data.slf.ch | `imis_daily_snow` (`imis_by_station`) | IMIS-Tageswerte HS/HN_1D aller Stationen, ganze Reihe (~55 MB); Halbstundenwerte nur per Config |
| `raw_slf/study_plot_archive_landing` | measurement-data.slf.ch | `study_plot_measurements` | Manuelle Messfelder HS/HN_1D/HNW_1D, ganze Reihe aller Stationen (~90 MB) |
| `raw_slf/avalanche_accidents_landing` | EnviDat (CKAN-API) | `avalanche_accidents`, `fatal_avalanche_accidents` | Lawinenunfälle seit 1970/71 und tödliche seit 1936/37, alle CSV-Ressourcen der Pakete |

```
/Volumes/<KPDW_CATALOG>/raw_slf/landing/<datensatz>/load_date=YYYY-MM-DD/<datei>  + _manifest.json
```

Wie bei MeteoSchweiz: Dateien **unverändert** mit Originalnamen (Live-API und Bulletin als `<datensatz>.json`
bzw. `bulletins_<lang>_<format>_offset<n>.json`), `_manifest.json` mit URL, Bytes, SHA-256 und dem Änderungsdatum
laut Quelle. Ein zweiter Lauf am selben Tag ersetzt die Partition. Schema `raw_slf` und Volume `landing` legt das
erste Asset an (idempotent, parallele Assets stören sich nicht). `429`/`5xx` → bis zu 3 Wiederholungen.

## Was nicht drin ist (Entscheid)

- **Warnregionen** (`aws.slf.ch/api/warningregion/`): Doku lädt nur per JavaScript, Endpunkte nicht verifizierbar;
  laut Drittquellen liefert die alte Adresse keine Regionen mehr. Die Polygone stecken im Bulletin-GeoJSON
  (`formats: ["json", "geojson"]`), das reicht für die Zuordnung.
- **Extremwertstatistiken** (Gumbel-Plots): nur Grafiken.
- **IMIS-Snowpack-Modellwerte**: im Archiv nicht als eigener Ordner sichtbar, später prüfen.
- Bulletin-PDFs und Iconkarten (`/api/bulletin/document/`): keine Daten fürs DWH.

## Schedules

| Schedule | Wann (Europe/Zurich) | Assets |
|---|---|---|
| `slf_daily_job_schedule` | täglich 18:30 | `live_measurements_landing`, `bulletin_landing` |
| `slf_weekly_job_schedule` | Montag 07:00 | `stations_landing`, `imis_archive_landing`, `study_plot_archive_landing`, `avalanche_accidents_landing` |

Beide starten gestoppt. Täglich 18:30: das Abendbulletin (17:00) ist draussen; die Liste der neuesten 10 Ausgaben
enthält auch das Morgen-Update (08:00) und überbrückt ein paar ausgefallene Läufe, dbt dedupliziert über
`bulletinID`. Die Live-Werte decken nur 24 h ab: fällt ein Tag aus, füllen die wöchentlichen Archiv-Dumps
(`imis_daily_snow`, ganze Reihe) die Lücke für die Tageswerte; Halbstundenwerte bei Bedarf per Backfill.

## Config (Launchpad)

`load_date` (leer = heute) haben alle. Dazu:

| Asset | Feld | Standard | Werte |
|---|---|---|---|
| `live_measurements_landing` | `datasets` | `[]` = alle 4 | z. B. `["imis_measurements_24h"]` |
| `bulletin_landing` | `languages` | `["de"]` | `de`, `fr`, `it`, `en` |
| | `formats` | `["json"]` | `json` (CAAML v5), `geojson` (Bulletin + Polygone) |
| | `limit` / `pages` | `10` / `1` | Backfill: z. B. `limit: 50, pages: 100`, stoppt bei der ersten leeren Seite |
| `imis_archive_landing` | `daily_snow` | `true` | `daily_snow.csv` |
| | `by_station` | `[]` = keine | `["*"]` = alle (~366 Dateien, ~10 GB), sonst Codes wie `["WFJ2", "SLF2"]` |
| | `include_pluvio` | `true` | auch `<CODE>_pluvio.csv` |

## Einrichtung (einmalig)

1. In `.env` nichts Neues (nur `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `KPDW_CATALOG` wie bisher).
2. Nach Push und CI auf dem Pi: `docker compose pull && docker compose up -d --no-build`.
3. Im UI alle sechs Assets der Gruppe `raw_slf` einmal materialisieren, Pfade/Bytes in den Metadaten prüfen.
4. Backfill Bulletin-Historie: `bulletin_landing` mit `{"limit": 50, "pages": 200}` (stoppt von selbst am Ende).
5. Optional Backfill Halbstundenwerte: `imis_archive_landing` mit `{"daily_snow": false, "by_station": ["*"]}`
   (~10 GB, dauert; zuerst mit 2–3 Stationen testen).
6. Schedules `slf_daily_job_schedule` und `slf_weekly_job_schedule` einschalten.

Ab dbt (noch nicht gebaut, vorher an echten Dateien prüfen): Zeitstempel `measure_date` in UTC, `hyear` =
hydrologisches Jahr; IMIS-Niederschlag bis ~2017 30-min-Summen, danach ereignisbasiert (10/60 min);
Tageswerte um 06 UTC. Schlüssel `station_code` + `measure_date`, Dedup über Partitionen (Live-API vs. Archiv).
Unfälle: beide Dateiversionen liegen im Ordner (`version2_…` ist die neuere), Spalten an der Datei prüfen.
