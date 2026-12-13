# Quelle: MeteoSchweiz OGD (SwissMetNet)

Zweite angebundene Quelle. Vier Dagster-Assets in der Gruppe *raw_meteoschweiz*, je zwei pro STAC-Collection:

| Asset | Collection | Inhalt |
|---|---|---|
| `raw_meteoschweiz/smn_meta_landing` | `ch.meteoschweiz.ogd-smn` | Stationen, Parameter, Dateninventar (3 CSVs) |
| `raw_meteoschweiz/smn_data_landing` | `ch.meteoschweiz.ogd-smn` | Messwerte, eine CSV pro Station (~160 Wetterstationen) |
| `raw_meteoschweiz/smn_precip_meta_landing` | `ch.meteoschweiz.ogd-smn-precip` | wie oben, Niederschlagsnetz |
| `raw_meteoschweiz/smn_precip_data_landing` | `ch.meteoschweiz.ogd-smn-precip` | Messwerte, eine CSV pro Station (~140 Niederschlagsstationen) |

Kein API-Key nötig (Open Government Data, Quellenangabe «MeteoSchweiz»).

## Was passiert

1. Metadaten: `GET https://data.geo.admin.ch/api/stac/v1/collections/<collection>` → alle `*.csv` unter `assets`.
2. Messwerte: `GET …/collections/<collection>/items?limit=100` (eine Item = eine Station, Blättern über den `next`-Link),
   dann pro Station die Datei passend zu Granularität und Periode, z. B. `ogd-smn_abo_d_recent.csv`.
3. Jede Datei wird **unverändert** mit Originalnamen abgelegt, dazu ein `_manifest.json` (Station, URL, Bytes,
   SHA-256, STAC-Checksumme und -Zeitstempel). Dateien mit `_` am Anfang ignoriert Spark beim Lesen.

   ```
   /Volumes/<KPDW_CATALOG>/raw_meteoschweiz/landing/<datensatz>/load_date=YYYY-MM-DD/<datei>.csv
   datensatz: smn_meta, smn_d_recent, smn_precip_meta, smn_precip_d_recent, smn_h_historical, smn_m, …
   ```
4. Fehlen Schema `raw_meteoschweiz` oder Volume `landing`, legt das Asset sie an.
5. Ein zweiter Lauf am selben Tag ersetzt die Partition (idempotent). Die Dateien werden einzeln geladen und
   hochgeladen, es liegt nie alles gleichzeitig im RAM (wichtig auf dem Pi).
6. Bei `429`/`5xx` wird bis zu 3× wiederholt (5 s, 10 s, 15 s). Ältere `load_date`-Ordner räumt `landing_archive` weg wie bei den anderen Quellen.

## Granularität (Entscheid)

Standard ist **Tageswerte «recent»** (`d`, 1.1. bis gestern): rund 300 kleine Dateien pro Tag. Das reicht
für Lawinenwinter/Alpin-Analysen, und dbt nimmt pro Station und Datum den Wert aus der jüngsten Partition.
Die komplette Historie wird nicht bei jedem Lauf geladen, sondern einmal per Backfill (siehe unten).

Config der `*_data_landing`-Assets (Launchpad im UI):

| Feld | Standard | Werte |
|---|---|---|
| `granularities` | `["d"]` | `t` 10 min, `h` Stunde, `d` Tag, `m` Monat, `y` Jahr |
| `period` | `recent` | `now` (seit Mitternacht), `recent` (1.1. bis gestern), `historical` (ganze Reihe) |
| `stations` | `[]` = alle | z. B. `["abo", "sma"]` |
| `load_date` | heute | `YYYY-MM-DD` |

`m` und `y` gibt es nur als eine Datei pro Station (ohne Periode), `period` wird für sie ignoriert.
Stundenwerte `recent` sind gegen Jahresende etwa 1–2 MB pro Station, also mehrere hundert MB pro Lauf:
nur einschalten, wenn wirklich gebraucht.

## Einrichtung (einmalig)

1. Nichts in `.env` nötig ausser den bestehenden `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `KPDW_CATALOG`.
2. Dagster neu starten (Mac: `podman compose up -d --build`, Pi: nach Push `docker compose pull && docker compose up -d --no-build`).
3. Im UI die vier Assets der Gruppe `raw_meteoschweiz` einmal materialisieren, Pfade/Anzahl in den Metadaten prüfen.
4. **Backfill** der Historie einmalig: `smn_data_landing` und `smn_precip_data_landing` mit
   `{"granularities": ["d", "m", "y"], "period": "historical"}` materialisieren → `smn_d_historical`, `smn_m`, `smn_y`.
5. Schedule `meteoschweiz_job_schedule` einschalten: täglich 14:00 (Europe/Zurich), startet gestoppt.

## Jahreswechsel

«recent» beginnt am 1.1. neu, die «historical»-Datei wird von MeteoSchweiz nur periodisch nachgeführt.
Damit die letzten Dezembertage sicher drin sind: im Januar (sobald die historical-Dateien aktualisiert sind,
`stac_updated` im Manifest) den Backfill aus Schritt 4 mit `"granularities": ["d"]` wiederholen.

Ab dbt (noch nicht gebaut, vorher an echten Dateien prüfen): CSV mit `;` als Trennzeichen, Schlüssel
`station_abbr` + `reference_timestamp`, Encoding der Meta-CSVs kontrollieren (Umlaute), Parameter-Codes über
`*_meta_parameters.csv` auflösen, Koordinaten aus `*_meta_stations.csv` → `staging_meteoschweiz`.
