# Quelle: Lawinenereignisse Österreich/Euregio und Frankreich

Ergänzt die SLF-Unfälle um die Nachbarländer. Zwei Dagster-Assets, je eine Gruppe und ein Schema, weil es zwei
Herausgeber mit verschiedenen Lizenzen sind. Beide ohne Registrierung und ohne Key. Geprüft im Dezember 2026.

| Asset | Quelle | Datensatz-Ordner | Inhalt |
|---|---|---|---|
| `raw_euregio/incidents_landing` | avalanche.report (JSON-API) | `incidents` | Lawinenereignisse Tirol (ab Saison 1992), Kärnten, Südtirol, Trentino; ein JSON pro Region und Saison |
| `raw_anena/accidents_landing` | anena.org (XLSX-Downloads) | `accidents` | Lawinenunfälle Frankreich, Saisons 1980/81–2022/23 plus Tabelle der letzten Saison; optional PDF-Bilanzen |

```
/Volumes/<KPDW_CATALOG>/raw_euregio/landing/incidents/load_date=YYYY-MM-DD/incidents_<region>_<saison>.json
/Volumes/<KPDW_CATALOG>/raw_anena/landing/accidents/load_date=YYYY-MM-DD/<originaldateiname>.xlsx
```

Ablage wie bei SLF (`slf_core.write_partition`): Dateien unverändert, `_manifest.json` mit URL, Bytes und SHA-256,
ein zweiter Lauf am selben Tag ersetzt die Partition, Schema und Volume legt das Asset selbst an.

## avalanche.report

- Endpunkt: `https://avalanche.report/api/incidents?region=<code>&seasonYear=<jahr>`, das ist dieselbe API, die die
  Seite `avalanche.report/incidents` nutzt. `seasonYear` ist das Startjahr der Saison (1. Oktober bis 30. September).
  Ohne `region` gibt es HTTP 400.
- Stand Dez 2026 liefern nur `AT-07` (Tirol, 300–600 Ereignisse pro Saison ab 2018) und `AT-02` (Kärnten, wenige)
  Daten. `IT-32-BZ` und `IT-32-TN` sind leer, werden aber mitgeladen, damit neue Meldungen automatisch kommen. Die
  übrigen Bundesländer gehören nicht zu avalanche.report.
- Eine Meldung: `id`, `publishedAt`, `publicData` mit `dateTime`, `latitude`/`longitude`, `avalancheRegion`,
  `avalancheSize`/`avalancheType`, `trigger`, `startZone*` (Exposition, Höhe, Neigung), `slabWidth`, `crownDepthAvg`,
  `dangerRating`, `avalancheProblems`, `involvementsFatalitiesBurials` (Beteiligte, Tote, Verschüttete),
  `incidentDescription`, `attachments` (nur Metadaten, Bilder werden nicht geladen).
- Standard sind die laufende und die zwei vorherigen Saisons (12 Anfragen, 2 s Pause), weil Meldungen oft Monate
  später verifiziert oder ergänzt werden. Die Historie lädt man einmal von Hand mit Config `season_from: 1992`
  (gut 140 Anfragen, ca. 5 Minuten).
- Netzwerkfehler (Timeout, Verbindungsabbruch) werden 4-mal wiederholt, mit 30, 60, 120 und 240 s Pause. Anlass:
  Der erste Lauf auf dem Pi (Dez 2026, damals 0.5 s Pause, ganze Historie) brach mit einem TCP-Timeout ab.
- **Lizenz**: CC BY 4.0, Quelle «avalanche.report» bzw. der jeweilige Lawinenwarndienst. **Ausgenommen** sind aus
  LAWIS importierte Ereignisse vor dem 1.10.2026, also fast die ganze Historie. Im privaten DWH okay, nicht
  veröffentlichen. Fair-Use-Policy: Massenabrufe ausserhalb der Spitzenzeiten, eindeutiger User-Agent
  (`kpdw-dagster`).

## ANENA

- Die Seite `https://anena.org/accidents/archives-et-donnees-daccidents-davalanche-en-france/` verlinkt die
  XLSX-Exporte der Unfalldatenbank (Sphinx). Die Dateinamen enthalten das Update-Datum, darum liest das Asset die
  Links bei jedem Lauf von der Seite statt feste URLs zu nutzen. Findet es keine XLSX-Datei, schlägt es fehl.
- Vor 1999/2000 nur tödliche Unfälle, danach alle erfassten. Die Saison 2023/24 gibt es nur als PDF-Bilanz
  (`include_pdfs: true`).
- **Lizenz**: keine angegeben. Nur privat nutzen, Quelle «ANENA» nennen.
- XLSX liest Databricks mit `read_files(..., format => 'excel')` (Excel-Support, Beta), siehe Data Products unten.

## Was nicht drin ist (Entscheid)

- **Italien (AINEVA)**: bietet nur Lawinenbulletins (CAAML v6, Archiv
  `bollettini.aineva.it/albina_files/<datum>/`, ab Nov 2024), keine Unfalldaten.
- **data-avalanche.org**: keine API, XLS-Export nur auf Anfrage per Mail; nicht scrapen.
- **LAWIS** (ganz Österreich): nicht geprüft, die alte `lawis_api` antwortete im Dez 2026 mit HTTP 500.

## Data Products (dbt): `euregio.*` und `anena.*`

Zwei Catalogs, gleiches Muster wie SLF (stg → ods → mart, meta). Modelle unter `transform/models/euregio/` und
`transform/models/anena/`, Übersicht in [dbt.md](dbt.md). In Dagster die Gruppen `euregio` und `anena`, Job
`lawinen_ausland_dbt_job`, Sensor `lawinen_ausland_dbt_after_raw` (nach `lawinen_ausland_job`).

**Euregio** liest die JSON-Dateien als Ganzes und zerlegt jede Meldung mit `from_json` (Zahlen als Text
deklariert und mit `try_cast` gewandelt, damit ein Typwechsel in alten Meldungen nicht die ganze Zeile leert).
Schlüssel ist die UUID der Meldung; jede Woche kommen die letzten drei Saisons neu, die jüngste Ladung gewinnt.
Die Reihe ab 1992 kommt nur aus dem einmaligen Backfill (`season_from: 1992`) und liegt danach nur in
`euregio.stg.incidents`: **der erste dbt-Lauf muss passieren, solange diese Partition im Landing liegt (30 Tage)**,
sonst den Backfill wiederholen.

**ANENA** liest nur die jüngste Partition (jede Ladung enthält alle Dateien), jede XLSX einzeln
(Makro `excel_records`, `headerRows => 1`). Geprüft an den echten Dateien (Dez 2026, 2291 Unfälle):

| Dateien | Spalten | Besonderheiten |
|---|---|---|
| 5 × Sphinx-Export 1980/81–2022/23 | 18: `code accident`, `saison`, `date`, `département`, `commune`, `altitude`, `orientation`, `nb emportés`, `nb ensevelis tête`, `nb décédés`, `nb blessés`, `nb indemnes`, `activité récréative`, `non récréative`, `BRA`, `type départ`, `cause départ`, `dénivelé` | BRA erst ab 1990/91, kein Massiv, keine Koordinaten |
| Tableau 2024/25 | 37, zusätzlich u. a. `massif`, `site`, `coordonnées ZD` (Grad/Min/Sek-Text), `inclinaison` (Klasse), `SAT1`/`SAT2` (Lawinenproblem), `taille_avalanche`, `largeur cassure` | Koordinaten bei gut der Hälfte, einzelne Tippfehler (dann NULL) |

Spaltennamen werden normalisiert (klein, ohne Akzente: `nb décédés` → `nb_decedes`), Spalten, die eine Datei nicht
hat, bleiben NULL, die ganze Zeile steht in `record`. Schlüssel ist `code accident` + Unfalldatum + Zeitraum der
Datei (`file_family` aus dem Dateinamen, `1980-1990` …, `2024-2025`): der Code ist nicht ganz eindeutig
(`0607-38-07` steht für zwei Unfälle). `ods` nimmt pro Zeitraum die Zeilen der jüngsten Ladung. Vor 1999/2000 nur
tödliche Unfälle (`is_fatal_only_period`), 2023/24 fehlt (nur PDF).

Fügt ANENA einmal Titelzeilen über der Kopfzeile ein: Var `anena_excel_header_rows: 0` (sucht dann die Zeile, in der
eine Zelle mit «Date» beginnt). Daten auf einem anderen Blatt: Var `anena_excel_data_address`.

### Ungefähre Lage (Gemeindemittelpunkt)

ANENA liefert Koordinaten erst in der Tabelle 2024/25. Für alle anderen Unfälle steht in
`anena.mart.fct_avalanche_accident` der Mittelpunkt der Gemeinde (`commune_latitude`, `commune_longitude`,
`insee_code`); `latitude`/`longitude` bleiben den Koordinaten der Quelle vorbehalten. Der Unfallort kann mehrere
Kilometer daneben liegen: nicht für Höhe, Exposition, Wetter oder H3-Auswertungen verwenden.

- Seed `anena__commune.csv`: Gemeinden der vorkommenden Départements mit Mittelpunkt, auch frühere (associées,
  déléguées). Quelle: [geo.api.gouv.fr](https://geo.api.gouv.fr/decoupage-administratif/communes), Stand Dez 2026.
  Korsika steht unter `20`, wie in den ANENA-Dateien.
- Seed `anena__commune_alias.csv`: Zuordnung von Hand für Schreibweisen («Chamonix»), fusionierte Gemeinden
  («Saint Bon» → Courchevel), Orte und Skigebiete («Val Thorens») und falsche Départements.
- Neue Namen ohne Zuordnung meldet der Test `commune_unmatched` (warn): Zeile im Alias-Seed ergänzen.

### Nach dem ersten Lauf prüfen

Beide Modelle sind mit Spark 4.3 an echten Daten getestet (Euregio: Tirol 2005/06 und 2024/25; ANENA: alle 6 XLSX).
Nicht lokal testbar war nur, wie Databricks' Excel-Leser (Beta) Datums- und Zahlenzellen als Text ausgibt.
In den Tiroler Meldungen fehlen `dangerRating`, `reportStatus` und `country` (bleiben NULL); die Lawinengrösse
kommt als `small`/`medium`/`large` und wird zu 1–3.

```sql
-- ANENA: Zeilen und gefüllte Spalten pro Datei (erwartet 218, 257, 806, 575, 309, 126)
SELECT file_family, count(*) AS n, count(accident_code) AS code, count(altitude_m) AS hoehe,
       sum(number_dead) AS tote, count(danger_level) AS bra, count(latitude) AS lat
FROM anena.stg.accidents GROUP BY ALL ORDER BY 1;
-- Euregio: Ereignisse pro Saison und Region
SELECT season, region_code, count(*), sum(number_dead) FROM euregio.ods.incident GROUP BY ALL ORDER BY 1, 2;
```

- Weniger ANENA-Zeilen als erwartet: `date_raw` ansehen (Datumsformat), notfalls Var `anena_excel_header_rows: 0`.
- Euregio-Einheiten von `slab_width` und `crown_depth_avg` (vermutlich m und cm) an einer bekannten Meldung prüfen.

## Schedule

| Schedule | Wann (Europe/Zurich) | Assets |
|---|---|---|
| `lawinen_ausland_job_schedule` | Montag 04:15 | `raw_euregio/incidents_landing`, `raw_anena/accidents_landing` |
