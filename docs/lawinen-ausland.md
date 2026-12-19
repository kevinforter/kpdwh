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
- XLSX liest Databricks mit `read_files(..., format => 'excel')` (Excel-Support, Beta); die Spalten sind noch nicht angeschaut (beim
  dbt-Staging).

## Was nicht drin ist (Entscheid)

- **Italien (AINEVA)**: bietet nur Lawinenbulletins (CAAML v6, Archiv
  `bollettini.aineva.it/albina_files/<datum>/`, ab Nov 2024), keine Unfalldaten.
- **data-avalanche.org**: keine API, XLS-Export nur auf Anfrage per Mail; nicht scrapen.
- **LAWIS** (ganz Österreich): nicht geprüft, die alte `lawis_api` antwortete im Dez 2026 mit HTTP 500.

## Schedule

| Schedule | Wann (Europe/Zurich) | Assets |
|---|---|---|
| `lawinen_ausland_job_schedule` | Montag 04:15 | `raw_euregio/incidents_landing`, `raw_anena/accidents_landing` |
