# KPDWP – Quellen-Steckbriefe

| Quelle | Inhalt | Zugriff | Format | Auth | Lizenz / Hinweis |
|---|---|---|---|---|---|
| [SLF Datenservice](https://www.slf.ch/de/services-und-produkte/slf-datenservice/) | IMIS-Stationsdaten, manuelle Messfelder, Lawinenunfälle, Lawinenbulletin | Archiv-Verzeichnisse, Live-API, CAAML-API, EnviDat (CKAN) | CSV / JSON (CAAML v5) | keine | CC BY 4.0, Quellenangabe «SLF». Umgesetzt: [slf.md](slf.md) |
| [MeteoSchweiz OGD](https://www.meteoschweiz.admin.ch/service-und-publikationen/service/open-data.html) | Messwerte (10 min, h, d, m), Klimadaten, Stationsmetadaten | STAC API (data.geo.admin.ch) | CSV | keine | Open Government Data, Quellenangabe. Umgesetzt (SwissMetNet `ogd-smn`, `ogd-smn-precip`): [meteoschweiz.md](meteoschweiz.md) |
| [swissALTI3D](https://www.swisstopo.admin.ch/en/height-model-swissalti3d) | Digitales Höhenmodell 0.5 m / 2 m | STAC API, Kachel-Download | GeoTIFF (COG), XYZ | keine | OGD swisstopo, Quellenangabe |
| [ACLED](https://acleddata.com/conflict-data/download-data-files) | Politische Gewalt & Proteste, Event-Level | REST API (`/api/acled/read`), Export-Tool | JSON / CSV | myACLED-Konto, OAuth (Passwort-Grant) | Nutzungsbedingungen, keine Weiterverbreitung der Rohdaten |
| [Aid Worker Security Database](https://www.aidworkersecurity.org/incidents/search) | Angriffe auf humanitäre Helfer | Web-Suche mit Export | CSV / XLSX | ggf. Registrierung | Zitierpflicht, Terms prüfen |
| [UCDP](https://ucdp.uu.se/downloads/) | GED (Event-Level), Konflikt-/Dyaden-Datensätze, Candidate Events monatlich | Download-Seite + API | CSV / ZIP / JSON | Download frei; API mit Access-Token | CC BY 4.0, Versionen mitführen |
| [REST Countries](https://restcountries.com/docs/countries) | Länder-Stammdaten (ISO2/3, Namen, Region, Koordinaten, Grenzen) | REST API v5 (`/countries/v5`, `limit`/`offset`) | JSON | API-Key (Bearer), Gratis-Konto | v1–v4 (inkl. v3.1) abgeschaltet; `leaders` nur in Bezahlplänen. Umgesetzt: [restcountries.md](restcountries.md) |

## Verknüpfungslogik

- **Konflikt/Humanitär**: ACLED, UCDP und AWSD → `iso3` (über `dim_country`) + `event_date` + Koordinaten → gemeinsames Event-Schema `fct_conflict_event` (mit `source`-Spalte), AWSD separat als `fct_aid_worker_incident`.
- **Alpin**: SLF-Unfälle + IMIS + MeteoSchweiz-Stationen → Koordinaten (LV95 → WGS84) → H3-Zelle → Terrain aus swissALTI3D; Zeitachse über `dim_date` (Lawinenwinter).
- **Brücke zwischen beiden Welten**: `dim_country`, `dim_date` und das H3-Gitter.
