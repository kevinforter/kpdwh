# Data Product: Lawinenunfälle CH, AT, FR (`lawinenunfaelle.*`)

Führt die Lawinenunfälle der drei Quellprodukte in einem gemeinsamen Schema zusammen. Die Quellprodukte bleiben
unverändert und sind weiterhin einzeln nutzbar. Dieses Produkt hat **keine eigenen Rohdaten**: Es liest nur deren
Marts (die veröffentlichten Schnittstellen), nie stg oder ods.

| Quelle | Upstream | Land | Zeitraum |
|---|---|---|---|
| `slf` | `slf.mart.fct_avalanche_accident` | CH | ab 1936/37 |
| `euregio` | `euregio.mart.fct_avalanche_incident` | AT (Tirol, wenig Kärnten) | ab 1992/93 |
| `anena` | `anena.mart.fct_avalanche_accident` | FR | 1980/81–2022/23, 2024/25 |

## Tabellen

| Tabelle | Inhalt |
|---|---|
| `ods.accident` | Union der drei Marts, Codes gemappt, Abdeckung und Lizenz pro Zeile |
| `mart.fct_avalanche_accident` | eine Zeile pro Unfall und Quelle, **nur privat** |
| `mart.fct_avalanche_accident_public` | View: nur `is_shareable = true`, mit `license` und `attribution`. **Nur diese geht nach aussen** (z. B. Serving-DB) |
| `mart.agg_accident_season` | Unfälle, tödliche Unfälle, Tote, Erfasste pro Quelle und Saison, mit `coverage_scope` |
| `mart.dim_date` | Kalender ab 1936 |
| `meta.unmapped_value` | Quellcodes, die im Seed `value_map` fehlen (soll leer sein; Test warnt) |
| `meta.source`, `meta.coverage`, `meta.value_map`, `meta.data_contract`, `meta.glossary` | Seeds in `transform/seeds/lawinenunfaelle/` |

## Gemeinsames Schema (Auszug)

| Spalte | SLF | Euregio | ANENA |
|---|---|---|---|
| `accident_date` | date | Lokaldatum (Europe/Vienna) | date |
| `region_code` | `CH-<Kanton>` | `AT-07`, `AT-02` | `FR-<Département>` |
| `location` | Gemeinde | Ortsangabe | Site, sonst Gemeinde |
| `latitude`, `longitude` | ja | ja | 2024/25 genau, sonst Gemeindemittelpunkt |
| `location_quality` | Genauigkeit in m | `within…m`, `exact` | `coordinates_start_zone` oder `commune_centre` (ungefähr) |
| `h3_cell_r8` | ja | ja | nur 2024/25 (Koordinaten) |
| `aspect` | wie Quelle | wie Quelle | `O` → `W` (NO → NW) |
| `avalanche_type` | – (unknown) | slab/loose/glide | linéaire → slab, ponctuel → loose |
| `avalanche_size_class` | – | 1–5 | 1–4, nur 2024/25 |
| `trigger` | – (unknown) | person → human | accidentelle (soi-même/tiers) → human, naturelle → natural |
| `activity` | tour, offpiste, … | Touring, Freeriding, … | randonnée, hors-piste, … |
| `number_caught` | number_caught | numberInvolved | emportés |
| `number_injured` | – | injuredSurvivors | blessés |

Gemeinsame Werte für `activity`: touring, offpiste, piste, mountaineering, hiking_snowshoe, transport_route,
building, work_control, rescue, other, unknown. Die Rohwerte stehen in `*_source_value`. Fehlt ein Code im Seed
`lawinenunfaelle__value_map.csv`, ist die gemeinsame Spalte NULL und der Code erscheint in `meta.unmapped_value`.

**Was ein Unfall ist:** SLF und ANENA erfassen nur Lawinen mit erfassten Personen. Euregio meldet auch Lawinen
ohne Personen; übernommen werden nur Meldungen mit `personInvolvement = Yes`, Beteiligten > 0 oder Toten > 0
(an Stichproben Dez 2026 etwa die Hälfte der Meldungen).

## Abdeckung: Vorsicht bei Ländervergleichen

`coverage_scope` pro Zeile (aus dem Seed `coverage`):

- `fatal_only`: SLF vor 1.10.1970, ANENA vor 1.10.1999. Nur mit tödlichen Unfällen vergleichen.
- `all`: alle erfassten Unfälle.
- `reported`: Euregio. Meldungen der Warndienste, Vollständigkeit unbekannt, vor etwa 2015 deutlich weniger
  Meldungen. Fast nur Tirol, nicht ganz Österreich.
- `missing`: ANENA 2023/24 (nur PDF), es gibt keine Zeilen.

Ein fairer Vergleich CH/FR/AT nimmt also nur Saisons, in denen alle `all` bzw. `reported` haben, oder nur tödliche
Unfälle (`is_fatal`).

## Lizenz und Weitergabe

| Quelle | Lizenz | `is_shareable` |
|---|---|---|
| SLF | CC BY 4.0, «Quelle: SLF» | immer true |
| Euregio | CC BY 4.0 nur für Ereignisse ab 1.10.2026; LAWIS-Importe davor keine offene Lizenz | erst ab 1.10.2026 (und `is_open_license` des Produkts) |
| ANENA | keine Lizenz angegeben | false (bis ANENA eine Weitergabe erlaubt) |

Zusammenführen im privaten DWH ist unproblematisch, die Lizenz greift erst bei Weitergabe. Darum:
`fct_avalanche_accident` bleibt privat, nach aussen nur `fct_avalanche_accident_public`. Der Test auf der View
schlägt fehl (`error`), falls dort eine Lizenz ausser CC BY 4.0 auftaucht. Erlaubt ANENA die Weitergabe, im Seed
`lawinenunfaelle__source.csv` bei `anena` Lizenz und `shareable_from` eintragen.

## Orchestrierung

- Dagster-Gruppe `lawinenunfaelle`, Job `lawinenunfaelle_dbt_job`.
- Sensor `lawinenunfaelle_dbt_after_upstream` (startet gestoppt): nach jedem erfolgreichen `slf_dbt_job` oder
  `lawinen_ausland_dbt_job`.

## Einrichtung

1. `CREATE CATALOG IF NOT EXISTS lawinenunfaelle COMMENT 'Data Product Lawinenunfälle CH/AT/FR (privat; öffentlich nur mart.fct_avalanche_accident_public)';`
2. Gruppen `euregio` und `slf` einmal neu bauen (der Euregio-Mart hat neue Spalten `person_involvement`,
   `query_region`, `terrain_type`, `number_uninjured`), dann `dbt build --select tag:lawinenunfaelle` bzw. den Job
   `lawinenunfaelle_dbt_job` starten.
3. Prüfen:
   ```sql
   SELECT * FROM lawinenunfaelle.meta.unmapped_value;          -- soll leer sein
   SELECT source, coverage_scope, count(*) FROM lawinenunfaelle.mart.fct_avalanche_accident GROUP BY ALL;
   SELECT * FROM lawinenunfaelle.mart.agg_accident_season ORDER BY season_year DESC, source;
   ```
4. Sensor einschalten.

## Geprüft

- Euregio- und ANENA-Codes an echten Daten (API Saisons 2005, 2015, 2023–2025; alle 6 ANENA-XLSX), das SQL in
  Spark 4.3 lokal gegen Nachbildungen der Marts: 2291 ANENA-Unfälle, alle Codes gemappt.
- **Nicht geprüft:** die SLF-Werte von `activity` (EnviDat-CSV war nicht erreichbar). Erwartet sind tour, offpiste,
  transportation corridor, building, «other, mixed or unknown». Abweichungen zeigt `meta.unmapped_value`.
