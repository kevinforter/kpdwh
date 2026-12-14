# Quelle: Open-Meteo (Wetter rund um Lawinenunfälle)

Vierte angebundene Quelle, gebaut für AvaDash: Wie war das Wetter in den Tagen vor einem Lawinenunfall?
Ein Dagster-Asset in der Gruppe *raw_openmeteo*, Data Product `openmeteo` in dbt.

- **API:** Open-Meteo Historical Weather API, `https://archive-api.open-meteo.com/v1/archive`, ohne Key.
- **Daten:** Reanalyse ERA5 (0.25°, ab 1940) bzw. ERA5-Land (~9 km), Open-Meteo wählt das Modell selbst.
  Rasterwerte, keine Stationsmessung: die Zelle ist oft tiefer als die Anrisszone (`grid_elevation_m`).
- **Lizenz:** CC BY 4.0, Quellenangabe «Open-Meteo» (in Apps sichtbar nennen). Gratis-Nutzung nicht kommerziell,
  Limits ca. 600 Aufrufe/Minute, 5000/Stunde, 10 000/Tag.

| Asset | Hängt an | Datensatz-Ordner | Inhalt |
|---|---|---|---|
| `raw_openmeteo/accident_weather_landing` | `slf/mart/fct_avalanche_accident` | `accident_weather` | Pro Unfall Tageswerte vom Unfalltag und den 3 Tagen davor: Neuschnee, Niederschlag, Temperatur min/mittel/max, Wind und Böen, Windrichtung (JSONL, eine Zeile pro Unfall mit der unveränderten Antwort) |

```
/Volumes/<KPDW_CATALOG>/raw_openmeteo/landing/accident_weather/load_date=YYYY-MM-DD/accident_weather_HHMMSS.jsonl
                                                                                  + _manifest_accident_weather_HHMMSS.json
```

## Ablauf

1. Unfälle mit Datum und Koordinaten aus `slf.mart.fct_avalanche_accident` lesen (SQL Warehouse, braucht
   `DATABRICKS_HTTP_PATH`), tödliche und neueste zuerst.
2. Weglassen, was schon Wetter hat: `openmeteo.stg.accident_weather` plus die JSONL-Dateien im Landing
   (falls dbt dazwischen noch nicht lief). Ebenso Unfälle vor 1940-01-04 (Reanalyse beginnt 1940) und in der Zukunft.
3. Höchstens `max_requests` Unfälle (Standard 3000) mit `workers` parallelen Anfragen (Standard 4) holen.
   `429` → 60 s warten und wiederholen, `5xx` → kurz warten. Ein fehlerhafter Unfall bricht den Lauf nicht ab
   (Warnung im Log), er wird beim nächsten Lauf wieder versucht.
4. Eine JSONL-Datei pro Lauf schreiben. Anders als bei SLF ersetzt ein zweiter Lauf am selben Tag die Partition
   nicht, die Dateien ergänzen sich.

Erstbefüllung: Asset so oft materialisieren, bis `accidents_requested` 0 ist (bei mehr als 3000 Unfällen
mehrere Läufe, Stundenlimit beachten). Danach Job `openmeteo_job` wöchentlich (Montag 09:00, nach `slf_weekly_job`),
der Sensor `openmeteo_dbt_after_raw` startet dbt. Beides startet gestoppt.

## dbt (`openmeteo.*`)

| Tabelle | Inhalt |
|---|---|
| `stg.accident_weather` | eine Zeile pro Unfall, Tageswerte als Arrays (incremental, merge auf `accident_key`) |
| `ods.accident_weather_daily` | Langformat: Unfall × Tag, `day_offset` 0 = Unfalltag, -1 … -3 = Tage davor |
| `mart.fct_accident_weather` | eine Zeile pro Unfall: `snowfall_d0_cm`, `snowfall_3d_cm` (3 Tage davor), `snowfall_4d_cm`, `precipitation_3d_mm`, Temperaturen, `warming_c` (Tagesmittel Unfalltag minus Mittel der 3 Tage davor), `wind_gust_max_4d_kmh` … |

Join: `slf.mart.fct_avalanche_accident a left join openmeteo.mart.fct_accident_weather w using (accident_key)`.

## Einrichtung

```sql
CREATE CATALOG IF NOT EXISTS openmeteo COMMENT 'Data Product Open-Meteo: Wetter pro Lawinenunfall (CC BY 4.0, Quelle: Open-Meteo)';
```

Gehört das Token einem anderen Principal: `GRANT USE CATALOG, CREATE SCHEMA ON CATALOG openmeteo`, dazu Lesen auf
`slf.mart` und `READ VOLUME` auf `raw.raw_openmeteo`.

## Was nicht drin ist (Entscheid)

- **Schneehöhe:** Open-Meteo liefert `snow_depth` nur stündlich, und im Raster ist sie in Gletscherzellen
  unbrauchbar (Test: 24 m in einer Berner-Oberland-Zelle). Für Schneehöhen die SLF-Stationen nehmen.
- **Unfälle vor 1940:** keine Reanalyse, bleiben ohne Wetter.
