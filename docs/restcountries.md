# Quelle: REST Countries

Erste angebundene Quelle. Dagster-Asset `raw_restcountries/countries_landing` (Gruppe *raw_restcountries*).

## Was passiert

1. `GET https://api.restcountries.com/countries/v5?limit=100&offset=…` mit `Authorization: Bearer <RESTCOUNTRIES_API_KEY>`,
   so lange `meta.more` true ist (rund 250 Länder = 3 Requests).
2. Jede Antwort wird **unverändert** abgelegt:
   `/Volumes/<KPDW_CATALOG>/raw_restcountries/landing/countries/load_date=YYYY-MM-DD/countries_offset=0000.json`
3. Fehlen Schema `raw_restcountries` oder Volume `landing`, legt das Asset sie an.
4. Ein zweiter Lauf am selben Tag ersetzt die Partition (idempotent).

Abbruch mit Fehler, wenn der Key fehlt oder ungültig ist, die API Demo-Daten liefert (`rc_live_demo`)
oder die Anzahl Länder nicht zu `meta.total` passt. Bei `429` wird bis zu 3× nach 10 s wiederholt.

Ab dbt: `objects` aus `data.objects` entpacken → `staging_restcountries`.

## Einrichtung (einmalig)

1. Konto auf [restcountries.com](https://restcountries.com/sign-up) anlegen, im Dashboard einen API-Key erstellen.
2. In `dagster/.env`: `RESTCOUNTRIES_API_KEY=rc_live_...`
3. Dagster neu starten (Mac: `podman compose up -d --build`, Pi: nach Push `docker compose pull && docker compose up -d --no-build`).
4. Im UI `countries_landing` einmal materialisieren und Pfad/Anzahl in den Metadaten prüfen.
5. Schedule `restcountries_job_schedule` einschalten: täglich 02:30 (Europe/Zurich), startet gestoppt.
