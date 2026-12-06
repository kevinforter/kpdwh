# Landing-Archiv: Volume → Google Drive

Das Dagster-Asset `landing_archive` (Gruppe *maintenance*) hält die Landing-Volumes schlank:

- Es durchsucht alle `/Volumes/<KPDW_CATALOG>/raw_*/landing` nach Ordnern `load_date=YYYY-MM-DD`.
- Partitionen älter als `retention_days` (Standard 30) werden nach `gdrive:kpdw-archive/<catalog>/raw_<quelle>/landing/...` kopiert.
- `rclone check --one-way` prüft die Kopie. **Nur wenn die Prüfung klappt**, wird die Partition im Volume gelöscht.
- Die Raw-Delta-Tabellen bleiben unverändert; archiviert werden nur die Rohdateien.
- Schedule `landing_archive_job`: täglich 03:15 (Europe/Zurich), startet **gestoppt**.

## Einrichtung (einmalig)

1. rclone auf dem Mac: `brew install rclone`
2. Remote anlegen, Browser-Login mit deinem Google-Konto:
   `rclone config create gdrive drive scope=drive.file`
   (`drive.file` = rclone sieht nur Dateien, die es selbst angelegt hat)
3. Token anzeigen: `rclone config show gdrive` → die JSON-Zeile hinter `token =` in `dagster/.env` bei `RCLONE_CONFIG_GDRIVE_TOKEN=` einfügen.
4. In `dagster/.env` zusätzlich `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `KPDW_CATALOG` setzen (Vorlage: `.env.example`).
5. `podman compose up -d --build`
6. Im Dagster-UI `landing_archive` einmal mit `dry_run: true` materialisieren, Liste prüfen.
7. Danach den Schedule `landing_archive_job_schedule` einschalten.

## Wiederherstellen

`rclone copy gdrive:kpdw-archive/<catalog>/raw_<quelle>/landing/<datensatz>/load_date=YYYY-MM-DD ./restore`
und die Dateien wieder ins Volume hochladen.
