# Dagster auf dem Raspberry Pi 4 (Docker)

Der Pi baut nichts selbst: GitHub Actions baut das Image für `linux/amd64` und `linux/arm64`
und legt es in GHCR ab (`ghcr.io/kevinforter/kpdw-dagster`). Der Pi zieht nur noch das Image
und startet `compose.yaml` mit Postgres, Webserver und Daemon.

## Voraussetzungen

- Raspberry Pi OS **64-bit** (`uname -m` muss `aarch64` zeigen; mit `armv7l` läuft das arm64-Image nicht)
- Docker mit Compose-Plugin (`docker compose version`)
- eigener User in der Gruppe `docker`: `sudo usermod -aG docker $USER`, danach neu einloggen
- Docker startet beim Booten: `sudo systemctl enable --now docker`
- Empfehlung: Postgres-Daten auf einer USB-SSD statt der SD-Karte (siehe unten)

## 1. Image in GHCR verfügbar machen

1. Auf `main` pushen: Workflow `dagster` muss grün sein, dann lädt der Job `publish` das Image hoch.
2. Image öffentlich machen (das Repo ist ohnehin public): GitHub → Profil → *Packages* →
   `kpdw-dagster` → *Package settings* → *Change visibility* → Public.
   Alternativ privat lassen und auf dem Pi einloggen:
   `echo <PAT mit read:packages> | docker login ghcr.io -u kevinforter --password-stdin`

## 2. Repo klonen und Secrets anlegen

```bash
git clone https://github.com/kevinforter/kpdwh.git ~/kpdwh
cd ~/kpdwh/dagster
cp .env.example .env
nano .env          # Werte aus der .env vom Mac übernehmen
chmod 600 .env
```

In `.env` zusätzlich setzen:

```bash
KPDW_IMAGE=ghcr.io/kevinforter/kpdw-dagster:latest
```

Einfachster Weg: die `.env` vom Mac kopieren und die Zeile ergänzen:
`scp /Volumes/T7/kpdw/dagster/.env pi@<pi-ip>:~/kpdwh/dagster/.env`

## 3. Starten

```bash
cd ~/kpdwh/dagster
docker compose pull
docker compose up -d --no-build
docker compose ps
docker compose logs -f webserver   # Ctrl+C zum Beenden
```

`--no-build` sorgt dafür, dass der Pi das GHCR-Image nimmt und nicht selbst baut.

## 4. UI im LAN

`http://<pi-ip>:3000` oder `http://<hostname>.local:3000` (z. B. `raspberrypi.local`).
IP herausfinden: `hostname -I`.

Das UI hat **keine Anmeldung**: Port 3000 nicht im Router freigeben. Für Zugriff von unterwegs
Tailscale oder ein VPN nutzen. Nur auf dem Pi selbst erreichbar machen geht mit
`"127.0.0.1:3000:3000"` in `compose.yaml`.

## 5. Persistenz

- `pgdata`: Postgres (Runs, Event-Logs, Schedule-Status). Das ist der wichtige Teil.
- `dagster_storage`: lokale Artefakte/Compute-Logs.
- Beide überleben `docker compose down`, `pull` und Neustarts.
  Gelöscht werden sie nur mit `docker compose down -v`.

Backup der Dagster-DB:

```bash
docker compose exec -T postgres sh -c 'pg_dump -U "$POSTGRES_USER" "$POSTGRES_DB"' | gzip > ~/dagster-$(date +%F).sql.gz
```

SSD statt SD-Karte: Dockers Datenverzeichnis auf die SSD legen (`/etc/docker/daemon.json` →
`{"data-root": "/mnt/ssd/docker"}`, danach `sudo systemctl restart docker`), am besten vor dem ersten Start.

## 6. Autostart

Alle Services haben `restart: unless-stopped`. Ist Docker per `systemctl enable` aktiv, kommt
Dagster nach einem Stromausfall oder Reboot von selbst wieder hoch. Nach `docker compose stop`
bleibt es bewusst aus, bis du wieder `docker compose up -d --no-build` machst.

## 7. Updates

Nach jedem Push auf `main` (Workflow grün):

```bash
cd ~/kpdwh/dagster
git pull                      # compose.yaml / Doku aktuell halten
docker compose pull
docker compose up -d --no-build
docker image prune -f         # alte Images aufräumen
```

## Fehlersuche

| Symptom | Ursache / Lösung |
|---|---|
| `no matching manifest for linux/arm64` | Image noch nicht multi-arch publiziert: Workflow-Lauf prüfen |
| `exec format error` | 32-bit OS: Raspberry Pi OS 64-bit installieren |
| `denied` / `unauthorized` beim Pull | GHCR-Package privat: public stellen oder `docker login ghcr.io` |
| Webserver startet, Code Location rot | `docker compose logs webserver` lesen, meist fehlt eine Variable in `.env` |
| Pi sehr langsam | `docker stats`; `max_concurrent_runs` in `dagster_home/dagster.yaml` senken |
