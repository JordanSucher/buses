#!/bin/bash
# Nightly off-site backup of the bus tracker (run by buses-backup.timer).
#
# Backs up, encrypted and deduplicated with restic, to the S3-compatible
# bucket configured in /root/.config/buses-backup.env:
#   - pg_dumpall of Postgres (bus data, agg_metrics, Grafana + Metabase config)
#   - server config: .env files, TLS certs, compose file, systemd units
# Keeps 14 daily, 8 weekly and 12 monthly snapshots.
#
# On success it writes /var/lib/buses-backup/last_success, which the health
# check (ops/health/buses_health.py) uses to alert when backups go stale.
#
# Restore: see ops/backup/README.md
set -euo pipefail
CONF=${BUSES_BACKUP_CONF:-/root/.config/buses-backup.env}
STAGE=/var/backups/buses
STATE=${BUSES_BACKUP_STATE:-/var/lib/buses-backup}
APP=/opt/buses_backend
log() { echo "[$(date -u +%FT%TZ)] $*"; }

[ -r "$CONF" ] || { log "missing $CONF"; exit 1; }
set -a; . "$CONF"; set +a
if [ -z "${RESTIC_REPOSITORY:-}" ] || [[ "$RESTIC_REPOSITORY" == *CHANGE_ME* ]]; then
    log "Backup storage not configured yet: fill in $CONF"; exit 1
fi

mkdir -p "$STAGE" "$STATE"
chmod 700 "$STAGE"

log "Dumping Postgres"
cd "$APP"
docker compose exec -T db pg_dumpall -U postgres | gzip -6 > "$STAGE/postgres.sql.gz.tmp"
# A truncated dump still gunzips partway; require the end-of-dump marker.
gunzip -c "$STAGE/postgres.sql.gz.tmp" | tail -c 2000 | grep -q "PostgreSQL database cluster dump complete" \
    || { log "pg_dumpall output incomplete"; exit 1; }
mv "$STAGE/postgres.sql.gz.tmp" "$STAGE/postgres.sql.gz"

# Create the repository on first run.
restic snapshots >/dev/null 2>&1 || { log "Initialising restic repository"; restic init; }

log "Uploading snapshot"
restic backup --quiet --tag nightly --host buses \
    "$STAGE/postgres.sql.gz" \
    "$APP/.env" "$APP/services/gtfs-consumer/.env" \
    "$APP/docker-compose.yml" "$APP/frontend/ssl" \
    /etc/letsencrypt \
    /etc/systemd/system/buses-health.service /etc/systemd/system/buses-health.timer \
    /etc/systemd/system/buses-schedule-refresh.service /etc/systemd/system/buses-schedule-refresh.timer \
    /etc/systemd/system/buses-backup.service /etc/systemd/system/buses-backup.timer \
    /etc/systemd/system/certbot-renew.service /etc/systemd/system/certbot-renew.timer \
    /etc/ssh/sshd_config.d

log "Applying retention"
restic forget --quiet --host buses --keep-daily 14 --keep-weekly 8 --keep-monthly 12 --prune

# Verify a sample of the stored data each night (full read weekly would be
# heavier; 5% of packs is cheap at this size).
restic check --read-data-subset=5% >/dev/null

snap=$(restic snapshots --host buses --latest 1 --json | python3 -c 'import sys,json; s=json.load(sys.stdin); print(s[-1]["short_id"] if s else "")')
python3 - "$snap" "$STATE/last_success" <<'EOF'
import json, sys, datetime as dt
json.dump({"at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"), "snapshot": sys.argv[1]},
          open(sys.argv[2], "w"))
EOF
log "Backup complete: snapshot $snap"
