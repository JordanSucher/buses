# Backups

Nightly at ~04:00 UTC, `buses-backup.timer` runs `backup.sh`: a dump of
Postgres (roles, then the postgres, grafana and metabase databases: bus data,
`stats_route_hour`, archived `agg_metrics`, Grafana and Metabase configuration;
raw `stop_events` data is left out, its hourly stats are kept) plus
server config (`.env` files, TLS certs, compose file, systemd units) go to an
S3-compatible bucket, encrypted and deduplicated with restic. Retention: 14
daily, 8 weekly, 12 monthly. The health check alerts if the last successful
backup is more than 36 hours old.

Settings and secrets: `/root/.config/buses-backup.env` (see
`buses-backup.env.example`). Keep a copy of `RESTIC_PASSWORD` outside the
server; without it nothing can be restored.

## Restore

```bash
set -a; . /root/.config/buses-backup.env; set +a
restic snapshots                                   # list snapshots
restic restore latest --target /tmp/restore        # or a snapshot id

# Database: into a fresh, empty Postgres (e.g. a rebuilt server). "already
# exists" errors for the postgres role/database are expected and harmless:
gunzip -c /tmp/restore/var/backups/buses/postgres.sql.gz \
  | docker compose exec -T db psql -U postgres
```

Config files restore to their original paths under `/tmp/restore/`; copy back
what you need (`.env`, `/etc/letsencrypt`, systemd units).
