#!/bin/bash
# Deploy what's on GitHub main to this server.
#
#   ssh root@116.203.117.83 /opt/buses_backend/ops/deploy.sh          # deploy
#   ssh root@116.203.117.83 /opt/buses_backend/ops/deploy.sh --dry-run
#
# /opt/buses_backend is a git checkout (public repo, pulled over HTTPS; no
# credentials on the server). Runtime data, secrets and certs are gitignored
# and never touched. This script:
#   1. refuses to run if tracked files were edited on the server,
#   2. fast-forwards to origin/main,
#   3. rebuilds/restarts only what the changed files need,
#   4. runs the health check and fails if anything is unhealthy.
set -euo pipefail
cd /opt/buses_backend
DRY=0; [ "${1:-}" = "--dry-run" ] && DRY=1
log() { echo "[deploy] $*"; }
run() { if [ $DRY = 1 ]; then echo "  would run: $*"; else "$@"; fi; }

if ! git diff --quiet || ! git diff --cached --quiet; then
    log "Tracked files were changed directly on the server; commit them to git first:"
    git status --short --untracked-files=no
    exit 1
fi

git fetch -q origin main
old=$(git rev-parse HEAD); new=$(git rev-parse origin/main)
if [ "$old" = "$new" ]; then log "Already at $(git log -1 --format='%h %s')"; exit 0; fi
log "Deploying:"; git log --oneline "$old..$new" | sed 's/^/  /'
changed=$(git diff --name-only "$old" "$new")
run git merge --ff-only -q origin/main

has() { grep -qE "$1" <<<"$changed"; }
build=(); restart=(); notes=()
has '^docker-compose\.yml$'                                && compose_up=1 || compose_up=0
has '^frontend/'                                           && build+=(frontend)
has '^data/'                                               && build+=(data-server)
has '^services/analytics-api/'                             && build+=(analytics-api)
# stop-events mounts its code; rebuild only for deps.
has '^services/stop-events/(Dockerfile|requirements)'      && build+=(stop-events)
has '^services/stop-events/src/'                           && restart+=(stop-events)
# websocket-server and gtfs-consumer mount their code; rebuild only for deps.
has '^services/stream-processor/(Dockerfile|requirements)' && build+=(websocket-server)
has '^services/stream-processor/src/'                      && restart+=(websocket-server)
has '^services/gtfs-consumer/(Dockerfile|requirements)'    && build+=(gtfs-consumer)
has '^services/gtfs-consumer/src/'                         && restart+=(gtfs-consumer)
has '^prometheus\.yml$'                                    && restart+=(prometheus)
has '^(flink-custom|kafka-custom|jmx_exporter)/|^services/real-time-analytics-flink/Dockerfile' \
    && notes+=("Flink/Kafka image files changed: rebuild those services by hand when convenient (stateful).")

# Flink jobs load their code at submission: resubmit only the changed jobs.
cancel=()
has '^services/real-time-analytics-flink/src/flink_schedule_job\.py$'   && cancel+=(schedule_adherence)
has '^services/real-time-analytics-flink/src/flink_analytics\.py$'      && cancel+=(processed_metrics)
has '^services/real-time-analytics-flink/src/flink_batch_analytics\.py$' && cancel+=(agg_metrics)
has '^services/real-time-analytics-flink/(submit_jobs\.sh|src/main\.py)$' && restart+=(flink-gtfs-processor)

# systemd units shipped in ops/
units=$(grep -E '^ops/.+\.(service|timer)$' <<<"$changed" || true)

[ ${#build[@]} -gt 0 ] && { log "Rebuilding: ${build[*]}"; run docker compose build -q "${build[@]}"; }
if [ "$compose_up" = 1 ]; then
    log "docker-compose.yml changed: applying to all services"
    run docker compose up -d --no-build
elif [ ${#build[@]} -gt 0 ]; then
    run docker compose up -d --no-build --no-deps "${build[@]}"
fi
for job in "${cancel[@]}"; do
    jid=$(curl -s localhost:8081/jobs/overview | python3 -c "import sys,json; print(next((j['jid'] for j in json.load(sys.stdin)['jobs'] if j['name'].endswith('$job') and j['state']=='RUNNING'), ''))")
    [ -n "$jid" ] && { log "Cancelling Flink job $job to resubmit new code"; run curl -s -X PATCH "localhost:8081/jobs/$jid?mode=cancel" -o /dev/null; }
done
[ ${#cancel[@]} -gt 0 ] && restart+=(flink-gtfs-processor)
if [ ${#restart[@]} -gt 0 ]; then
    uniq_restart=$(printf '%s\n' "${restart[@]}" | sort -u | tr '\n' ' ')
    log "Restarting: $uniq_restart"; run docker compose restart $uniq_restart
fi
if [ -n "$units" ]; then
    log "Installing systemd units: $(echo $units)"
    for u in $units; do run cp "$u" /etc/systemd/system/; done
    run systemctl daemon-reload
    for u in $units; do [[ $u == *.timer ]] && run systemctl enable --now "$(basename "$u")"; done
fi
for n in "${notes[@]}"; do log "NOTE: $n"; done
[ $DRY = 1 ] && { run git reset -q --hard "$old"; log "Dry run: nothing changed"; exit 0; }

# Health check; restarted services need up to a couple of minutes to report in.
for attempt in 1 2 3 4 5; do
    systemctl start buses-health.service
    if python3 - <<'EOF'
import json, sys
h = json.load(open("/opt/buses_backend/health/health.json"))
bad = {k: v["detail"] for k, v in h["checks"].items() if not v["ok"]}
print("[deploy] health:", "all %d checks ok" % len(h["checks"]) if not bad else bad)
sys.exit(1 if bad else 0)
EOF
    then log "Deployed $(git log -1 --format='%h %s')"; exit 0; fi
    [ $attempt -lt 5 ] && { log "waiting for services to settle..."; sleep 30; }
done
log "Deployed $(git log -1 --format='%h %s'), but the health check is failing (see above)."
exit 1
