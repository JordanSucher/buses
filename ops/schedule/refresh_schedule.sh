#!/bin/bash
# Refresh the static MTA bus schedule the tracker uses.
#
# MTA changes trip IDs with every schedule change (~quarterly). A stale copy
# silently matches no live trips: stop events, route-following on the map and
# the stats all depend on it (it once went unnoticed for ~20 months).
#
# Run weekly by buses-schedule-refresh.timer, or by hand:
#   /opt/buses_backend/ops/schedule/refresh_schedule.sh [--force]
#
# 1. Skip unless MTA has published newer feeds than the ones in use (or --force).
# 2. Build the new data next to the live data (ops/schedule/build_schedule.py).
# 3. Refuse to swap unless >= MIN_MATCH_PCT of live trips are in it.
# 4. Swap it in (previous copy kept as *.prev), refresh the map's route
#    colors/shapes and Mapbox route lines, restart the services that load it.
set -euo pipefail
cd /opt/buses_backend
STATIC=analytics-static
MIN_MATCH_PCT=80
FEEDS="gtfs_b gtfs_bx gtfs_m gtfs_q gtfs_si gtfs_busco"
log() { echo "[$(date -u +%FT%TZ)] $*"; }

# 1. Anything new from MTA?
if [ "${1:-}" != "--force" ] && [ -f "$STATIC/schedule.json" ]; then
    changed=0
    for f in $FEEDS; do
        remote=$(curl -sfIL -m 30 "https://rrgtfsfeeds.s3.amazonaws.com/$f.zip" | tr -d '\r' | awk -F': ' 'tolower($1)=="last-modified"{print $2}' | tail -1)
        current=$(python3 -c "import json,sys; print(json.load(open('$STATIC/schedule.json'))['feeds']['$f']['last_modified'])")
        [ -n "$remote" ] && [ "$remote" != "$current" ] && { log "$f changed: '$current' -> '$remote'"; changed=1; }
    done
    [ "$changed" = 1 ] || { log "MTA schedule unchanged; nothing to do."; exit 0; }
fi

# 2. Build next to the live data.
log "Building new schedule data"
python3 ops/schedule/build_schedule.py "$STATIC"

# 3. Validate against trips running right now.
log "Validating against the live feed"
docker compose exec -T gtfs-consumer python -u -c '
import os, requests
from google.transit.gtfs_realtime_pb2 import FeedMessage
from dotenv import load_dotenv; load_dotenv()
base, key = os.getenv("GTFS_FEED_URL", "").strip(), os.getenv("GTFS_API_KEY", "")
url = base + (("&" if "?" in base else "?") + "key=" + key if key else "")
f = FeedMessage(); f.ParseFromString(requests.get(url, timeout=30).content)
ids = sorted({e.vehicle.trip.trip_id for e in f.entity if e.HasField("vehicle") and e.vehicle.trip.trip_id})
open("/tmp/live_trips.txt", "w").write("\n".join(ids))'
docker compose cp gtfs-consumer:/tmp/live_trips.txt /tmp/live_trips.txt >/dev/null
pct=$(python3 - "$STATIC/schedule.new.sqlite" <<'EOF'
import sqlite3, sys
live = set(open("/tmp/live_trips.txt").read().split())
db = sqlite3.connect(f"file:{sys.argv[1]}?mode=ro", uri=True)
hit = sum(1 for t in live if db.execute("SELECT 1 FROM trips WHERE trip_id = ?", (t,)).fetchone())
print(round(100 * hit / max(1, len(live))))
EOF
)
rm -f /tmp/live_trips.txt
log "Live trips matched by new schedule: ${pct}%"
if [ "$pct" -lt "$MIN_MATCH_PCT" ]; then
    log "Below ${MIN_MATCH_PCT}%: NOT swapping. Leaving $STATIC/schedule.new.* and gtfs.new for inspection."
    exit 1
fi

# 4. Swap in, keeping the previous copy.
[ -f "$STATIC/schedule.sqlite" ] && mv "$STATIC/schedule.sqlite" "$STATIC/schedule.prev.sqlite"
mv "$STATIC/schedule.new.sqlite" "$STATIC/schedule.sqlite"
mv "$STATIC/schedule.new.json" "$STATIC/schedule.json"
rm -rf "$STATIC/gtfs.prev"
[ -d gtfs-routes ] && mv gtfs-routes "$STATIC/gtfs.prev"
mv "$STATIC/gtfs.new" gtfs-routes

# Route colors/shapes for the map come from the same feeds. Best effort: if
# this fails, keep the previous map data.
if python3 gtfs-routes-to-json.py && python3 gtfs-shapes-to-json.py; then
    mv routeColors.json shapeColors.json shapes.json data/data/
    if docker compose build data-server >/dev/null && docker compose up -d --no-deps --no-build data-server; then
        log "Route colors/shapes refreshed"
    else
        log "WARNING: data-server rebuild failed; map colors not updated"
    fi
else
    rm -f routeColors.json shapeColors.json shapes.json
    log "WARNING: regenerating route colors/shapes failed; keeping previous map data"
fi

# The map's route lines are a Mapbox tileset; rebuild and re-upload it from the
# same feeds. Best effort (needs /root/.config/mapbox-upload.env).
if python3 ops/routes/build_route_lines.py && python3 ops/routes/upload_route_lines.py; then
    log "Map route lines uploaded to Mapbox"
else
    log "WARNING: map route line upload failed; the map shows the previous routes"
fi

# The WebSocket server loads route shapes (gtfs-routes/) at startup, and
# stop-events the route shapes and the schedule lookup (schedule.sqlite).
docker compose restart websocket-server stop-events >/dev/null
log "Schedule refreshed (${pct}% of live trips matched)."
