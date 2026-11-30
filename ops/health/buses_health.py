#!/usr/bin/env python3
"""Server-side health checks for the bus tracker.

Runs every 2 minutes (systemd timer buses-health.timer) and writes a small JSON
summary that nginx serves at /health.json. The GitHub Actions monitor
(.github/workflows/monitor.yml) reads it from outside and fails, which emails
the repo owner, when anything is unhealthy or when the file goes stale
(meaning this server or this timer stopped).

Only statuses and counts are published, nothing sensitive.
Standard library only.
"""
import datetime as dt
import json
import os
import re
import shutil
import subprocess
import tempfile
import urllib.parse
import urllib.request

COMPOSE_DIR = "/opt/buses_backend"
OUT = os.path.join(COMPOSE_DIR, "health", "health.json")
CERT = "/etc/letsencrypt/live/buses.jordansucher.com/fullchain.pem"
PROMETHEUS = "http://127.0.0.1:9090"
FLINK = "http://127.0.0.1:8081"
SCHEDULE = os.path.join(COMPOSE_DIR, "analytics-static", "schedule.json")
OUTPUT_TOPICS = ["raw.transit.vehicle_metrics", "raw.transit.schedule_adherence"]
BACKUP_CONF = "/root/.config/buses-backup.env"
BACKUP_STATE = "/var/lib/buses-backup/last_success"
BACKUP_MAX_AGE_H = 36
UPLOAD_CONF = "/root/.config/mapbox-upload.env"
FRONTEND_CONFIG = os.path.join(COMPOSE_DIR, "frontend", "config.js")
ROUTES_TILESET = "jsucher.1kf1do2m"

EXPECTED_FLINK_JOBS = 3
# One-shot job submitter; its container state doesn't matter, the jobs do.
IGNORE_SERVICES = {"flink-gtfs-processor"}
CERT_MIN_DAYS = 14
DISK_MAX_PCT = 85
MEM_MIN_AVAILABLE_PCT = 10


def get_json(url, timeout=10):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.load(r)


def prom(query):
    url = PROMETHEUS + "/api/v1/query?" + urllib.parse.urlencode({"query": query})
    result = get_json(url)["data"]["result"]
    return float(result[0]["value"][1]) if result else None


def check_flink():
    jobs = get_json(FLINK + "/jobs/overview")["jobs"]
    running = [j["name"] for j in jobs if j["state"] == "RUNNING"]
    ok = len(running) >= EXPECTED_FLINK_JOBS
    return ok, f"{len(running)}/{EXPECTED_FLINK_JOBS} jobs running"


def check_gtfs_feed():
    events = prom("increase(gtfs_events_total[5m])")
    failures = prom("increase(gtfs_fetch_failures_total[15m])") or 0
    ok = events is not None and events > 0
    return ok, f"{0 if events is None else int(events)} positions ingested in 5m, {int(failures)} fetch failures in 15m"


def check_pipeline_output():
    # Jobs can be RUNNING yet produce nothing: schedule_adherence matched no
    # trips for ~20 months against a stale schedule. Check real output instead.
    quiet = []
    for topic in OUTPUT_TOPICS:
        n = prom(f'increase(kafka_server_brokertopicmetrics_messagesin_total{{topic="{topic}"}}[30m])')
        if not n:
            quiet.append(topic.rsplit(".", 1)[-1])
    return not quiet, ("all Flink output topics active in last 30m" if not quiet
                       else "no output in 30m: " + ", ".join(quiet))


def check_schedule_current():
    with open(SCHEDULE) as f:
        sched = json.load(f)
    today = dt.date.today().strftime("%Y%m%d")
    expired = [name for name, feed in sched["feeds"].items()
               if feed.get("service_end") and feed["service_end"] < today]
    ends = sorted(feed["service_end"] for feed in sched["feeds"].values() if feed.get("service_end"))
    detail = f"built {sched['built_at'][:10]}, earliest feed ends {ends[0] if ends else '?'}"
    return not expired, (detail if not expired else "expired feeds: " + ", ".join(expired))


def check_websocket_state():
    tracked = prom("websocket_tracked_buses")
    ok = tracked is not None and tracked >= 500
    return ok, f"{0 if tracked is None else int(tracked)} buses tracked"


def check_containers():
    out = subprocess.run(
        ["docker", "compose", "ps", "-a", "--format", "{{.Service}} {{.State}}"],
        cwd=COMPOSE_DIR, capture_output=True, text=True, timeout=30, check=True,
    ).stdout
    down = []
    for line in out.splitlines():
        service, _, state = line.partition(" ")
        if service and service not in IGNORE_SERVICES and state != "running":
            down.append(f"{service}={state}")
    return not down, ("all running" if not down else "not running: " + ", ".join(down))


def check_cert():
    out = subprocess.run(["openssl", "x509", "-enddate", "-noout", "-in", CERT],
                         capture_output=True, text=True, timeout=10, check=True).stdout
    end = dt.datetime.strptime(out.strip().split("=", 1)[1], "%b %d %H:%M:%S %Y %Z").replace(tzinfo=dt.timezone.utc)
    days = (end - dt.datetime.now(dt.timezone.utc)).days
    return days >= CERT_MIN_DAYS, f"expires in {days} days ({end:%Y-%m-%d})"


def check_backup():
    try:
        with open(BACKUP_CONF) as f:
            configured = "CHANGE_ME" not in f.read()
    except FileNotFoundError:
        configured = False
    if not configured:
        # Not an alert yet (would email every 15 min until set up), but visible.
        return True, f"not configured yet: add bucket credentials to {BACKUP_CONF}"
    try:
        with open(BACKUP_STATE) as f:
            last = json.load(f)
    except FileNotFoundError:
        return False, "configured, but no successful backup yet"
    age_h = (dt.datetime.now(dt.timezone.utc) - dt.datetime.fromisoformat(last["at"])).total_seconds() / 3600
    return age_h <= BACKUP_MAX_AGE_H, f"last backup {age_h:.0f}h ago (snapshot {last.get('snapshot')})"


def check_stop_events():
    """Stop events feed the /stats page; alert if they stop arriving or the
    hourly roll-up stalls."""
    out = subprocess.run(
        ["docker", "compose", "exec", "-T", "db", "psql", "-U", "postgres", "-Atc",
         "SELECT (SELECT count(*) FROM stop_events WHERE observed_at > now() - interval '15 minutes'), "
         "(SELECT extract(epoch FROM (now() AT TIME ZONE 'America/New_York') - max(hour_local)) / 3600 "
         " FROM stats_route_hour)"],
        cwd=COMPOSE_DIR, capture_output=True, text=True, timeout=30, check=True).stdout.strip()
    recent, lag_h = out.split("|")
    recent, lag_h = int(recent), float(lag_h or 99)
    ok = recent > 0 and lag_h < 2
    return ok, f"{recent:,} stop arrivals in 15 min; latest hourly stats {lag_h:.1f} h old"


def check_route_lines():
    """The map draws route lines from a Mapbox tileset that the weekly schedule
    refresh re-uploads. Alert if it lags the installed schedule (it once went
    21 months stale, missing the Queens bus network redesign)."""
    try:
        with open(UPLOAD_CONF) as f:
            if "CHANGE_ME" in f.read():
                return True, f"not configured yet: add a Mapbox upload token to {UPLOAD_CONF}"
    except FileNotFoundError:
        return True, f"not configured yet: {UPLOAD_CONF} missing"
    with open(FRONTEND_CONFIG) as f:
        token = re.search(r"pk\.[A-Za-z0-9._-]+", f.read()).group(0)
    req = urllib.request.Request(f"https://api.mapbox.com/v4/{ROUTES_TILESET}.json?access_token={token}",
                                 headers={"Referer": "https://buses.jordansucher.com/"})
    with urllib.request.urlopen(req, timeout=15) as r:
        modified = dt.datetime.fromtimestamp(json.load(r)["modified"] / 1000, dt.timezone.utc)
    with open(SCHEDULE) as f:
        built = dt.datetime.fromisoformat(json.load(f)["built_at"])
    lag_days = (built - modified).total_seconds() / 86400
    return lag_days <= 2, f"map routes uploaded {modified:%Y-%m-%d}, schedule built {built:%Y-%m-%d}"


def check_timers():
    states = {}
    for timer in ("certbot-renew.timer", "buses-schedule-refresh.timer", "buses-backup.timer"):
        states[timer] = subprocess.run(["systemctl", "is-active", timer],
                                       capture_output=True, text=True, timeout=10).stdout.strip()
    bad = [f"{t} {s}" for t, s in states.items() if s != "active"]
    return not bad, ("cert renewal, schedule refresh and backup timers active" if not bad else "; ".join(bad))


def check_disk():
    u = shutil.disk_usage("/")
    pct = round(100 * u.used / u.total)
    return pct <= DISK_MAX_PCT, f"{pct}% used, {u.free // 2**30} GB free"


def check_memory():
    info = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, v = line.split(":")
            info[k] = int(v.split()[0])
    pct = round(100 * info["MemAvailable"] / info["MemTotal"])
    return pct >= MEM_MIN_AVAILABLE_PCT, f"{pct}% available"


CHECKS = {
    "flink_jobs": check_flink,
    "gtfs_feed": check_gtfs_feed,
    "pipeline_output": check_pipeline_output,
    "schedule_current": check_schedule_current,
    "route_lines": check_route_lines,
    "stop_events": check_stop_events,
    "live_bus_state": check_websocket_state,
    "containers": check_containers,
    "tls_cert": check_cert,
    "timers": check_timers,
    "backup": check_backup,
    "disk": check_disk,
    "memory": check_memory,
}


def main():
    checks = {}
    for name, fn in CHECKS.items():
        try:
            ok, detail = fn()
        except Exception as e:  # a check that can't run counts as failing
            ok, detail = False, f"check error: {type(e).__name__}: {e}"[:200]
        checks[name] = {"ok": bool(ok), "detail": detail}

    report = {
        "generated_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
        "ok": all(c["ok"] for c in checks.values()),
        "checks": checks,
    }
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=os.path.dirname(OUT))
    with os.fdopen(fd, "w") as f:
        json.dump(report, f, indent=2)
    os.chmod(tmp, 0o644)
    os.replace(tmp, OUT)  # atomic: nginx never serves a half-written file
    print(json.dumps(report))


if __name__ == "__main__":
    main()
