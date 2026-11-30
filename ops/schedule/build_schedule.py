#!/usr/bin/env python3
"""Download MTA's current static bus GTFS and build what the tracker needs from it.

Standard library only; runs on the server host:
    python3 ops/schedule/build_schedule.py

Writes next to the live data (ops/schedule/refresh_schedule.sh validates and
swaps it in):
    analytics-static/schedule.new.sqlite
        trips (with headsign), stop times (indexed by trip) and stops (with
        names), used by the stop-events service to time each bus at each stop
        and to predict arrivals.
    analytics-static/gtfs.new/<feed>/*.txt
        routes, trips, shapes, ... (everything but stop_times) for the route
        shapes the WebSocket server and stop-events load, and the map's route
        lines and colors.
    analytics-static/schedule.new.json
        summary: per feed, its Last-Modified, service dates and row counts.

MTA changes trip IDs with every schedule change (~quarterly), so stale data
silently matches no live trips; the weekly refresh keeps this current.
"""
import csv
import io
import json
import os
import shutil
import sqlite3
import sys
import urllib.request
import zipfile
from datetime import datetime, timezone

FEEDS = ["gtfs_b", "gtfs_bx", "gtfs_m", "gtfs_q", "gtfs_si", "gtfs_busco"]
URL = "https://rrgtfsfeeds.s3.amazonaws.com/{}.zip"
BASE = sys.argv[1] if len(sys.argv) > 1 else "/opt/buses_backend/analytics-static"
SQLITE_OUT = os.path.join(BASE, "schedule.new.sqlite")
GTFS_OUT = os.path.join(BASE, "gtfs.new")
SUMMARY_OUT = os.path.join(BASE, "schedule.new.json")


def log(msg):
    print(msg, flush=True)


def rows(z, name):
    return csv.DictReader(io.TextIOWrapper(z.open(name), encoding="utf-8-sig"))


def main():
    if os.path.exists(GTFS_OUT):
        shutil.rmtree(GTFS_OUT)
    os.makedirs(GTFS_OUT)
    if os.path.exists(SQLITE_OUT):
        os.remove(SQLITE_OUT)
    db = sqlite3.connect(SQLITE_OUT)
    db.executescript("""
        PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
        CREATE TABLE trips (trip_id TEXT PRIMARY KEY, route_id TEXT, direction_id INTEGER, shape_id TEXT,
                            headsign TEXT) WITHOUT ROWID;
        CREATE TABLE stop_times (trip_id TEXT, stop_sequence INTEGER, stop_id TEXT, arrival_time TEXT,
                                 PRIMARY KEY (trip_id, stop_sequence)) WITHOUT ROWID;
        CREATE TABLE stops (stop_id TEXT PRIMARY KEY, lat REAL, lon REAL, name TEXT) WITHOUT ROWID;
    """)

    summary = {"built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "feeds": {}}
    total_rows = 0
    for feed in FEEDS:
        url = URL.format(feed)
        log(f"downloading {url}")
        with urllib.request.urlopen(url, timeout=120) as r:
            last_modified = r.headers.get("Last-Modified")
            data = r.read()
        z = zipfile.ZipFile(io.BytesIO(data))

        feed_dir = os.path.join(GTFS_OUT, feed)
        os.makedirs(feed_dir)
        for name in z.namelist():
            if name.endswith(".txt") and name != "stop_times.txt":
                with open(os.path.join(feed_dir, name), "wb") as f:
                    f.write(z.read(name))

        db.executemany("INSERT OR REPLACE INTO trips VALUES (?,?,?,?,?)",
                       ((r["trip_id"], r["route_id"], int(r.get("direction_id") or 0), r.get("shape_id"),
                         r.get("trip_headsign")) for r in rows(z, "trips.txt")))
        db.executemany("INSERT OR REPLACE INTO stops VALUES (?,?,?,?)",
                       ((r["stop_id"], float(r["stop_lat"]), float(r["stop_lon"]), r.get("stop_name"))
                        for r in rows(z, "stops.txt")))
        n = 0
        def stop_times():
            nonlocal n
            for r in rows(z, "stop_times.txt"):
                n += 1
                yield r["trip_id"], int(r["stop_sequence"]), r["stop_id"], r["arrival_time"]
        db.executemany("INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?)", stop_times())
        db.commit()
        total_rows += n

        cal = list(rows(z, "calendar.txt")) if "calendar.txt" in z.namelist() else []
        summary["feeds"][feed] = {
            "url": url,
            "last_modified": last_modified,
            "bytes": len(data),
            "stop_times_rows": n,
            "service_start": min((c["start_date"] for c in cal), default=None),
            "service_end": max((c["end_date"] for c in cal), default=None),
        }
        log(f"  {feed}: {len(data) / 2**20:.1f} MB, {n:,} stop_times")

    summary["rows"] = total_rows
    summary["trips"] = db.execute("SELECT count(*) FROM trips").fetchone()[0]
    summary["stops"] = db.execute("SELECT count(*) FROM stops").fetchone()[0]
    db.close()
    with open(SUMMARY_OUT, "w") as f:
        json.dump(summary, f, indent=2)
    log(json.dumps({k: v for k, v in summary.items() if k != "feeds"}))


if __name__ == "__main__":
    main()
