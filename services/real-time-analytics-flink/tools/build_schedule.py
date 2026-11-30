"""Download MTA's current static bus GTFS and rebuild the stop-times dataset
that the schedule_adherence Flink job joins against.

The job matches live vehicle trip_ids to scheduled trip_ids. MTA changes trip
IDs with every schedule change (roughly quarterly), so a stale copy silently
matches nothing: that's how schedule adherence produced no output from early
2025 until this was rebuilt.

Runs inside the flink-gtfs-processor container (it has pyarrow):
    docker compose exec flink-gtfs-processor python tools/build_schedule.py

Writes, without touching the live data:
    /opt/flink/static-data/partitioned.new/stop_id=<id>/part.0.parquet
        columns trip_id, stop_sequence, arrival_time, departure_time (strings),
        the same layout the job's `stop_times` table reads.
    /opt/flink/static-data/gtfs.new/<feed>/*.txt
        the rest of each feed (routes, trips, shapes, ...) for the route
        shapes/colors refresh.
    /opt/flink/static-data/schedule.new.sqlite
        trips, stop times (indexed by trip) and stops, for the stop-events
        service that times each bus at each stop.
    /opt/flink/static-data/schedule.new.json  summary (feeds, dates, counts)
ops/schedule/refresh_schedule.sh validates the result and swaps it in.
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

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.dataset as ds

FEEDS = ["gtfs_b", "gtfs_bx", "gtfs_m", "gtfs_q", "gtfs_si", "gtfs_busco"]
URL = "https://rrgtfsfeeds.s3.amazonaws.com/{}.zip"
BASE = "/opt/flink/static-data"
OUT = os.path.join(BASE, "partitioned.new")
SQLITE_OUT = os.path.join(BASE, "schedule.new.sqlite")
GTFS_OUT = os.path.join(BASE, "gtfs.new")
COLUMNS = ["trip_id", "stop_id", "stop_sequence", "arrival_time", "departure_time"]


def log(msg):
    print(msg, flush=True)


def main():
    for d in (OUT, GTFS_OUT):
        if os.path.exists(d):
            shutil.rmtree(d)
    os.makedirs(GTFS_OUT)

    if os.path.exists(SQLITE_OUT):
        os.remove(SQLITE_OUT)
    db = sqlite3.connect(SQLITE_OUT)
    db.executescript("""
        PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
        CREATE TABLE trips (trip_id TEXT PRIMARY KEY, route_id TEXT, direction_id INTEGER, shape_id TEXT) WITHOUT ROWID;
        CREATE TABLE stop_times (trip_id TEXT, stop_sequence INTEGER, stop_id TEXT, arrival_time TEXT,
                                 PRIMARY KEY (trip_id, stop_sequence)) WITHOUT ROWID;
        CREATE TABLE stops (stop_id TEXT PRIMARY KEY, lat REAL, lon REAL) WITHOUT ROWID;
    """)

    tables, summary = [], {"built_at": datetime.now(timezone.utc).isoformat(timespec="seconds"), "feeds": {}}
    for feed in FEEDS:
        url = URL.format(feed)
        log(f"downloading {url}")
        with urllib.request.urlopen(url, timeout=120) as r:
            last_modified = r.headers.get("Last-Modified")
            data = r.read()
        z = zipfile.ZipFile(io.BytesIO(data))

        # Everything except stop_times goes to gtfs.new/<feed>/ for shapes/colors.
        feed_dir = os.path.join(GTFS_OUT, feed)
        os.makedirs(feed_dir)
        for name in z.namelist():
            if name.endswith(".txt") and name != "stop_times.txt":
                with open(os.path.join(feed_dir, name), "wb") as f:
                    f.write(z.read(name))

        t = pacsv.read_csv(
            io.BytesIO(z.read("stop_times.txt")),
            convert_options=pacsv.ConvertOptions(
                include_columns=COLUMNS,
                column_types={c: pa.string() for c in COLUMNS},
            ),
        )
        tables.append(t)

        # Schedule lookup for the stop-events service.
        rows = lambda name: csv.DictReader(io.TextIOWrapper(io.BytesIO(z.read(name)), encoding="utf-8-sig"))
        db.executemany("INSERT OR REPLACE INTO trips VALUES (?,?,?,?)",
                       ((r["trip_id"], r["route_id"], int(r.get("direction_id") or 0), r.get("shape_id")) for r in rows("trips.txt")))
        db.executemany("INSERT OR REPLACE INTO stops VALUES (?,?,?)",
                       ((r["stop_id"], float(r["stop_lat"]), float(r["stop_lon"])) for r in rows("stops.txt")))
        cols = t.to_pydict()
        db.executemany("INSERT OR REPLACE INTO stop_times VALUES (?,?,?,?)",
                       zip(cols["trip_id"], map(int, cols["stop_sequence"]), cols["stop_id"], cols["arrival_time"]))
        db.commit()

        cal = z.read("calendar.txt").decode().splitlines() if "calendar.txt" in z.namelist() else []
        dates = [line.split(",") for line in cal[1:]]
        header = cal[0].split(",") if cal else []
        start_i = header.index("start_date") if "start_date" in header else None
        end_i = header.index("end_date") if "end_date" in header else None
        summary["feeds"][feed] = {
            "url": url,
            "last_modified": last_modified,
            "bytes": len(data),
            "stop_times_rows": t.num_rows,
            "service_start": min(r[start_i] for r in dates) if dates and start_i is not None else None,
            "service_end": max(r[end_i] for r in dates) if dates and end_i is not None else None,
        }
        log(f"  {feed}: {len(data) / 2**20:.1f} MB, {t.num_rows:,} stop_times")

    table = pa.concat_tables(tables)
    # Sort so each stop's rows are written contiguously: one file per partition.
    table = table.take(pc.sort_indices(table, sort_keys=[("stop_id", "ascending")]))
    log(f"writing {table.num_rows:,} rows to {OUT}")
    ds.write_dataset(
        table,
        OUT,
        format="parquet",
        partitioning=ds.partitioning(pa.schema([("stop_id", pa.string())]), flavor="hive"),
        basename_template="part.{i}.parquet",
        max_partitions=100_000,
        max_open_files=1024,
        existing_data_behavior="error",
    )
    db.close()
    summary["rows"] = table.num_rows
    summary["stops"] = pc.count_distinct(table.column("stop_id")).as_py()
    summary["trips"] = pc.count_distinct(table.column("trip_id")).as_py()
    with open(os.path.join(BASE, "schedule.new.json"), "w") as f:
        json.dump(summary, f, indent=2)
    log(json.dumps({k: v for k, v in summary.items() if k != "feeds"}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
