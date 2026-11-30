"""Stop events: when each bus passed each stop, and the stats built from that.

Replaces the Flink schedule-adherence logic, which timed an "arrival" at the
first moment a bus reported a stop as its *next* stop (i.e. when it left the
previous one: 30 s to 2+ min early), counted ~19% of trip/stop pairs twice,
and kept outliers in plain means.

For each new GPS fix the bus is placed on its trip's route shape; every stop
between the previous fix and this one gets one event, timed by interpolating
along the route. Each event carries:
  delay        vs. the scheduled arrival (best-fitting service date)
  headway      gap behind the previous bus at that stop on that route and
               direction, and the scheduled gap between those two trips
  segment      distance and time since this trip's previous stop (for speed)
Events go to Postgres (stop_events, 9 days); hourly per-route stats go to
stats_route_hour (kept), and weekly speeds on every block between two stops to
stats_segment_week (kept; the speed map at /speeds). Definitions follow MTA's bus metrics:
  on time        1 min early to 5 min late
  wait OK        gap <= scheduled gap + 3 min (weekday peaks) / + 5 min
  bunched        gap < 25% of the scheduled gap
"""
import json
import os
import re
import sqlite3
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import date, datetime, time as dtime, timedelta
from zoneinfo import ZoneInfo

import psycopg2
import psycopg2.extras
from kafka import KafkaConsumer

sys.path.insert(0, "/shared")                 # route_shapes.py from the stream processor
from route_shapes import RouteShapes          # noqa: E402

TZ = ZoneInfo("America/New_York")
TOPIC = "raw.transit.vehicle_positions"
SCHEDULE_DB = os.environ.get("SCHEDULE_DB", "/data/schedule.sqlite")
GTFS_DIR = os.environ.get("GTFS_DIR", "/gtfs")
DATABASE_URL = os.environ["DATABASE_URL"]

OFF_ROUTE_M = 60          # fixes further than this from their shape are ignored
MAX_GAP_S = 300           # don't interpolate across gaps between fixes longer than this
SUSPECT_DELAY_S = 3600    # |delay| beyond this: almost certainly a mis-tagged trip
FLUSH_EVERY_S = 5
API_PORT = 8080           # live predictions, proxied by nginx at /api/live/
SPEED_WINDOW_S = 900      # a bus's speed = distance along route over the last ~15 min
SPEED_MIN_SPAN_S = 120    #   (needs at least 2 min of history; else a typical speed)
TYPICAL_SPEED = 4.0       # m/s (~9 mph, the city median including stops)
PREDICT_HORIZON_S = 1800  # predict arrivals up to 30 min ahead (further out they overestimated by up to ~20 min)
STALE_FIX_S = 300         # no prediction for a bus not heard from in 5 min
ROLLUP_EVERY_S = 300
RETENTION_DAYS = 9        # > 7 so last week is still whole when it is finalized on Monday
SEGMENT_ROLLUP_EVERY_S = 3600
PERIODS = [(0, 6), (6, 10), (10, 15), (15, 19), (19, 24)]   # local hours; see stats_segment_week
HEADWAY_COVERAGE_S = 3600 # record a gap only with >= 1 h of arrival history behind it:
                          # otherwise only short gaps can be seen and bunching reads
                          # far too high (49% in the first hour of a fresh start)

SCHEMA = """
CREATE TABLE IF NOT EXISTS stop_events (
    service_date    date     NOT NULL,
    trip_id         text     NOT NULL,
    stop_sequence   int      NOT NULL,
    route_id        text     NOT NULL,
    direction_id    smallint NOT NULL,
    stop_id         text     NOT NULL,
    vehicle_id      text,
    observed_at     timestamptz NOT NULL,     -- when the bus passed the stop (UTC)
    scheduled_at    timestamptz,
    delay_s         int,
    is_origin       boolean  NOT NULL,         -- first stop: departure matters, excluded
    suspect         boolean  NOT NULL,         -- |delay| > 1 h: excluded from stats
    headway_s       int,                       -- gap behind the previous bus at this stop
    sched_headway_s int,                       -- scheduled gap between those two trips
    seg_dist_m      real,                      -- since this trip's previous stop
    seg_time_s      real,
    PRIMARY KEY (service_date, trip_id, stop_sequence)
);
CREATE INDEX IF NOT EXISTS stop_events_observed_at ON stop_events (observed_at);
ALTER TABLE stop_events ADD COLUMN IF NOT EXISTS prev_stop_id text;   -- this trip's previous stop

-- One row per block (pair of consecutive stops, shared by every route that runs
-- along it), with where it lies on a route shape so the map can draw it.
CREATE TABLE IF NOT EXISTS segments (
    id          serial PRIMARY KEY,
    from_stop   text NOT NULL,
    to_stop     text NOT NULL,
    shape_id    text NOT NULL,
    s_from      real NOT NULL,
    s_to        real NOT NULL,
    UNIQUE (from_stop, to_stop)
);

-- Weekly speed on every block, by weekday/weekend and time of day (period:
-- 0 overnight 0-6, 1 AM peak 6-10, 2 midday 10-15, 3 PM peak 15-19, 4 evening
-- 19-24, New York time). Kept indefinitely, for before/after comparisons.
CREATE TABLE IF NOT EXISTS stats_segment_week (
    week_start  date     NOT NULL,             -- Monday, New York time
    day_type    text     NOT NULL,             -- weekday | weekend
    period      smallint NOT NULL,
    from_stop   text     NOT NULL,
    to_stop     text     NOT NULL,
    routes      text[]   NOT NULL,
    trips       int      NOT NULL,             -- bus passes timed
    dist_m      real     NOT NULL,             -- median block length along the route
    time_med_s  real     NOT NULL,             -- median time from stop to stop
    time_p90_s  real     NOT NULL,             -- slow end (1 in 10 buses takes longer)
    PRIMARY KEY (week_start, day_type, period, from_stop, to_stop)
);

CREATE TABLE IF NOT EXISTS stats_route_hour (
    hour_local      timestamp NOT NULL,        -- hour in New York local time
    route_id        text      NOT NULL,
    direction_id    smallint  NOT NULL,
    arrivals        int,
    delay_median_s  real,
    delay_p90_s     real,
    on_time_pct     real,
    headways        int,
    wait_ok_pct     real,
    bunched_pct     real,
    dist_m          real,
    time_s          real,
    speed_kmh       real,
    PRIMARY KEY (hour_local, route_id, direction_id)
);
"""

# Recompute the current and previous two (NY local) hours from raw events.
ROLLUP = """
WITH since AS (
    SELECT (date_trunc('hour', now() AT TIME ZONE 'America/New_York') - interval '2 hours') AS h
), ev AS (
    SELECT e.*, date_trunc('hour', e.observed_at AT TIME ZONE 'America/New_York') AS hour_local
    FROM stop_events e, since
    WHERE e.observed_at >= (since.h AT TIME ZONE 'America/New_York')
)
INSERT INTO stats_route_hour
SELECT hour_local, route_id, direction_id,
    count(*) FILTER (WHERE ok),
    percentile_cont(0.5) WITHIN GROUP (ORDER BY delay_s) FILTER (WHERE ok),
    percentile_cont(0.9) WITHIN GROUP (ORDER BY delay_s) FILTER (WHERE ok),
    100.0 * avg((delay_s BETWEEN -60 AND 300)::int) FILTER (WHERE ok),
    count(*) FILTER (WHERE hw),
    100.0 * avg((headway_s <= sched_headway_s + CASE WHEN peak THEN 180 ELSE 300 END)::int) FILTER (WHERE hw),
    100.0 * avg((headway_s < 0.25 * sched_headway_s)::int) FILTER (WHERE hw),
    sum(seg_dist_m) FILTER (WHERE seg),
    sum(seg_time_s) FILTER (WHERE seg),
    3.6 * sum(seg_dist_m) FILTER (WHERE seg) / NULLIF(sum(seg_time_s) FILTER (WHERE seg), 0)
FROM (
    SELECT *,
        (NOT is_origin AND NOT suspect AND delay_s IS NOT NULL) AS ok,
        (sched_headway_s IS NOT NULL AND NOT suspect) AS hw,
        (seg_time_s > 0 AND seg_dist_m > 0 AND seg_time_s < 1800
            AND 3.6 * seg_dist_m / seg_time_s < 80) AS seg,
        (extract(isodow FROM hour_local) <= 5
            AND (extract(hour FROM hour_local) BETWEEN 6 AND 8
                 OR extract(hour FROM hour_local) BETWEEN 16 AND 18)) AS peak
    FROM ev
) x
GROUP BY hour_local, route_id, direction_id
ON CONFLICT (hour_local, route_id, direction_id) DO UPDATE SET
    arrivals = EXCLUDED.arrivals, delay_median_s = EXCLUDED.delay_median_s,
    delay_p90_s = EXCLUDED.delay_p90_s, on_time_pct = EXCLUDED.on_time_pct,
    headways = EXCLUDED.headways, wait_ok_pct = EXCLUDED.wait_ok_pct,
    bunched_pct = EXCLUDED.bunched_pct, dist_m = EXCLUDED.dist_m,
    time_s = EXCLUDED.time_s, speed_kmh = EXCLUDED.speed_kmh;
"""


# Rebuild one week of stats_segment_week from raw events (%(week)s: its Monday).
SEGMENT_ROLLUP = """
DELETE FROM stats_segment_week WHERE week_start = %(week)s;
INSERT INTO stats_segment_week
SELECT %(week)s, day_type, period, prev_stop_id, stop_id, array_agg(DISTINCT route_id ORDER BY route_id),
       count(*),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY seg_dist_m),
       percentile_cont(0.5) WITHIN GROUP (ORDER BY seg_time_s),
       percentile_cont(0.9) WITHIN GROUP (ORDER BY seg_time_s)
FROM (
    SELECT e.*, local,
        CASE WHEN extract(isodow FROM local) >= 6 THEN 'weekend' ELSE 'weekday' END AS day_type,
        CASE WHEN extract(hour FROM local) < 6 THEN 0 WHEN extract(hour FROM local) < 10 THEN 1
             WHEN extract(hour FROM local) < 15 THEN 2 WHEN extract(hour FROM local) < 19 THEN 3
             ELSE 4 END AS period
    FROM stop_events e, LATERAL (SELECT e.observed_at AT TIME ZONE 'America/New_York' AS local) l
    WHERE e.observed_at >= (%(week)s::timestamp AT TIME ZONE 'America/New_York')
      AND e.observed_at <  ((%(week)s::timestamp + interval '7 days') AT TIME ZONE 'America/New_York')
      AND e.prev_stop_id IS NOT NULL AND NOT e.suspect
      AND e.seg_time_s > 0 AND e.seg_time_s < 1800 AND e.seg_dist_m > 0
      AND 3.6 * e.seg_dist_m / e.seg_time_s < 80
) x
GROUP BY day_type, period, prev_stop_id, stop_id;
"""


def log(msg):
    print(f"[{datetime.now(TZ):%Y-%m-%d %H:%M:%S}] {msg}", flush=True)


def secs(hms):
    h, m, s = (int(x) for x in hms.split(":"))
    return h * 3600 + m * 60 + s


class Schedule:
    """Per-trip stop lists from schedule.sqlite, with each stop's distance along
    the trip's route shape (computed once per shape + stop pattern)."""

    def __init__(self, shapes):
        self.db = sqlite3.connect(f"file:{SCHEDULE_DB}?mode=ro", uri=True, check_same_thread=False)
        self.shapes = shapes
        self.trips = {}
        self.patterns = {}
        self.stop_xy = {}
        self.names = {}
        self._stops_geojson = None

    def stop_pos(self, stop_id):
        if stop_id not in self.stop_xy:
            r = self.db.execute("SELECT lat, lon FROM stops WHERE stop_id = ?", (stop_id,)).fetchone()
            self.stop_xy[stop_id] = r
        return self.stop_xy[stop_id]

    def stop_name(self, stop_id):
        if stop_id not in self.names:
            r = self.db.execute("SELECT name FROM stops WHERE stop_id = ?", (stop_id,)).fetchone()
            self.names[stop_id] = (r[0] if r else None) or stop_id
        return self.names[stop_id]

    def stops_geojson(self):
        """All stops as a compact GeoJSON layer for the map (cached)."""
        if self._stops_geojson is None:
            feats = [{"type": "Feature", "geometry": {"type": "Point", "coordinates": [round(lon, 5), round(lat, 5)]},
                      "properties": {"id": sid, "name": name}}
                     for sid, lat, lon, name in self.db.execute("SELECT stop_id, lat, lon, name FROM stops")]
            self._stops_geojson = json.dumps({"type": "FeatureCollection", "features": feats},
                                             separators=(",", ":")).encode()
        return self._stops_geojson

    def trip(self, trip_id):
        if trip_id in self.trips:
            return self.trips[trip_id]
        if len(self.trips) > 20000:
            self.trips.clear()
        info = None
        t = self.db.execute("SELECT route_id, direction_id, shape_id, headsign FROM trips WHERE trip_id = ?",
                            (trip_id,)).fetchone()
        shape = self.shapes.shapes.get(t[2]) if t else None
        if shape is not None:
            rows = self.db.execute("SELECT stop_sequence, stop_id, arrival_time FROM stop_times "
                                   "WHERE trip_id = ? ORDER BY stop_sequence", (trip_id,)).fetchall()
            key = (t[2], tuple(r[1] for r in rows))
            if key not in self.patterns:                       # place stops on the shape, in order
                s_list, hint = [], None
                for _, stop_id, _ in rows:
                    pos = self.stop_pos(stop_id)
                    s = shape.project(pos[0], pos[1], hint)[1] if pos else (hint or 0.0)
                    if hint is not None and s < hint:          # keep stops in route order
                        s = hint
                    s_list.append(s); hint = s
                self.patterns[key] = s_list
            stops = [(seq, sid, secs(arr), s) for (seq, sid, arr), s in zip(rows, self.patterns[key])]
            info = {"route": t[0], "dir": t[1], "shape": shape, "shape_id": t[2], "headsign": t[3], "stops": stops}
        self.trips[trip_id] = info
        return info


def best_service_date(observed, sched_s):
    """Service date whose scheduled time is closest to when the bus was seen
    (GTFS times run past 24:00 for trips that cross midnight)."""
    local = observed.astimezone(TZ)
    best = None
    for d in (local.date() - timedelta(days=1), local.date()):
        sched = datetime.combine(d, dtime(), TZ) + timedelta(seconds=sched_s)
        if best is None or abs((observed - sched).total_seconds()) < abs((observed - best[1]).total_seconds()):
            best = (d, sched)
    return best


class Tracker:
    def __init__(self, schedule):
        self.schedule = schedule
        self.bus = {}            # vehicle -> {trip, ts, s, next, last_stop: (s, t, stop_id)}
        self.last_at_stop = {}   # (route, dir, stop) -> (t, trip, sched)
        self.pending = []
        self.known_segments = set()   # (from_stop, to_stop) already in the segments table
        self.new_segments = []
        self.counts = {"fixes": 0, "events": 0}
        self.history_start = time.time()   # earliest arrival history we have

    def warm_start(self, conn):
        """Reload the latest arrival at every stop (last 3 h) so a restart
        doesn't lose the history that gaps between buses are measured from."""
        with conn.cursor() as c:
            c.execute("""SELECT DISTINCT ON (route_id, direction_id, stop_id)
                             route_id, direction_id, stop_id, extract(epoch FROM observed_at), trip_id, scheduled_at
                         FROM stop_events WHERE observed_at > now() - interval '3 hours'
                         ORDER BY route_id, direction_id, stop_id, observed_at DESC""")
            for route, d, stop, t, trip, sched in c.fetchall():
                self.last_at_stop[(route, d, stop)] = (float(t), trip, sched)
            c.execute("SELECT extract(epoch FROM min(observed_at)) FROM stop_events "
                      "WHERE observed_at > now() - interval '3 hours'")
            first = c.fetchone()[0]
            if first:
                self.history_start = float(first)
        return len(self.last_at_stop)

    def fix(self, v):
        trip_id, vid, ts = v.get("trip_id"), v.get("id"), v.get("timestamp")
        if not trip_id or not vid or not ts:
            return
        info = self.schedule.trip(trip_id)
        if not info:
            return
        st = self.bus.get(vid)
        same = st is not None and st["trip"] == trip_id
        off, s, _ = info["shape"].project(v["latitude"], v["longitude"], st["s"] if same else None)
        if off > OFF_ROUTE_M:
            return
        self.counts["fixes"] += 1
        stops = info["stops"]
        if not same:                                   # new trip: skip stops already passed
            nxt = 0
            while nxt < len(stops) and stops[nxt][3] < s - 5:
                nxt += 1
            self.bus[vid] = {"trip": trip_id, "ts": ts, "s": s, "next": nxt, "last_stop": None,
                             "hist": [(ts, s)], "delay": None}
            return
        if ts <= st["ts"] or s < st["s"] - 30:         # stale or GPS jitter backwards
            return
        dt = ts - st["ts"]
        while st["next"] < len(stops) and stops[st["next"]][3] <= s:
            seq, stop_id, sched_s, stop_s = stops[st["next"]]
            st["next"] += 1
            if dt > MAX_GAP_S:                          # too long a gap to time it well
                st["last_stop"] = None
                continue
            frac = 1.0 if s <= st["s"] else min(max((stop_s - st["s"]) / (s - st["s"]), 0.0), 1.0)
            t_arr = st["ts"] + frac * dt
            self.emit(vid, trip_id, info, seq, stop_id, sched_s, stop_s, t_arr, is_origin=(seq == stops[0][0]))
        st["ts"], st["s"] = ts, s
        st["hist"] = [h for h in st["hist"] if ts - h[0] <= SPEED_WINDOW_S] + [(ts, s)]

    # ---- live predictions -------------------------------------------------
    def speed(self, st):
        """Metres per second along the route over the last ~15 minutes,
        including time at stops and lights (what predictions need)."""
        t0, s0 = st["hist"][0]
        if st["ts"] - t0 >= SPEED_MIN_SPAN_S:
            return min(max((st["s"] - s0) / (st["ts"] - t0), 1.5), 20.0)
        return TYPICAL_SPEED

    def upcoming(self, vid, now, limit=None):
        """Predicted arrivals at this bus's remaining stops, within the horizon."""
        st = self.bus.get(vid)
        if not st or now - st["ts"] > STALE_FIX_S:
            return None, []
        info = self.schedule.trip(st["trip"])
        if not info:
            return None, []
        v, out = self.speed(st), []
        for seq, stop_id, sched_s, stop_s in info["stops"][st["next"]:]:
            eta = max(st["ts"] + (stop_s - st["s"]) / v, now)     # data lags; never in the past
            if eta - now > PREDICT_HORIZON_S:
                break
            _, sched = best_service_date(datetime.fromtimestamp(eta, TZ), sched_s)
            out.append({"stop_id": stop_id, "eta": round(eta), "minutes": round((eta - now) / 60),
                        "delay_s": round(eta - sched.timestamp())})
            if limit and len(out) >= limit:
                break
        return info, out

    def stop_arrivals(self, stop_id, now, limit=10):
        rows = []
        for vid, st in self.bus.items():
            info = self.schedule.trips.get(st["trip"])
            if not info or not any(x[1] == stop_id for x in info["stops"][st["next"]:]):
                continue
            info, pred = self.upcoming(vid, now)
            p = next((x for x in pred if x["stop_id"] == stop_id), None)
            if p:
                rows.append({"vehicle": vid, "route": info["route"], "headsign": info["headsign"],
                             "eta": p["eta"], "minutes": p["minutes"], "delay_s": p["delay_s"]})
        rows.sort(key=lambda r: r["eta"])
        return {"stop": {"id": stop_id, "name": self.schedule.stop_name(stop_id)}, "now": round(now),
                "arrivals": rows[:limit]}

    def vehicle(self, vid, now):
        st = self.bus.get(vid)
        if not st:
            return None
        info, pred = self.upcoming(vid, now, limit=5)
        if not info:
            return None
        for p in pred:
            p["name"] = self.schedule.stop_name(p["stop_id"])
        return {"vehicle": vid, "route": info["route"], "headsign": info["headsign"],
                "shape_id": info["shape_id"], "delay_s": st["delay"],
                "fix_age_s": round(now - st["ts"]), "next_stops": pred}

    def emit(self, vid, trip_id, info, seq, stop_id, sched_s, stop_s, t_arr, is_origin):
        observed = datetime.fromtimestamp(t_arr, TZ)
        service_date, sched = best_service_date(observed, sched_s)
        delay = round((observed - sched).total_seconds())
        suspect = abs(delay) > SUSPECT_DELAY_S

        key = (info["route"], info["dir"], stop_id)
        prev = self.last_at_stop.get(key)
        headway = sched_headway = None
        if (prev and prev[1] != trip_id and 0 < t_arr - prev[0] < 3 * 3600
                and t_arr - self.history_start >= HEADWAY_COVERAGE_S):
            headway = round(t_arr - prev[0])
            sh = (sched - prev[2]).total_seconds()
            if 0 < sh <= 2 * 3600:
                sched_headway = round(sh)
        if not prev or t_arr > prev[0]:
            self.last_at_stop[key] = (t_arr, trip_id, sched)

        st = self.bus[vid]
        seg_d = seg_t = prev_stop = None
        if st["last_stop"]:
            prev_s, prev_t, prev_stop = st["last_stop"]
            seg_d, seg_t = stop_s - prev_s, t_arr - prev_t
            if (prev_stop, stop_id) not in self.known_segments and seg_d > 0:
                self.known_segments.add((prev_stop, stop_id))
                self.new_segments.append((prev_stop, stop_id, info["shape_id"], prev_s, stop_s))
        st["last_stop"] = (stop_s, t_arr, stop_id)

        if not is_origin and not suspect:
            st["delay"] = delay
        self.pending.append((service_date, trip_id, seq, info["route"], info["dir"], stop_id, vid,
                             observed, sched, delay, is_origin, suspect, headway, sched_headway, seg_d, seg_t,
                             prev_stop))
        self.counts["events"] += 1


LOCK = threading.Lock()   # the API reads tracker state the main loop updates


class Speeds:
    """Block speeds for the speed map (/speeds), read from Postgres."""
    _geo = (0.0, None)          # (built at, GeoJSON bytes)

    @staticmethod
    def query(sql, args=()):
        conn = psycopg2.connect(DATABASE_URL)
        try:
            with conn.cursor() as c:
                c.execute(sql, args)
                return c.fetchall()
        finally:
            conn.close()

    @classmethod
    def weeks(cls):
        rows = cls.query("SELECT week_start, count(DISTINCT (from_stop, to_stop)), sum(trips) "
                         "FROM stats_segment_week GROUP BY 1 ORDER BY 1 DESC")
        return {"weeks": [{"week": w.isoformat(), "blocks": b, "passes": int(n)} for w, b, n in rows],
                "periods": ["Overnight (12-6 am)", "AM peak (6-10 am)", "Midday (10 am-3 pm)",
                            "PM peak (3-7 pm)", "Evening (7 pm-12 am)"]}

    @classmethod
    def geometry(cls, shapes):
        """Every known block as a line along its route shape (cached 1 h)."""
        built, body = cls._geo
        if body is None or time.time() - built > 3600:
            feats = []
            for sid, f, t, shape_id, s0, s1 in cls.query(
                    "SELECT id, from_stop, to_stop, shape_id, s_from, s_to FROM segments"):
                shape = shapes.get(shape_id)
                if shape is None:
                    continue
                pts, _ = shape.segment(s0, s1)
                if len(pts) < 2:
                    continue
                feats.append({"type": "Feature", "id": sid,
                              "geometry": {"type": "LineString", "coordinates": [[lon, lat] for lat, lon in pts]},
                              "properties": {"f": f, "t": t}})
            body = json.dumps({"type": "FeatureCollection", "features": feats}, separators=(",", ":")).encode()
            cls._geo = (time.time(), body)
        return body

    @classmethod
    def data(cls, week, day_type, period):
        rows = cls.query("""
            SELECT s.id, w.trips, round(w.dist_m), round(w.time_med_s), round(w.time_p90_s),
                   array_to_string(w.routes, ' ')
            FROM stats_segment_week w JOIN segments s USING (from_stop, to_stop)
            WHERE w.week_start = %s AND w.day_type = %s AND w.period = %s""", (week, day_type, period))
        return {"week": week, "day": day_type, "period": period,
                "columns": ["id", "passes", "length_m", "median_s", "p90_s", "routes"],
                "rows": [list(r[:1]) + [int(x) for x in r[1:5]] + [r[5]] for r in rows]}


class Api(BaseHTTPRequestHandler):
    """Live predictions for the map: /api/live/stops.geojson,
    /api/live/stops/<stop_id>, /api/live/vehicles/<vehicle_id>.
    Block speeds for /speeds: /api/speeds/weeks, /api/speeds/blocks.geojson,
    /api/speeds/data?week=YYYY-MM-DD&day=weekday|weekend&period=0-4."""
    tracker = None

    def log_message(self, *args):
        pass

    def reply(self, code, body, cache="no-store", ctype="application/json"):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", cache)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
        t = self.tracker
        try:
            if path == "/api/live/stops.geojson":
                return self.reply(200, t.schedule.stops_geojson(), cache="public, max-age=3600",
                                  ctype="application/geo+json")
            m = re.fullmatch(r"/api/live/stops/([^/]+)", path)
            if m:
                with LOCK:
                    data = t.stop_arrivals(m.group(1), time.time())
                return self.reply(200, json.dumps(data).encode())
            m = re.fullmatch(r"/api/live/vehicles/(.+)", path)
            if m:
                with LOCK:
                    data = t.vehicle(m.group(1), time.time())
                if data is None:
                    return self.reply(404, b'{"error":"not tracked"}')
                return self.reply(200, json.dumps(data).encode())
            if path == "/api/speeds/weeks":
                return self.reply(200, json.dumps(Speeds.weeks()).encode(), cache="public, max-age=600")
            if path == "/api/speeds/blocks.geojson":
                return self.reply(200, Speeds.geometry(t.schedule.shapes.shapes), cache="public, max-age=3600",
                                  ctype="application/geo+json")
            if path == "/api/speeds/data":
                q = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                week, day, period = q.get("week", [""])[0], q.get("day", ["weekday"])[0], q.get("period", ["1"])[0]
                if not (re.fullmatch(r"\d{4}-\d{2}-\d{2}", week) and day in ("weekday", "weekend")
                        and period in "01234" and len(period) == 1):
                    return self.reply(400, b'{"error":"week=YYYY-MM-DD&day=weekday|weekend&period=0-4"}')
                return self.reply(200, json.dumps(Speeds.data(week, day, int(period))).encode(),
                                  cache="public, max-age=600")
            self.reply(404, b'{"error":"not found"}')
        except Exception as e:
            self.reply(500, json.dumps({"error": f"{type(e).__name__}: {e}"}).encode())


def segment_rollups():
    """Every hour, rebuild this week's block speeds; on Mondays also finalize
    last week (its raw events are still kept, RETENTION_DAYS > 7)."""
    conn = None
    while True:
        try:
            if conn is None:
                conn = connect_db()
                conn.autocommit = False
            today = datetime.now(TZ).date()
            monday = today - timedelta(days=today.weekday())
            weeks = [monday] + ([monday - timedelta(days=7)] if today == monday else [])
            for week in weeks:
                t0 = time.time()
                with conn:                                     # one transaction per week
                    with conn.cursor() as c:
                        c.execute(SEGMENT_ROLLUP, {"week": week})
                        n = c.rowcount
                log(f"block speeds for week of {week}: {n} rows in {time.time() - t0:.0f}s")
        except Exception as e:
            log(f"block speed rollup failed: {type(e).__name__}: {e}")
            conn = None
        time.sleep(SEGMENT_ROLLUP_EVERY_S)


def connect_db():
    while True:
        try:
            conn = psycopg2.connect(DATABASE_URL)
            conn.autocommit = True
            with conn.cursor() as c:
                c.execute(SCHEMA)
            return conn
        except Exception as e:
            log(f"database not ready ({e}); retrying")
            time.sleep(5)


def consumer():
    while True:
        try:
            return KafkaConsumer(TOPIC, bootstrap_servers="kafka:9092", group_id="stop-events",
                                 auto_offset_reset="latest", enable_auto_commit=True,
                                 value_deserializer=lambda b: json.loads(b))
        except Exception as e:
            log(f"Kafka not ready ({type(e).__name__}); retrying")
            time.sleep(5)


def main():
    t0 = time.time()
    shapes = RouteShapes(GTFS_DIR)
    tracker = Tracker(Schedule(shapes))
    log(f"loaded {len(shapes.shapes)} route shapes in {time.time() - t0:.1f}s")
    conn = connect_db()
    log(f"warm start: latest arrival at {tracker.warm_start(conn)} stops; gap history since "
        f"{datetime.fromtimestamp(tracker.history_start, TZ):%H:%M}")
    with conn.cursor() as c:
        c.execute("SELECT from_stop, to_stop FROM segments")
        tracker.known_segments = set(c.fetchall())
    threading.Thread(target=segment_rollups, daemon=True).start()
    Api.tracker = tracker
    threading.Thread(target=ThreadingHTTPServer(("0.0.0.0", API_PORT), Api).serve_forever, daemon=True).start()
    log(f"live predictions API on :{API_PORT}")
    kafka = consumer()
    last_flush = last_rollup = time.time()
    last_retention = 0.0
    seen = {}
    while True:
        batch = kafka.poll(timeout_ms=1000, max_records=5000)
        with LOCK:
            for records in batch.values():
                for r in records:
                    v = r.value
                    if seen.get(v.get("id")) == v.get("timestamp"):
                        continue
                    seen[v.get("id")] = v.get("timestamp")
                    tracker.fix(v)
        now = time.time()
        if tracker.pending and now - last_flush >= FLUSH_EVERY_S:
            with conn.cursor() as c:
                psycopg2.extras.execute_values(c, "INSERT INTO stop_events VALUES %s ON CONFLICT DO NOTHING",
                                               tracker.pending, page_size=1000)
            tracker.pending.clear()
            if tracker.new_segments:
                with conn.cursor() as c:
                    psycopg2.extras.execute_values(
                        c, "INSERT INTO segments (from_stop, to_stop, shape_id, s_from, s_to) VALUES %s "
                           "ON CONFLICT DO NOTHING", tracker.new_segments)
                tracker.new_segments.clear()
            last_flush = now
        if now - last_rollup >= ROLLUP_EVERY_S:
            with conn.cursor() as c:
                c.execute(ROLLUP)
            log(f"rollup done; {tracker.counts['events']} events from {tracker.counts['fixes']} fixes so far")
            last_rollup = now
        if now - last_retention >= 86400:
            with conn.cursor() as c:
                c.execute(f"DELETE FROM stop_events WHERE observed_at < now() - interval '{RETENTION_DAYS} days'")
                log(f"retention: deleted {c.rowcount} events older than {RETENTION_DAYS} days")
            last_retention = now


if __name__ == "__main__":
    main()
