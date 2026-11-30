from fastapi import FastAPI, WebSocket
from kafka import KafkaConsumer, TopicPartition
import json
import asyncio
import math
import threading
import uvicorn
from prometheus_client import Counter, Gauge, start_http_server
import os
import time
from src.route_shapes import RouteShapes

# Metrics
websocket_active_connections = Gauge("websocket_active_connections", "Number of active WebSocket connections")
websocket_new_connections = Counter("websocket_new_connections_total", "Total new WebSocket connections")
websocket_disconnections = Counter("websocket_disconnections_total", "Total WebSocket disconnections")
websocket_messages_sent = Counter("websocket_messages_sent_total", "Total messages sent via WebSocket")
websocket_send_failures = Counter("websocket_send_failures_total", "Total WebSocket send failures")
websocket_message_queue_size = Gauge("websocket_message_queue_size", "Current WebSocket message queue size")
websocket_duplicates_dropped = Counter("websocket_duplicates_dropped_total", "Unchanged vehicle positions not forwarded")
websocket_tracked_buses = Gauge("websocket_tracked_buses", "Buses currently held in the snapshot state")

# Start Prometheus HTTP server
start_http_server(9101)  # Exposes metrics on http://localhost:9101/metrics

TOPIC = "raw.transit.vehicle_positions"
REPLAY_SECONDS = 120      # on startup, rebuild state from this much Kafka history
STALE_SECONDS = 300       # buses not heard from in this long are dropped
MAX_SPEED_MPS = 25        # faster than this between fixes = GPS jump, not motion
MAX_VELOCITY_GAP = 120    # fixes further apart than this are too old to infer velocity
M_PER_DEG = 111_320
PATH_BEHIND_M = 200       # route sent behind the fix (corrections glide along it)
PATH_AHEAD_S = 100        # route sent ahead of the fix: ~100 s of travel at its speed,
PATH_AHEAD_MIN_M = 400    #   at least 400 m and at most 1.5 km (500 m fixed was too
PATH_AHEAD_MAX_M = 1500   #   short: 8% of moving buses ran off the end and stopped)
OFF_ROUTE_M = 60          # fixes further than this from their shape aren't snapped
SPEED_WINDOW_S = 120      # route speed = distance covered over the last ~2 minutes.
                          # Replayed on 96k real fixes vs the last ~30 s only: next-fix
                          # error 64 -> 57 m median, and mid-route buses shown stopped
                          # (caught at a stop/light twice) 25.5% -> 5.9%.

# Route shapes from the static schedule (mounted from gtfs-routes/). Buses are
# moved along these in the browser so they stay on the street.
try:
    t0 = time.time()
    route_shapes = RouteShapes(os.environ.get("GTFS_DIR", "/gtfs"))
    print(f"🗺️ Loaded {len(route_shapes.shapes)} route shapes in {time.time() - t0:.1f}s", flush=True)
except Exception as e:  # without shapes, buses just hold at their reported positions
    print(f"⚠️ Route shapes unavailable ({e}); buses won't follow routes", flush=True)
    route_shapes = None

app = FastAPI()

connected_clients = set()       # Store connected clients
message_queue = asyncio.Queue()  # Buffer messages between Kafka and WebSocket
buses = {}                       # bus id -> latest state sent to clients (event loop only)
tracks = {}                      # bus id -> {"shape", "s", "hist": [(ts, s)]} route position
websocket_snapped = Counter("websocket_snapped_total", "Fixes snapped to their route shape", ["result"])


def update_state(raw):
    """Fold one feed message into `buses`. Returns the client payload, or None if
    the message carries no new position (the feed repeats positions every poll)."""
    bus_id = raw["id"]
    ts = raw["timestamp"]
    lat, lon = raw["latitude"], raw["longitude"]
    prev = buses.get(bus_id)
    if prev and ts <= prev["ts"]:
        return None

    # Position along the route: snap to the trip's shape and send the piece of
    # route around the bus, so the browser moves it along the street instead of
    # in a straight line (which cut corners through parks and buildings).
    route = {}
    sid, shape = route_shapes.shape_for_trip(raw.get("trip_id", "")) if route_shapes else (None, None)
    if shape is not None:
        track = tracks.get(bus_id)
        same = track is not None and track["shape"] == sid
        hint = track["s"] if same else None
        off, s_along, _ = shape.project(lat, lon, hint)
        if off <= OFF_ROUTE_M:
            hist = [h for h in track["hist"] if ts - h[0] <= SPEED_WINDOW_S] if same else []
            vs = 0.0
            if hist and ts - hist[0][0] <= MAX_VELOCITY_GAP + SPEED_WINDOW_S:
                t_old, s_old = hist[0]                     # oldest fix within the window
                if ts > t_old:
                    vs = min(max((s_along - s_old) / (ts - t_old), 0.0), MAX_SPEED_MPS)  # never backwards
            ahead = min(max(vs * PATH_AHEAD_S, PATH_AHEAD_MIN_M), PATH_AHEAD_MAX_M)
            path, path_start = shape.segment(s_along - PATH_BEHIND_M, s_along + ahead)
            route = {"path": path, "pos": round(s_along - path_start, 1), "vs": round(vs, 2)}
            tracks[bus_id] = {"shape": sid, "s": s_along, "hist": hist + [(ts, s_along)]}
            websocket_snapped.labels("snapped").inc()
        else:
            tracks.pop(bus_id, None)
            websocket_snapped.labels("off_route").inc()
    else:
        tracks.pop(bus_id, None)
        websocket_snapped.labels("no_shape").inc()

    # MTA's feed reports bearing counter-clockwise from east (math convention), not
    # clockwise from north as GTFS-rt specifies. Measured against actual movement,
    # the raw value is off by ~84° (random); converted, by ~7°. Send compass degrees.
    raw_bearing = raw.get("bearing")
    bearing = (90 - raw_bearing) % 360 if raw_bearing is not None else 0

    state = {
        "id": bus_id,
        "route": raw["route_id"],
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "ts": ts,
        "bearing": round(bearing, 1),
        **route,
    }
    buses[bus_id] = state
    return state


def prune_stale():
    cutoff = time.time() - STALE_SECONDS
    for bus_id in [b for b, s in buses.items() if s["ts"] < cutoff]:
        del buses[bus_id]
        tracks.pop(bus_id, None)
    websocket_tracked_buses.set(len(buses))


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """Handles WebSocket connections"""
    await websocket.accept()
    websocket_active_connections.inc()
    websocket_new_connections.inc()

    # Cold start: hand the new client every bus we know about in one message,
    # before it joins the live broadcast.
    prune_stale()
    try:
        await websocket.send_json({
            "type": "snapshot",
            "server_time": time.time(),
            "buses": list(buses.values()),
        })
    except Exception as e:
        print(f"❌ Failed to send snapshot: {e}")
        websocket_active_connections.dec()
        websocket_disconnections.inc()
        return

    connected_clients.add(websocket)
    print(f"🚀 WebSocket client connected ({len(connected_clients)} total, {len(buses)} buses in snapshot)")

    try:
        while True:
            await websocket.receive_text()  # Keep connection alive
            await asyncio.sleep(1)
    except Exception as e:
        print(f"❌ WebSocket error: {e}")
    finally:
        connected_clients.discard(websocket)
        print(f"❌ WebSocket client disconnected ({len(connected_clients)} left)")
        websocket_active_connections.dec()
        websocket_disconnections.inc()


async def process_messages():
    """Asynchronously processes messages from the Kafka queue and sends to clients"""
    last_prune = time.time()
    while True:
        bus_data = await message_queue.get()
        websocket_message_queue_size.dec()

        try:
            state = update_state(bus_data)
        except (KeyError, TypeError, ZeroDivisionError) as e:
            print(f"⚠️ Skipping malformed message: {e}")
            continue
        if state is None:
            websocket_duplicates_dropped.inc()
            continue

        if time.time() - last_prune > 60:
            prune_stale()
            last_prune = time.time()

        payload = {"type": "update", "server_time": time.time(), **state}
        disconnected_clients = set()

        # ✅ Iterate over a copy to avoid "Set changed size during iteration" error
        for client in list(connected_clients):
            try:
                await client.send_json(payload)
                websocket_messages_sent.inc()
            except Exception as e:
                print(f"⚠️ Failed to send message to a WebSocket client: {e}")
                websocket_send_failures.inc()
                disconnected_clients.add(client)

        # ✅ Remove disconnected clients **after** iteration
        connected_clients.difference_update(disconnected_clients)
        if disconnected_clients:
            print(f"❌ Removed {len(disconnected_clients)} disconnected WebSocket clients ({len(connected_clients)} remaining)")


def connect_consumer():
    """Single-instance consumer: no consumer group, starts REPLAY_SECONDS back so the
    snapshot (positions + velocities) is warm within seconds of a restart.

    After a reboot Kafka may still be starting. Then either KafkaConsumer() raises
    or partitions_for_topic() returns nothing; assigning zero partitions would
    leave this consumer idle forever (0 buses on the map). Retry until ready."""
    while True:
        try:
            consumer = KafkaConsumer(
                bootstrap_servers="kafka:9092",
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                enable_auto_commit=False,
            )
            partitions = consumer.partitions_for_topic(TOPIC)
            if partitions:
                break
            consumer.close()
        except Exception as e:
            print(f"⏳ Kafka not ready ({type(e).__name__}); retrying", flush=True)
        print(f"⏳ Waiting for Kafka topic {TOPIC}...", flush=True)
        time.sleep(5)

    tps = [TopicPartition(TOPIC, p) for p in partitions]
    consumer.assign(tps)
    start_ms = int((time.time() - REPLAY_SECONDS) * 1000)
    offsets = consumer.offsets_for_times({tp: start_ms for tp in tps})
    for tp in tps:
        found = offsets.get(tp)
        if found is not None:
            consumer.seek(tp, found.offset)
        else:
            consumer.seek_to_end(tp)
    print(f"📼 Replaying last {REPLAY_SECONDS}s from {len(tps)} partition(s)", flush=True)
    return consumer


def kafka_listener(loop):
    """Reads messages from Kafka and pushes them to an asyncio queue. If the
    connection breaks, reconnect instead of letting the thread die silently."""
    asyncio.set_event_loop(loop)
    while True:
        try:
            for message in connect_consumer():
                asyncio.run_coroutine_threadsafe(message_queue.put(message.value), loop)
                websocket_message_queue_size.inc()
        except Exception as e:
            print(f"⚠️ Kafka listener error ({type(e).__name__}: {e}); reconnecting", flush=True)
            time.sleep(5)


@app.on_event("startup")
async def startup_event():
    """Start Kafka consumer and message processor on startup"""
    loop = asyncio.get_running_loop()  # Get the main event loop
    thread = threading.Thread(target=kafka_listener, args=(loop,), daemon=True)
    thread.start()
    asyncio.create_task(process_messages())


if __name__ == "__main__":
    cert_file = "/etc/ssl/certs/nginx.crt"
    key_file = "/etc/ssl/certs/nginx.key"

    uvicorn.run(
        app,
        host="0.0.0.0",
        port=8001,
        ssl_certfile=cert_file,
        ssl_keyfile=key_file
        )
