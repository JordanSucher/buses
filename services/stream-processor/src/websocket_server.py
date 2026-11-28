from fastapi import FastAPI, WebSocket
from kafka import KafkaConsumer
import json
import asyncio
import threading
import ssl
import uvicorn
from prometheus_client import Counter, Gauge, Histogram, start_http_server
import time

# Metrics
websocket_active_connections = Gauge("websocket_active_connections", "Number of active WebSocket connections")
websocket_new_connections = Counter("websocket_new_connections_total", "Total new WebSocket connections")
websocket_disconnections = Counter("websocket_disconnections_total", "Total WebSocket disconnections")
websocket_messages_sent = Counter("websocket_messages_sent_total", "Total messages sent via WebSocket")
websocket_send_failures = Counter("websocket_send_failures_total", "Total WebSocket send failures")
websocket_message_queue_size = Gauge("websocket_message_queue_size", "Current WebSocket message queue size")

# Start Prometheus HTTP server
start_http_server(9101)  # Exposes metrics on http://localhost:9101/metrics

app = FastAPI()

connected_clients = set()  # Store connected clients
message_queue = asyncio.Queue()  # Buffer messages between Kafka and WebSocket

# Set up Kafka consumer (Runs in a separate thread)
consumer = KafkaConsumer(
    "raw.transit.vehicle_positions",
    bootstrap_servers="kafka:9092",
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    auto_offset_reset="latest",
    group_id="bus-tracker-group"
)

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    """Handles WebSocket connections"""
    await websocket.accept()
    connected_clients.add(websocket)
    websocket_active_connections.inc()
    websocket_new_connections.inc()
    print(f"🚀 WebSocket client connected ({len(connected_clients)} total)")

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
    while True:
        bus_data = await message_queue.get()
        websocket_message_queue_size.dec()
        transformed_data = {
            "id": bus_data["id"],
            "latitude": bus_data["latitude"],
            "longitude": bus_data["longitude"],
            "speed": bus_data["speed"],
            "route": bus_data["route_id"],
            "timestamp": bus_data["timestamp"],
            "bearing": bus_data["bearing"]
        }

        disconnected_clients = set()

        # ✅ Iterate over a copy to avoid "Set changed size during iteration" error
        for client in list(connected_clients):
            try:
                await client.send_json(transformed_data)
                websocket_messages_sent.inc()
            except Exception as e:
                print(f"⚠️ Failed to send message to a WebSocket client: {e}")
                websocket_send_failures.inc()
                disconnected_clients.add(client)

        # ✅ Remove disconnected clients **after** iteration
        connected_clients.difference_update(disconnected_clients)
        if disconnected_clients:
            print(f"❌ Removed {len(disconnected_clients)} disconnected WebSocket clients ({len(connected_clients)} remaining)")


def kafka_listener(loop):
    """Reads messages from Kafka and pushes them to an asyncio queue"""
    asyncio.set_event_loop(loop)
    for message in consumer:
        bus_data = message.value
        print("Received message:", bus_data)
        asyncio.run_coroutine_threadsafe(message_queue.put(bus_data), loop)
        websocket_message_queue_size.inc()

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
