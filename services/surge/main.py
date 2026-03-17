"""
Surge Service — computes demand/supply ratio per zone every 30 seconds.

Formula: multiplier = max(1.0, demand / max(supply, 1) * 0.8), clamped to [1.0, 3.5]
Publishes surge updates to NATS surge.zone.{zone_id} for Gateway to relay to clients.

Design: Separate consumer group means surge computation doesn't affect other consumers.
The 30-second compute interval means this service naturally lags, which is fine —
surge pricing doesn't need millisecond precision.
"""
import asyncio
import json
import sys
import time
from collections import deque
import structlog
import nats
import httpx
from fastapi import FastAPI
from contextlib import asynccontextmanager
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Gauge, make_asgi_app

sys.path.insert(0, '/app')
from common.config import settings
from common.events import TripEvent, SurgeUpdate

log = structlog.get_logger()

surge_multiplier_gauge = Gauge('surge_multiplier', 'Current surge multiplier', ['zone'])

# Zone definitions (NYC area bounding box)
# lat range: 40.60 - 40.85, lng range: -74.10 - -73.70
LAT_MIN, LAT_MAX = 40.60, 40.85
LNG_MIN, LNG_MAX = -74.10, -73.70
LAT_MID = (LAT_MIN + LAT_MAX) / 2
LNG_MID = (LNG_MIN + LNG_MAX) / 2

ZONES = {
    "zone-NW": (LAT_MID, LAT_MAX, LNG_MIN, LNG_MID),
    "zone-NE": (LAT_MID, LAT_MAX, LNG_MID, LNG_MAX),
    "zone-SW": (LAT_MIN, LAT_MID, LNG_MIN, LNG_MID),
    "zone-SE": (LAT_MIN, LAT_MID, LNG_MID, LNG_MAX),
}

def get_zone(lat, lng) -> str:
    ns = "N" if lat >= LAT_MID else "S"
    ew = "E" if lng >= LNG_MID else "W"
    return f"zone-{ns}{ew}"

# Sliding window: active trips per zone (last 5 min)
WINDOW_SECONDS = 300
active_trips: dict[str, deque] = {z: deque() for z in ZONES}
current_surge: dict[str, float] = {z: 1.0 for z in ZONES}

running = True
nc = None

def record_trip_event(event: TripEvent, action: str):
    """Record trip start/complete for demand calculation."""
    zone = event.zone_id if event.zone_id in ZONES else get_zone(event.pickup_lat, event.pickup_lng)
    now = time.time()
    if action == "start":
        active_trips[zone].append(now)
    # Prune old entries
    while active_trips[zone] and now - active_trips[zone][0] > WINDOW_SECONDS:
        active_trips[zone].popleft()

async def compute_surge():
    """Recompute surge multipliers and publish to NATS."""
    global current_surge

    # Get supply from Matching Service
    supply: dict[str, int] = {z: 0 for z in ZONES}
    try:
        async with httpx.AsyncClient(timeout=5.0) as client:
            resp = await client.get("http://matching:8000/drivers")
            data = resp.json()
            # All available drivers contribute to supply (simplified: distribute evenly)
            total_available = len(data.get("available", []))
            for zone in ZONES:
                supply[zone] = max(1, total_available // len(ZONES))
    except Exception as e:
        log.warning("surge_supply_fetch_failed", error=str(e), service="surge")

    now = time.time()
    for zone in ZONES:
        # Prune window
        while active_trips[zone] and now - active_trips[zone][0] > WINDOW_SECONDS:
            active_trips[zone].popleft()

        demand = len(active_trips[zone])
        s = supply.get(zone, 1)
        multiplier = max(1.0, demand / max(s, 1) * 0.8)
        multiplier = min(3.5, multiplier)
        current_surge[zone] = round(multiplier, 2)

        update = SurgeUpdate(zone_id=zone, multiplier=multiplier)
        await nc.publish(f"surge.zone.{zone}", update.model_dump_json().encode())
        surge_multiplier_gauge.labels(zone=zone).set(multiplier)

    log.info("surge_computed", zones=current_surge, service="surge")

async def surge_loop():
    while running:
        await asyncio.sleep(30)
        await compute_surge()

async def kafka_consume_loop():
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "surge-service",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["trip-events"])

    try:
        while running:
            msg = consumer.poll(0.0)
            if msg is None:
                await asyncio.sleep(0.01)
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    log.error("kafka_error", error=str(msg.error()), service="surge")
                await asyncio.sleep(0.01)
                continue
            try:
                event = TripEvent.model_validate_json(msg.value())
                if event.event_type == "TripStarted":
                    record_trip_event(event, "start")
            except Exception as e:
                log.error("event_error", error=str(e), service="surge")
            await asyncio.sleep(0)
    finally:
        consumer.close()

@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc, running
    nc = await nats.connect(settings.nats_url)

    asyncio.create_task(kafka_consume_loop())
    asyncio.create_task(surge_loop())

    log.info("surge_service_started", service="surge")
    yield

    running = False
    await nc.drain()

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/surge")
async def get_surge():
    return current_surge

@app.get("/health")
async def health():
    return {"status": "ok"}
