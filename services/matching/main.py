"""
Matching Service — geo-index of available drivers, matches riders to nearest driver.

Design decisions:
1. NATS wildcard subscription for location updates: sub-ms latency, no persistence needed.
   If this service restarts, it rebuilds the geo-index within seconds as location pings arrive.
2. Kafka for TripMatched events: durable, ordered per trip_id, consumed by Trip Service.
3. Haversine distance: simple inline calculation, no external library needed.
"""
import asyncio
import json
import math
import sys
import structlog
import nats
from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager
from pydantic import BaseModel
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, Histogram, make_asgi_app
import uuid

sys.path.insert(0, '/app')
from common.config import settings
from common.events import TripEvent

log = structlog.get_logger()

match_requests_total = Counter('match_requests_total', 'Total match requests')
match_latency = Histogram('match_latency_seconds', 'Match request latency')
available_drivers_gauge = Gauge('available_drivers', 'Number of available drivers')

# In-memory geo-index: driver_id -> (lat, lng)
driver_locations: dict[str, tuple[float, float]] = {}
available_drivers: set[str] = set()

nc = None
producer = None

def haversine(lat1, lng1, lat2, lng2) -> float:
    """Calculate distance in km between two lat/lng points."""
    R = 6371
    dlat = math.radians(lat2 - lat1)
    dlng = math.radians(lng2 - lng1)
    a = math.sin(dlat/2)**2 + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlng/2)**2
    return R * 2 * math.asin(math.sqrt(a))

async def handle_location_update(msg):
    data = json.loads(msg.data)
    driver_id = data["driver_id"]
    driver_locations[driver_id] = (data["lat"], data["lng"])
    available_drivers.add(driver_id)
    available_drivers_gauge.set(len(available_drivers))

async def handle_presence(msg):
    data = json.loads(msg.data)
    driver_id = data["driver_id"]
    if data.get("status") == "offline":
        available_drivers.discard(driver_id)
    else:
        available_drivers.add(driver_id)
    available_drivers_gauge.set(len(available_drivers))

def get_zone(lat, lng) -> str:
    # Simple 4-zone grid for the simulated city (NYC area approx)
    lat_mid, lng_mid = 40.73, -73.98
    ns = "N" if lat >= lat_mid else "S"
    ew = "E" if lng >= lng_mid else "W"
    return f"zone-{ns}{ew}"

@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc, producer
    nc = await nats.connect(settings.nats_url)
    await nc.subscribe("location.driver.*", cb=handle_location_update)
    await nc.subscribe("presence.driver.*", cb=handle_presence)
    log.info("subscribed_to_nats", service="matching")

    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    yield

    await nc.drain()
    producer.flush()
    log.info("graceful_shutdown", service="matching")

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

class MatchRequest(BaseModel):
    rider_id: str
    pickup_lat: float
    pickup_lng: float

@app.post("/match")
async def match(req: MatchRequest):
    match_requests_total.inc()

    if not available_drivers:
        raise HTTPException(status_code=503, detail="No drivers available")

    # Find nearest driver using Haversine
    nearest_driver = None
    min_dist = float('inf')
    for driver_id in list(available_drivers):
        if driver_id not in driver_locations:
            continue
        lat, lng = driver_locations[driver_id]
        dist = haversine(req.pickup_lat, req.pickup_lng, lat, lng)
        if dist < min_dist:
            min_dist = dist
            nearest_driver = driver_id

    if not nearest_driver:
        raise HTTPException(status_code=503, detail="No drivers with known location")

    # Mark driver as unavailable
    available_drivers.discard(nearest_driver)
    available_drivers_gauge.set(len(available_drivers))

    trip_id = str(uuid.uuid4())
    zone_id = get_zone(req.pickup_lat, req.pickup_lng)
    eta_seconds = int(min_dist / 0.5 * 60)  # ~30 km/h in city

    event = TripEvent(
        event_type="TripMatched",
        trip_id=trip_id,
        rider_id=req.rider_id,
        driver_id=nearest_driver,
        pickup_lat=req.pickup_lat,
        pickup_lng=req.pickup_lng,
        zone_id=zone_id,
        metadata={"eta_seconds": eta_seconds, "distance_km": round(min_dist, 2)}
    )

    loop = asyncio.get_event_loop()
    await loop.run_in_executor(
        None,
        lambda: producer.produce(
            "trip-events",
            key=trip_id.encode(),
            value=event.model_dump_json().encode()
        )
    )

    log.info("trip_matched", trip_id=trip_id, driver_id=nearest_driver, rider_id=req.rider_id, service="matching")
    return {"trip_id": trip_id, "driver_id": nearest_driver, "eta_seconds": eta_seconds}

@app.get("/drivers")
async def get_drivers():
    return {"available": list(available_drivers), "total_known": len(driver_locations)}

@app.get("/status")
async def status():
    return {"available_drivers": len(available_drivers), "total_drivers": len(driver_locations)}

@app.get("/health")
async def health():
    return {"status": "ok"}
