"""
Simulator — generates synthetic load for the rideshare system.

Design: publishes TripStarted/TripCompleted directly to Kafka (bypassing the real driver flow)
to keep the service count manageable. In a real system, the driver app would signal these events.

Configurable via environment variables:
  NUM_DRIVERS, NUM_RIDERS, TRIP_DURATION_SECONDS, REQUEST_RATE_PER_MINUTE
"""
import asyncio
import json
import random
import sys
import time
import structlog
import httpx
from confluent_kafka import Producer
import uuid

sys.path.insert(0, '/app')
from common.config import settings
from common.events import TripEvent

log = structlog.get_logger()

# Bounding box for simulated city (NYC area)
LAT_MIN, LAT_MAX = 40.60, 40.85
LNG_MIN, LNG_MAX = -74.10, -73.70
LAT_MID = (LAT_MIN + LAT_MAX) / 2
LNG_MID = (LNG_MIN + LNG_MAX) / 2

def get_zone(lat, lng) -> str:
    ns = "N" if lat >= LAT_MID else "S"
    ew = "E" if lng >= LNG_MID else "W"
    return f"zone-{ns}{ew}"

def random_location():
    return random.uniform(LAT_MIN, LAT_MAX), random.uniform(LNG_MIN, LNG_MAX)

# State
drivers: dict[str, dict] = {}  # driver_id -> {lat, lng, available}
active_trips: dict[str, dict] = {}  # trip_id -> {rider_id, driver_id, start_time, ...}
stats = {"completed_last_30s": 0, "cancelled_last_30s": 0, "last_reset": time.time()}

producer = None

def kafka_produce(event: TripEvent):
    producer.produce(
        "trip-events",
        key=event.trip_id.encode(),
        value=event.model_dump_json().encode()
    )
    producer.poll(0)

async def init_drivers(client: httpx.AsyncClient):
    """Register drivers with presence service via NATS (via location service pings)."""
    for i in range(settings.num_drivers):
        driver_id = f"driver-{i:03d}"
        lat, lng = random_location()
        drivers[driver_id] = {"lat": lat, "lng": lng, "available": True}

        # Send initial ping
        try:
            await client.post("http://location:8000/ping", json={
                "driver_id": driver_id, "lat": lat, "lng": lng, "timestamp": ""
            })
        except Exception as e:
            log.warning("driver_init_failed", driver_id=driver_id, error=str(e))

    log.info("drivers_initialized", count=len(drivers), service="simulator")

async def gps_ping_loop(client: httpx.AsyncClient):
    """Send GPS pings every 4 seconds for all drivers."""
    while True:
        for driver_id, state in drivers.items():
            # Random walk
            state["lat"] += random.uniform(-0.002, 0.002)
            state["lng"] += random.uniform(-0.002, 0.002)
            # Clamp to bounding box
            state["lat"] = max(LAT_MIN, min(LAT_MAX, state["lat"]))
            state["lng"] = max(LNG_MIN, min(LNG_MAX, state["lng"]))

            try:
                await client.post("http://location:8000/ping", json={
                    "driver_id": driver_id,
                    "lat": state["lat"],
                    "lng": state["lng"],
                    "timestamp": "",
                })
            except Exception:
                pass

        await asyncio.sleep(4)

async def trip_request_loop(client: httpx.AsyncClient):
    """Submit a new ride request every 10 seconds."""
    rider_ids = [f"rider-{i:03d}" for i in range(settings.num_riders)]

    while True:
        rider_id = random.choice(rider_ids)
        pickup_lat, pickup_lng = random_location()

        try:
            resp = await client.post("http://matching:8000/match", json={
                "rider_id": rider_id,
                "pickup_lat": pickup_lat,
                "pickup_lng": pickup_lng,
            }, timeout=10.0)

            if resp.status_code == 200:
                data = resp.json()
                trip_id = data["trip_id"]
                driver_id = data["driver_id"]

                active_trips[trip_id] = {
                    "trip_id": trip_id,
                    "rider_id": rider_id,
                    "driver_id": driver_id,
                    "pickup_lat": pickup_lat,
                    "pickup_lng": pickup_lng,
                    "start_time": time.time(),
                    "state": "matched",
                }
                log.info("trip_requested", trip_id=trip_id, rider_id=rider_id, service="simulator")
            else:
                log.warning("match_failed", status=resp.status_code, service="simulator")
        except Exception as e:
            log.warning("trip_request_error", error=str(e), service="simulator")

        await asyncio.sleep(60 / settings.request_rate_per_minute)

async def trip_lifecycle_loop():
    """Advance trip states: TripStarted after 5s, TripCompleted/Cancelled after duration."""
    while True:
        now = time.time()
        to_remove = []

        for trip_id, trip in list(active_trips.items()):
            elapsed = now - trip["start_time"]
            zone_id = get_zone(trip["pickup_lat"], trip["pickup_lng"])

            if trip["state"] == "matched" and elapsed >= 5:
                # Publish TripStarted
                event = TripEvent(
                    event_type="TripStarted",
                    trip_id=trip_id,
                    rider_id=trip["rider_id"],
                    driver_id=trip["driver_id"],
                    pickup_lat=trip["pickup_lat"],
                    pickup_lng=trip["pickup_lng"],
                    zone_id=zone_id,
                )
                kafka_produce(event)
                trip["state"] = "active"
                log.info("trip_started", trip_id=trip_id, service="simulator")

            elif trip["state"] == "active" and elapsed >= 5 + settings.trip_duration_seconds:
                # 5% chance of cancellation
                if random.random() < 0.05:
                    event = TripEvent(
                        event_type="TripCancelled",
                        trip_id=trip_id,
                        rider_id=trip["rider_id"],
                        driver_id=trip["driver_id"],
                        pickup_lat=trip["pickup_lat"],
                        pickup_lng=trip["pickup_lng"],
                        zone_id=zone_id,
                    )
                    kafka_produce(event)
                    stats["cancelled_last_30s"] += 1
                    log.info("trip_cancelled", trip_id=trip_id, service="simulator")
                else:
                    dropoff_lat, dropoff_lng = random_location()
                    event = TripEvent(
                        event_type="TripCompleted",
                        trip_id=trip_id,
                        rider_id=trip["rider_id"],
                        driver_id=trip["driver_id"],
                        pickup_lat=trip["pickup_lat"],
                        pickup_lng=trip["pickup_lng"],
                        dropoff_lat=dropoff_lat,
                        dropoff_lng=dropoff_lng,
                        zone_id=zone_id,
                    )
                    kafka_produce(event)
                    stats["completed_last_30s"] += 1
                    log.info("trip_completed", trip_id=trip_id, service="simulator")

                # Make driver available again
                if trip["driver_id"] in drivers:
                    drivers[trip["driver_id"]]["available"] = True
                to_remove.append(trip_id)

        for trip_id in to_remove:
            del active_trips[trip_id]

        await asyncio.sleep(1)

async def status_print_loop():
    """Print status summary every 30 seconds."""
    while True:
        await asyncio.sleep(30)
        available = sum(1 for d in drivers.values() if d.get("available", True))
        print(f"\n=== Simulator Status ===")
        print(f"Active drivers: {available}/{settings.num_drivers}")
        print(f"Trips in flight: {len(active_trips)}")
        print(f"Trips completed (last 30s): {stats['completed_last_30s']}")
        print(f"Trips cancelled (last 30s): {stats['cancelled_last_30s']}")
        print(f"========================\n")
        stats["completed_last_30s"] = 0
        stats["cancelled_last_30s"] = 0

async def wait_for_services(client: httpx.AsyncClient):
    """Wait for required services to be healthy."""
    services = [
        ("http://location:8000/health", "location"),
        ("http://matching:8000/health", "matching"),
    ]
    for url, name in services:
        for attempt in range(30):
            try:
                resp = await client.get(url, timeout=5.0)
                if resp.status_code == 200:
                    log.info("service_ready", service_name=name)
                    break
            except Exception:
                pass
            log.info("waiting_for_service", service_name=name, attempt=attempt)
            await asyncio.sleep(3)

async def main():
    global producer
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})

    async with httpx.AsyncClient() as client:
        await wait_for_services(client)
        await init_drivers(client)

        await asyncio.gather(
            gps_ping_loop(client),
            trip_request_loop(client),
            trip_lifecycle_loop(),
            status_print_loop(),
        )

if __name__ == "__main__":
    asyncio.run(main())
