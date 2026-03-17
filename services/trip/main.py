"""
Trip Service — owns the trip state machine.

Design decisions:
1. Kafka partitioned by trip_id ensures all events for a trip arrive in order.
2. Independent consumer group 'trip-service' — not affected by other consumers' lag.
3. In-memory state: intentionally no database. On restart, replays Kafka topic from
   earliest offset to rebuild state. This demonstrates Kafka as the source of truth.
4. Re-publishes enriched events: adds computed fields (fare_cents on completion) before
   republishing, so downstream consumers get enriched data.
"""
import asyncio
import json
import sys
import random
import structlog
from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager
from confluent_kafka import Consumer, Producer, KafkaError
from prometheus_client import Gauge, Counter, make_asgi_app

sys.path.insert(0, '/app')
from common.config import settings
from common.events import TripEvent

log = structlog.get_logger()

trip_state_count = Gauge('trip_state_count', 'Count of trips by state', ['state'])
trips_processed_total = Counter('trips_processed_total', 'Total trip events processed')

# State machine
VALID_TRANSITIONS = {
    "REQUESTED": ["MATCHED", "CANCELLED"],
    "MATCHED": ["ACTIVE", "CANCELLED"],
    "ACTIVE": ["COMPLETED", "CANCELLED"],
}

EVENT_TO_STATE = {
    "TripRequested": "REQUESTED",
    "TripMatched": "MATCHED",
    "TripStarted": "ACTIVE",
    "TripCompleted": "COMPLETED",
    "TripCancelled": "CANCELLED",
}

# In-memory trip store
trips: dict[str, dict] = {}
running = True

consumer = None
producer = None

def process_event(event: TripEvent):
    trip_id = event.trip_id
    new_state = EVENT_TO_STATE.get(event.event_type)
    if not new_state:
        return

    current = trips.get(trip_id, {}).get("state")

    # Validate transition
    if current is not None:
        valid = VALID_TRANSITIONS.get(current, [])
        if new_state not in valid:
            log.warning("invalid_transition", trip_id=trip_id, from_state=current, to_state=new_state, service="trip")
            return

    # Update state counts
    if current:
        trip_state_count.labels(state=current).dec()
    trip_state_count.labels(state=new_state).inc()

    # Enrich event
    enriched = event.model_copy()
    if event.event_type == "TripCompleted":
        enriched = event.model_copy(update={"fare_cents": random.randint(800, 3500)})

    trips[trip_id] = {
        "state": new_state,
        "trip_id": trip_id,
        "rider_id": event.rider_id,
        "driver_id": event.driver_id,
        "pickup_lat": event.pickup_lat,
        "pickup_lng": event.pickup_lng,
        "fare_cents": enriched.fare_cents,
        "zone_id": event.zone_id,
        "last_event": event.event_type,
    }

    # Re-publish enriched event
    producer.produce(
        "trip-events",
        key=trip_id.encode(),
        value=enriched.model_dump_json().encode()
    )

    trips_processed_total.inc()
    log.info("trip_state_changed", trip_id=trip_id, state=new_state, event=event.event_type, service="trip")

async def consume_loop():
    global running
    while running:
        msg = consumer.poll(0.0)
        if msg is None:
            await asyncio.sleep(0.01)
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                log.error("kafka_error", error=str(msg.error()), service="trip")
            await asyncio.sleep(0.01)
            continue
        try:
            event = TripEvent.model_validate_json(msg.value())
            process_event(event)
        except Exception as e:
            log.error("event_processing_error", error=str(e), service="trip")
        await asyncio.sleep(0)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global consumer, producer, running
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "trip-service",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(["trip-events"])

    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})

    task = asyncio.create_task(consume_loop())
    log.info("trip_service_started", service="trip")
    yield

    running = False
    await asyncio.sleep(0.5)
    task.cancel()
    consumer.close()
    producer.flush()

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/trips/{trip_id}")
async def get_trip(trip_id: str):
    trip = trips.get(trip_id)
    if not trip:
        raise HTTPException(status_code=404, detail="Trip not found")
    return trip

@app.get("/status")
async def status():
    counts: dict[str, int] = {}
    for t in trips.values():
        state = t["state"]
        counts[state] = counts.get(state, 0) + 1
    return {"total_trips": len(trips), "by_state": counts}

@app.get("/health")
async def health():
    return {"status": "ok"}
