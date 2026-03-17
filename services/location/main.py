"""
Location Service — ingests driver GPS pings and fan-out via NATS.

Design decision: NATS for location, not Kafka.
Location data is high-volume and lossy-ok. One missed GPS ping is irrelevant;
the next arrives in 4 seconds. NATS gives sub-ms fan-out to the matching
service's geo-index without Kafka's persistence overhead.
We use NATS Core (not JetStream) to demonstrate at-most-once semantics.
"""
import asyncio
import signal
import structlog
import nats
from fastapi import FastAPI
from contextlib import asynccontextmanager
from pydantic import BaseModel
from prometheus_client import Counter, Gauge, make_asgi_app

# Import common from the same /app directory
import sys
sys.path.insert(0, '/app')
from common.config import settings
from common.events import LocationPing

log = structlog.get_logger()

location_pings_total = Counter('location_pings_total', 'Total location pings received')
active_drivers = Gauge('active_drivers', 'Number of drivers that have sent a ping')

# In-memory last known positions
driver_positions: dict[str, dict] = {}
nc = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc
    nc = await nats.connect(settings.nats_url)
    log.info("connected_to_nats", url=settings.nats_url)
    yield
    await nc.drain()
    log.info("nats_drained")

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

class PingRequest(BaseModel):
    driver_id: str
    lat: float
    lng: float
    timestamp: str = ""

@app.post("/ping")
async def ping(req: PingRequest):
    ping = LocationPing(driver_id=req.driver_id, lat=req.lat, lng=req.lng)

    # Publish to NATS — fire and forget, at-most-once
    await nc.publish(
        f"location.driver.{req.driver_id}",
        ping.model_dump_json().encode()
    )

    driver_positions[req.driver_id] = {"lat": req.lat, "lng": req.lng}
    location_pings_total.inc()
    active_drivers.set(len(driver_positions))

    log.info("ping_received", driver_id=req.driver_id, lat=req.lat, lng=req.lng, service="location")
    return {"status": "ok"}

@app.get("/status")
async def status():
    return {"active_drivers": len(driver_positions), "positions": driver_positions}

@app.get("/health")
async def health():
    return {"status": "ok"}
