"""
Gateway Service — simulates WebSocket gateway, demonstrates NATS fan-out.

NATS fan-out: the same location.driver.* messages that go to Matching Service
also arrive here. Both subscribers get their own copy — this is the fan-out pattern.
In a real system, this would relay driver positions to the rider's mobile app
via WebSocket. Here we just log and maintain a recent event buffer.
"""
import asyncio
import json
import sys
from collections import deque
import structlog
import nats
from fastapi import FastAPI
from contextlib import asynccontextmanager
from prometheus_client import Counter, make_asgi_app

sys.path.insert(0, '/app')
from common.config import settings

log = structlog.get_logger()

gateway_events_total = Counter('gateway_events_total', 'Total events received', ['subject_prefix'])

# Ring buffer of last 50 events
recent_events: deque = deque(maxlen=50)
nc = None

async def handle_surge(msg):
    data = json.loads(msg.data)
    event = {"type": "surge", "subject": msg.subject, "data": data}
    recent_events.append(event)
    gateway_events_total.labels(subject_prefix="surge").inc()
    log.info("surge_update_received", zone=data.get("zone_id"), multiplier=data.get("multiplier"), service="gateway")

async def handle_location(msg):
    data = json.loads(msg.data)
    event = {"type": "location", "subject": msg.subject, "data": data}
    recent_events.append(event)
    gateway_events_total.labels(subject_prefix="location").inc()
    # Only log occasionally to avoid spam
    if len(recent_events) % 20 == 0:
        log.info("location_update", driver_id=data.get("driver_id"), service="gateway")

@asynccontextmanager
async def lifespan(app: FastAPI):
    global nc
    nc = await nats.connect(settings.nats_url)
    await nc.subscribe("surge.zone.*", cb=handle_surge)
    await nc.subscribe("location.driver.*", cb=handle_location)
    log.info("gateway_subscribed", service="gateway")
    yield
    await nc.drain()

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/status")
async def status():
    return {"recent_events": list(recent_events)[-50:]}

@app.get("/health")
async def health():
    return {"status": "ok"}
