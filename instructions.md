# Rideshare Messaging Learning Project — Claude Code Instructions

## Purpose

This is a **learning project** to explore message queue patterns in a realistic microservices
system. The goal is not production-grade code, but a runnable system where you can observe
messages flowing between services, see dashboards, and experiment with failure modes.

Deploy target: **Docker Compose** (primary), with optional k3s/Kubernetes manifests as a
stretch goal. Everything should run on a single machine with ~8GB RAM.

---

## What We Are Building

A simplified ride-sharing backend with these services:

1. **Location Service** — ingests simulated driver GPS pings
2. **Matching Service** — matches rider requests to nearest available driver
3. **Trip Service** — owns the trip state machine (requested → matched → active → completed)
4. **Payment Service** — charges rider when trip completes (simulated, no real payment)
5. **Surge Service** — computes demand/supply ratio per geo zone every 30s
6. **Notification Service** — dispatches push/SMS alerts (simulated, just logs)
7. **Gateway Service** — simulates WebSocket connections, shows real-time state
8. **Simulator** — generates synthetic load: drivers moving, riders requesting trips

There is NO frontend to build. Observability comes from:
- **Kafka UI** (Provectus) — topic browser, consumer group lag
- **RabbitMQ Management UI** — queue depths, message rates
- **NATS Surveyor or nats-top** — subject activity
- **Grafana + Prometheus** — service metrics, end-to-end latency dashboards
- **Simple status API** on each service (GET /status returns current state counts)

---

## Messaging Architecture

This is the core of the learning. Three messaging systems are used deliberately,
each chosen for different properties. **Do not consolidate them** — the point is
to see all three in action.

### 1. NATS — for real-time, lossy-ok, sub-millisecond messaging

Used for:
- Driver location fan-out: `location.driver.{driver_id}` — Location Service publishes,
  Matching Service subscribes to maintain its in-memory geo-index
- Surge price push: `surge.zone.{zone_id}` — Surge Service publishes updated multipliers,
  Gateway subscribes and "pushes" to connected rider clients (simulated)
- Driver online/offline presence: `presence.driver.{driver_id}`

Key properties to demonstrate:
- **No persistence** — if Matching Service is down, location messages are lost (this is fine;
  the next ping arrives in 4 seconds)
- **Fan-out** — multiple subscribers on the same subject each get their own copy
- Use NATS Core (not JetStream) for the location feed to demonstrate at-most-once semantics

### 2. Kafka — for the durable event log

Used for:
- `trip-events` topic — all trip state transitions published here, partitioned by `trip_id`
  - Events: `TripRequested`, `TripMatched`, `TripStarted`, `TripCompleted`, `TripCancelled`
- Multiple independent consumer groups:
  - `payment-service` consumer group — reads `TripCompleted`, enqueues charge task
  - `notification-service` consumer group — reads all events, decides what to notify
  - `surge-service` consumer group — reads `TripStarted`/`TripCompleted` for supply metrics

Key properties to demonstrate:
- **Consumer group independence** — payment-service and notification-service each have their
  own offset; one falling behind does not affect the other
- **Replay** — demonstrate by resetting a consumer group offset and watching it reprocess
- **Partition ordering** — all events for a trip_id land on the same partition, preserving order
- Use 6 partitions for `trip-events`

Kafka setup:
- Use **KRaft mode** (no ZooKeeper) — Kafka 3.7+
- Single broker is fine for local learning
- Retention: 1 hour (keep it small for local dev)

### 3. RabbitMQ — for task queues

Used for:
- `payment.charge` queue — Payment Service enqueues a charge task when it sees TripCompleted
  from Kafka; Payment Worker consumes, calls simulated payment API, retries on failure
- `notifications.push` queue — push notification tasks
- `notifications.sms` queue — SMS tasks (separate queues so push and SMS workers scale
  independently)

Key properties to demonstrate:
- **Competing consumers** — run 2 Payment Worker instances, observe work distributed between them
- **Dead letter queue** — configure `payment.charge.dlq`; simulate failures by making 10% of
  charges fail 3 times; watch them land in DLQ
- **Message TTL + retry** — use per-message TTL with dead-letter re-queue for backoff retry
- Use the **RabbitMQ Management Plugin** (already included in the official image)

---

## Service Specifications

### Language & Framework
Use **Python** for all services. Use these libraries:
- `nats-py` for NATS
- `confluent-kafka` for Kafka
- `aio-pika` for RabbitMQ (async AMQP)
- `fastapi` + `uvicorn` for HTTP status endpoints on each service
- `prometheus-client` for metrics
- `structlog` for structured JSON logging

### Service: Location Service
- HTTP endpoint: `POST /ping` — accepts `{driver_id, lat, lng, timestamp}`
- Publishes to NATS subject `location.driver.{driver_id}`
- Also maintains a simple in-memory dict of last-known positions
- The **Simulator** will call this endpoint at 4-second intervals per driver
- Metrics: `location_pings_total` counter, `active_drivers` gauge

### Service: Matching Service
- Subscribes to NATS `location.driver.*` (wildcard) — updates in-memory geo-index
- Subscribes to NATS `presence.driver.*` — tracks which drivers are available
- HTTP endpoint: `POST /match` — accepts `{rider_id, pickup_lat, pickup_lng}`
  - Finds nearest available driver using simple Haversine distance
  - Returns `{driver_id, eta_seconds}`
  - Publishes `TripMatched` event to Kafka `trip-events` topic
- Metrics: `match_requests_total`, `match_latency_seconds` histogram, `available_drivers` gauge

### Service: Trip Service
- Consumes Kafka `trip-events` topic (consumer group: `trip-service`)
- Maintains trip state in an in-memory dict (keyed by trip_id) — this is intentionally simple,
  no database needed
- Enforces state machine transitions — rejects invalid transitions and logs them
- Re-publishes enriched events back to Kafka when state transitions occur
- HTTP endpoint: `GET /trips/{trip_id}` — returns current state
- HTTP endpoint: `GET /status` — returns counts by state
- State machine:
  ```
  REQUESTED → MATCHED → ACTIVE → COMPLETED
                      ↘ CANCELLED
  ```

### Service: Payment Service
- Consumes Kafka `trip-events` (consumer group: `payment-service`)
- On `TripCompleted` event: enqueues a charge task to RabbitMQ `payment.charge` queue
  ```json
  {
    "trip_id": "...",
    "rider_id": "...",
    "amount_cents": 1250,
    "idempotency_key": "charge-{trip_id}"
  }
  ```
- Payment Worker (separate process in same container, or sidecar):
  - Consumes from `payment.charge`
  - Simulates charge: 85% success, 10% retriable failure, 5% permanent failure
  - On retriable failure: republish with incremented `attempt` count (max 3), then DLQ
  - On success: logs `CHARGED trip_id={} amount={}` with structured logging
  - **Idempotency check**: keep a set of processed `idempotency_key` values in memory;
    skip if already processed (demonstrates at-least-once + idempotent consumer pattern)
- Metrics: `charges_attempted_total`, `charges_succeeded_total`, `charges_failed_total`,
  `charges_in_dlq_total`

### Service: Surge Service
- Consumes Kafka `trip-events` (consumer group: `surge-service`)
- Maintains sliding window counts (last 5 minutes) of:
  - Active trips per zone (demand)
  - Available drivers per zone (supply, sourced from Matching Service via HTTP poll)
- Every 30 seconds: recomputes surge multiplier per zone using formula:
  `multiplier = max(1.0, demand / max(supply, 1) * 0.8)`
  Clamp to range [1.0, 3.5]
- Publishes surge update to NATS `surge.zone.{zone_id}`
- HTTP endpoint: `GET /surge` — returns current multipliers per zone
- Zones: define 4 simple geo zones covering the simulated city area

### Service: Notification Service
- Consumes Kafka `trip-events` (consumer group: `notification-service`)
- Decision logic — what to notify on each event:
  - `TripMatched` → notify rider "Driver found, ETA X min" + notify driver "New trip"
  - `TripStarted` → notify rider "Your driver has arrived"
  - `TripCompleted` → notify rider "Trip complete, $X charged"
  - `TripCancelled` → notify both parties
- Enqueues to RabbitMQ `notifications.push` or `notifications.sms` based on simulated
  user preference (50/50 split)
- Push Worker and SMS Worker: just log the notification with structured logging — no real
  delivery needed
- Metrics: `notifications_enqueued_total{channel=push|sms}`, `notifications_sent_total`

### Service: Gateway Service
- Simulates the WebSocket gateway that mobile apps connect to
- Subscribes to NATS `surge.zone.*` — logs surge updates as they arrive
- Subscribes to NATS `location.driver.*` — during an active trip, would relay driver
  position to rider (just log it for the learning project)
- HTTP endpoint: `GET /status` — returns recent event log (last 50 events)
- This service primarily demonstrates NATS fan-out: same messages that go to Matching
  Service also arrive here

### Service: Simulator
This is the most important service for making the system observable. It generates
realistic synthetic load so you can watch messages flow.

Simulation parameters (all configurable via environment variables):
- `NUM_DRIVERS` = 20 (default)
- `NUM_RIDERS` = 10 (default)
- `TRIP_DURATION_SECONDS` = 30 (simulated trips complete quickly for demo purposes)
- `REQUEST_RATE_PER_MINUTE` = 6 (one new ride request every 10 seconds)

What the simulator does:
1. On startup: registers N drivers with the Location Service (sets presence to available)
2. Every 4 seconds: sends GPS pings for all active drivers (random walk within bounding box)
3. Every 10 seconds: submits a new ride request via `POST /match` on Matching Service
4. After match: publishes `TripStarted` to Kafka after 5 seconds (simulating driver arrival)
5. After `TRIP_DURATION_SECONDS`: publishes `TripCompleted`
6. 5% chance of `TripCancelled` instead of completing

The simulator should print a clear summary every 30 seconds:
```
=== Simulator Status ===
Active drivers: 18/20
Trips in flight: 4
Trips completed (last 30s): 3
Trips cancelled (last 30s): 0
========================
```

---

## Infrastructure Components

All infrastructure via Docker Compose. Use official images.

### NATS
```yaml
nats:
  image: nats:2.10-alpine
  ports:
    - "4222:4222"   # client connections
    - "8222:8222"   # HTTP monitoring
  command: ["--http_port", "8222"]
```

### Kafka (KRaft mode, no ZooKeeper)
```yaml
kafka:
  image: confluentinc/cp-kafka:7.7.0
  environment:
    KAFKA_NODE_ID: 1
    KAFKA_PROCESS_ROLES: broker,controller
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
    KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
    KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
    KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    KAFKA_CLUSTER_ID: "MkU3OEVBNTcwNTJENDM2Qk"
    KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"
  ports:
    - "9092:9092"
```

Add a `kafka-init` container that creates topics on startup:
```bash
kafka-topics.sh --create --topic trip-events \
  --partitions 6 --replication-factor 1 \
  --config retention.ms=3600000
```

### Kafka UI (Provectus)
```yaml
kafka-ui:
  image: provectuslabs/kafka-ui:latest
  ports:
    - "8080:8080"
  environment:
    KAFKA_CLUSTERS_0_NAME: local
    KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:9092
```

### RabbitMQ
```yaml
rabbitmq:
  image: rabbitmq:3.13-management
  ports:
    - "5672:5672"
    - "15672:15672"  # Management UI
  environment:
    RABBITMQ_DEFAULT_USER: admin
    RABBITMQ_DEFAULT_PASS: admin
```

Add a `rabbitmq-init` container (or use rabbitmq definitions file) that creates:
- Exchange: `rideshare` (topic exchange)
- Queues: `payment.charge`, `payment.charge.dlq`, `notifications.push`, `notifications.sms`
- Dead letter config on `payment.charge`: `x-dead-letter-exchange=rideshare`,
  `x-dead-letter-routing-key=payment.charge.dlq`

### Prometheus + Grafana
```yaml
prometheus:
  image: prom/prometheus:latest
  volumes:
    - ./monitoring/prometheus.yml:/etc/prometheus/prometheus.yml
  ports:
    - "9090:9090"

grafana:
  image: grafana/grafana:latest
  ports:
    - "3000:3000"
  environment:
    GF_AUTH_ANONYMOUS_ENABLED: "true"
    GF_AUTH_ANONYMOUS_ORG_ROLE: Admin
  volumes:
    - ./monitoring/grafana/dashboards:/etc/grafana/provisioning/dashboards
    - ./monitoring/grafana/datasources:/etc/grafana/provisioning/datasources
```

Provide a pre-built Grafana dashboard (JSON) with these panels:
- Trip state counts (gauge per state)
- Messages/sec on each Kafka topic
- RabbitMQ queue depth for payment.charge and DLQ
- Payment success/failure rate
- Notification dispatch rate by channel
- Surge multiplier per zone (time series)
- End-to-end trip latency (request → completed)

---

## Project Structure

```
rideshare-messaging/
├── docker-compose.yml
├── README.md                        ← setup and run instructions
├── services/
│   ├── common/                      ← shared Python utilities
│   │   ├── __init__.py
│   │   ├── events.py                ← Pydantic models for all Kafka events
│   │   └── config.py                ← env var config with defaults
│   ├── location/
│   │   ├── Dockerfile
│   │   ├── main.py
│   │   └── requirements.txt
│   ├── matching/
│   ├── trip/
│   ├── payment/
│   ├── surge/
│   ├── notification/
│   ├── gateway/
│   └── simulator/
├── monitoring/
│   ├── prometheus.yml
│   └── grafana/
│       ├── datasources/
│       │   └── prometheus.yml
│       └── dashboards/
│           └── rideshare.json
└── infra/
    ├── kafka-init.sh
    └── rabbitmq-definitions.json
```

---

## Kafka Event Schema

Define these as Pydantic models in `services/common/events.py`.
Use JSON serialization (no Avro/Schema Registry — keep it simple).

```python
from pydantic import BaseModel
from typing import Literal, Optional
from datetime import datetime
import uuid

class TripEvent(BaseModel):
    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: Literal[
        "TripRequested", "TripMatched", "TripStarted",
        "TripCompleted", "TripCancelled"
    ]
    trip_id: str
    rider_id: str
    driver_id: Optional[str] = None
    pickup_lat: float
    pickup_lng: float
    dropoff_lat: Optional[float] = None
    dropoff_lng: Optional[float] = None
    fare_cents: Optional[int] = None
    zone_id: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    metadata: dict = {}
```

The Kafka message key should always be `trip_id` (as bytes) to ensure partition affinity.

---

## Key Design Decisions to Preserve and Comment

These are the decisions made during the design phase. Add a comment block in the relevant
service code explaining **why** the choice was made.

1. **NATS for location, not Kafka** — Location data is high-volume and lossy-ok. One missed
   GPS ping is irrelevant; the next arrives in 4 seconds. NATS gives sub-ms fan-out to the
   matching service's geo-index without the overhead of Kafka's persistence and offset tracking.

2. **Kafka partitioned by trip_id** — All events for a given trip must arrive in order at
   consumers. Partitioning by trip_id guarantees this. The Trip Service's state machine relies
   on seeing TripRequested before TripCompleted.

3. **Independent consumer groups** — Payment, Notification, and Surge services each have
   their own Kafka consumer group and offset. The surge service falling behind (it only
   processes every 30s) does not cause any backpressure on payment processing.

4. **RabbitMQ for payment tasks, not Kafka** — Once Payment Service decides to charge, it
   delegates to a worker via RabbitMQ. This gives: competing consumers (multiple payment
   workers), native retry with dead-letter queues, and backpressure (RabbitMQ will slow
   publishers if workers can't keep up). Kafka could work here but RabbitMQ's task queue
   ergonomics are better suited.

5. **Idempotency key on payment tasks** — RabbitMQ delivers at-least-once. The payment
   worker checks an in-memory set of processed idempotency_keys before charging, so a
   redelivered message is a no-op.

6. **Simulator publishes directly to Kafka for TripStarted/Completed** — In a real system,
   the driver app would signal these events via the gateway. For the learning project, the
   simulator publishes directly to keep the service count manageable.

---

## README Requirements

The README.md must include:

1. **Architecture diagram** (ASCII is fine) showing services and which messaging system
   connects them

2. **Quick start**:
   ```bash
   git clone ...
   cd rideshare-messaging
   docker compose up --build
   # Wait ~30 seconds for everything to start
   open http://localhost:8080   # Kafka UI
   open http://localhost:15672  # RabbitMQ (admin/admin)
   open http://localhost:3000   # Grafana
   ```

3. **What to observe** — a guided tour:
   - "Open Kafka UI → trip-events topic → watch messages appear every 10 seconds"
   - "Open RabbitMQ UI → payment.charge queue → watch messages arrive and drain"
   - "Open Grafana → Rideshare dashboard → watch trip states flow"
   - "Kill the payment worker: `docker compose stop payment` → watch payment.charge queue depth grow"
   - "Restart it: `docker compose start payment` → watch it drain"
   - "Reset a Kafka consumer group offset to replay events"

4. **Failure mode experiments** — step-by-step instructions for:
   - Stopping and restarting the payment worker (queue accumulates, then drains)
   - Stopping NATS (matching service geo-index goes stale; watch match quality degrade)
   - Resetting the notification-service consumer group offset (watch duplicate notifications)

---

## Implementation Notes

- **No database** — all state is in-memory. This is intentional for simplicity. If a service
  restarts, it loses state and rebuilds from Kafka (the Trip Service can replay the topic on
  startup). Document this in comments.

- **Health checks** — every service should have `GET /health` returning `{"status": "ok"}`.
  Docker Compose healthchecks should depend on these.

- **Graceful shutdown** — handle SIGTERM in every service: flush Kafka producer, commit
  Kafka consumer offset, drain in-flight NATS messages before exiting.

- **Logging** — use structlog with JSON output. Every log line should include `service`,
  `trip_id` (when relevant), and `timestamp`. This makes it easy to trace a single trip
  across all service logs: `docker compose logs | grep trip_id=abc123`

- **Keep services thin** — each service should be 150-300 lines of Python. No premature
  abstraction. This is a learning project; clarity beats cleverness.

- **Resource limits** — add memory limits in docker-compose.yml so the whole stack fits
  in ~6GB RAM:
  - kafka: 512m
  - Each Python service: 128m
  - Grafana/Prometheus: 256m each

---

## Stretch Goals (only if core is working)

1. **k3s manifests** — provide a `k8s/` directory with Kubernetes manifests for all services.
   Services should use ConfigMaps for config and Deployments with 2 replicas for workers.

2. **NATS JetStream** — add a second location subject `location.driver.durable.{driver_id}`
   using JetStream with a short retention window. Compare behavior when Matching Service
   restarts: without JetStream it gets no history; with JetStream it replays recent pings.

3. **Schema evolution demo** — add a `v2` TripEvent with an extra field `estimated_duration_seconds`.
   Show that consumers ignoring unknown fields continue working (forward compatibility).

4. **Backpressure demo** — add an artificial 2-second sleep to the payment worker and a
   script that floods 100 trip completions. Watch the RabbitMQ queue depth climb and the
   publisher slow down due to prefetch limits.
