# Rideshare Messaging — Learning Project

A runnable microservices system demonstrating three messaging patterns (NATS, Kafka, RabbitMQ) in a realistic ride-sharing context. The goal is to **observe** messages flowing between services, not to build production code.

---

## Architecture

```
                        ┌─────────────────────────────────────────────────────┐
                        │                    NATS Core                        │
                        │   location.driver.*   surge.zone.*   presence.*     │
                        └──────┬──────────────────────┬───────────────────────┘
                               │ publish               │ publish
                    ┌──────────▼──────┐      ┌─────────▼────────┐
  POST /ping ──────►│ Location Service│      │  Surge Service    │◄── Kafka trip-events
                    └──────────┬──────┘      └─────────┬────────┘
                               │ NATS fan-out           │ NATS publish
                    ┌──────────▼──────┐      ┌─────────▼────────┐
  POST /match ─────►│Matching Service │      │ Gateway Service   │
                    │ (geo-index)     │      │ (WebSocket sim)   │
                    └──────────┬──────┘      └──────────────────┘
                               │ Kafka: TripMatched
                               ▼
                    ┌──────────────────────────────────────────────┐
                    │              Kafka: trip-events               │
                    │         (6 partitions, key=trip_id)           │
                    └───────────┬──────────┬──────────┬────────────┘
                                │          │          │
                    ┌───────────▼──┐  ┌────▼──────┐  ┌▼──────────────┐
                    │ Trip Service │  │ Payment   │  │ Notification  │
                    │ (state mach.)│  │ Service   │  │ Service       │
                    └──────────────┘  └────┬──────┘  └──────┬────────┘
                                           │                 │
                    ┌──────────────────────▼─────────────────▼────────┐
                    │                   RabbitMQ                       │
                    │  payment.charge  payment.charge.dlq              │
                    │  notifications.push  notifications.sms           │
                    └──────────────────────────────────────────────────┘

  Simulator ──► POST /ping (location) + POST /match + Kafka TripStarted/TripCompleted
```

### Why three messaging systems?

| System   | Used for                          | Key property                         |
|----------|-----------------------------------|--------------------------------------|
| NATS     | Driver location, surge push       | Sub-ms fan-out, lossy-ok, no persist |
| Kafka    | Trip state transitions            | Durable log, ordered per trip_id     |
| RabbitMQ | Payment & notification tasks      | Competing consumers, DLQ retry       |

---

## Quick Start

```bash
git clone <repo-url>
cd rideshare
docker compose up --build
# Wait ~60 seconds for everything to start
```

Then open:
- http://localhost:8080  — Kafka UI (topic browser, consumer group lag)
- http://localhost:15672 — RabbitMQ Management (admin/admin)
- http://localhost:3000  — Grafana (anonymous admin, Rideshare dashboard)
- http://localhost:9090  — Prometheus

Service status endpoints:
- http://localhost:8001/status — Location Service (active drivers)
- http://localhost:8002/status — Matching Service (available drivers)
- http://localhost:8003/status — Trip Service (trip counts by state)
- http://localhost:8005/surge  — Surge Service (multipliers per zone)
- http://localhost:8007/status — Gateway Service (recent events)

---

## What to Observe

### Kafka (Kafka UI → http://localhost:8080)
1. Open **Topics → trip-events**
2. Watch messages appear every ~10 seconds as the Simulator requests rides
3. Click a message — note the key is the `trip_id` (ensures partition affinity)
4. Go to **Consumer Groups** — see `trip-service`, `payment-service`, `notification-service`, `surge-service` each with independent offsets

### RabbitMQ (http://localhost:15672, admin/admin)
1. Open **Queues** — watch `payment.charge` receive messages and drain
2. Watch `payment.charge.dlq` accumulate ~10% of payment failures
3. The `notifications.push` and `notifications.sms` queues handle 50/50 split of notifications

### Grafana (http://localhost:3000)
1. Open the **Rideshare Messaging** dashboard
2. Watch trip state counts flow: MATCHED → ACTIVE → COMPLETED
3. Observe surge multipliers per zone updating every 30 seconds
4. Watch payment success vs failure rates

### NATS (http://localhost:8222)
- `/varz` — connection stats
- `/subsz` — active subscriptions (you'll see both matching-service and gateway subscribed to `location.driver.*`)

---

## Failure Mode Experiments

### 1. Stop the payment worker — watch queue accumulate, then drain
```bash
docker compose stop payment
# Open RabbitMQ UI → payment.charge queue depth will grow
# Wait 30-60 seconds, watching the queue depth climb
docker compose start payment
# Watch the queue drain as the worker catches up
```

### 2. Stop NATS — matching service geo-index goes stale
```bash
docker compose stop nats
# Matching service loses all location updates
# POST /match requests will use stale driver positions
# Watch match quality degrade (drivers "stuck" at last known position)
docker compose start nats
# Location updates resume; geo-index rebuilds within 4 seconds
```

### 3. Replay Kafka events — reset consumer group offset
```bash
# Reset notification-service to replay all events from the beginning
docker compose stop notification
docker compose exec kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --group notification-service \
  --reset-offsets --to-earliest \
  --topic trip-events --execute
docker compose start notification
# Watch duplicate notifications being dispatched
# Check RabbitMQ notifications.push/sms queue depths spike
```

### 4. Observe consumer group independence
```bash
# Stop surge-service (it runs on 30s intervals and naturally lags)
docker compose stop surge
# Payment and notification services continue unaffected
# Kafka consumer group lag for surge-service grows in Kafka UI
docker compose start surge
# surge-service replays missed events and catches up
```

---

## Key Design Decisions

1. **NATS for location, not Kafka** — One missed GPS ping is irrelevant; the next arrives in 4 seconds. NATS gives sub-ms fan-out without Kafka's persistence overhead. NATS Core (at-most-once) is intentional.

2. **Kafka partitioned by trip_id** — All events for a trip must arrive in order. `trip_id` as the message key guarantees all transitions for a trip land on the same partition, preserving order for the Trip Service state machine.

3. **Independent consumer groups** — `payment-service`, `notification-service`, and `surge-service` each have their own Kafka offset. The surge service falling behind doesn't create backpressure on payment processing.

4. **RabbitMQ for payment tasks** — Once Payment Service decides to charge, it delegates to a worker via RabbitMQ. This gives competing consumers (scale workers independently), native DLQ retry, and backpressure.

5. **Idempotency key on payments** — RabbitMQ delivers at-least-once. The payment worker checks an in-memory set of processed `idempotency_key` values before charging. A redelivered message is a no-op.

6. **No database** — all state is in-memory. The Trip Service can replay the Kafka topic on startup to rebuild state. This makes Kafka the source of truth.

---

## Resource Usage

Approximate RAM at steady state:
- kafka: ~512 MB
- Each Python service: ~50-100 MB (limit: 128 MB)
- RabbitMQ: ~150 MB
- Grafana + Prometheus: ~256 MB each
- Total: ~2.5 GB

---

## Stopping

```bash
docker compose down           # stop and remove containers
docker compose down -v        # also remove volumes (resets Kafka data)
```
