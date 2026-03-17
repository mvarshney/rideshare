"""
Payment Service — Kafka consumer + RabbitMQ task queue worker.

Design decisions:
1. RabbitMQ for payment tasks, not direct Kafka processing.
   Gives: competing consumers (scale workers independently), native retry/DLQ,
   backpressure (RabbitMQ slows publishers if workers can't keep up).
2. Idempotency key: RabbitMQ delivers at-least-once. We track processed
   idempotency_keys in-memory so redelivered messages are no-ops.
   Limitation: this set is process-local; in production use Redis.
3. DLQ: payment.charge has x-dead-letter-exchange configured. After max retries
   (3), we nack with requeue=False and the message lands in payment.charge.dlq.
"""
import asyncio
import json
import random
import sys
import structlog
import aio_pika
from fastapi import FastAPI
from contextlib import asynccontextmanager
from confluent_kafka import Consumer, KafkaError
from prometheus_client import Counter, make_asgi_app

sys.path.insert(0, '/app')
from common.config import settings
from common.events import TripEvent, ChargeTask

log = structlog.get_logger()

charges_attempted = Counter('charges_attempted_total', 'Total charge attempts')
charges_succeeded = Counter('charges_succeeded_total', 'Successful charges')
charges_failed = Counter('charges_failed_total', 'Failed charges')
charges_in_dlq = Counter('charges_in_dlq_total', 'Charges sent to DLQ')

# Idempotency: in-memory set of processed keys
processed_keys: set[str] = set()
running = True

rmq_connection = None
rmq_channel = None

async def enqueue_charge(task: ChargeTask):
    """Enqueue a charge task to RabbitMQ payment.charge queue."""
    global rmq_channel
    if rmq_channel is None:
        return
    await rmq_channel.default_exchange.publish(
        aio_pika.Message(
            body=task.model_dump_json().encode(),
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        ),
        routing_key="payment.charge",
    )

async def process_charge(message: aio_pika.IncomingMessage):
    """Payment worker: processes charge tasks from RabbitMQ."""
    async with message.process(requeue=False):
        try:
            task = ChargeTask.model_validate_json(message.body)
        except Exception as e:
            log.error("invalid_charge_task", error=str(e), service="payment")
            return

        # Idempotency check
        if task.idempotency_key in processed_keys:
            log.info("duplicate_charge_skipped", idempotency_key=task.idempotency_key, service="payment")
            return

        charges_attempted.inc()

        # Simulate: 85% success, 10% retriable failure, 5% permanent failure
        roll = random.random()
        if roll < 0.85:
            # Success
            processed_keys.add(task.idempotency_key)
            charges_succeeded.inc()
            log.info("CHARGED", trip_id=task.trip_id, amount=task.amount_cents, service="payment")
        elif roll < 0.95:
            # Retriable failure
            charges_failed.inc()
            if task.attempt < 3:
                # Re-enqueue with incremented attempt
                retry_task = task.model_copy(update={"attempt": task.attempt + 1})
                await enqueue_charge(retry_task)
                log.warning("charge_retry", trip_id=task.trip_id, attempt=retry_task.attempt, service="payment")
            else:
                # Max retries exceeded — nack to DLQ
                charges_in_dlq.inc()
                log.error("charge_to_dlq", trip_id=task.trip_id, service="payment")
                # aio-pika will nack since we're in process(requeue=False) context
                raise Exception("Max retries exceeded")
        else:
            # Permanent failure — go to DLQ immediately
            charges_in_dlq.inc()
            log.error("charge_permanent_failure", trip_id=task.trip_id, service="payment")
            raise Exception("Permanent payment failure")

async def kafka_consume_loop():
    """Consume TripCompleted events from Kafka and enqueue charge tasks."""
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "payment-service",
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
                    log.error("kafka_error", error=str(msg.error()), service="payment")
                await asyncio.sleep(0.01)
                continue
            try:
                event = TripEvent.model_validate_json(msg.value())
                if event.event_type == "TripCompleted":
                    task = ChargeTask(
                        trip_id=event.trip_id,
                        rider_id=event.rider_id,
                        amount_cents=event.fare_cents or 1250,
                        idempotency_key=f"charge-{event.trip_id}",
                    )
                    await enqueue_charge(task)
                    log.info("charge_enqueued", trip_id=event.trip_id, service="payment")
            except Exception as e:
                log.error("event_error", error=str(e), service="payment")
            await asyncio.sleep(0)
    finally:
        consumer.close()

@asynccontextmanager
async def lifespan(app: FastAPI):
    global rmq_connection, rmq_channel, running

    # Connect to RabbitMQ
    rmq_connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    rmq_channel = await rmq_connection.channel()
    await rmq_channel.set_qos(prefetch_count=10)

    # Start Kafka consumer
    kafka_task = asyncio.create_task(kafka_consume_loop())

    # Start RabbitMQ worker (payment worker)
    queue = await rmq_channel.get_queue("payment.charge")
    await queue.consume(process_charge)

    log.info("payment_service_started", service="payment")
    yield

    running = False
    kafka_task.cancel()
    await rmq_connection.close()

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/status")
async def status():
    return {
        "processed_payments": len(processed_keys),
    }

@app.get("/health")
async def health():
    return {"status": "ok"}
