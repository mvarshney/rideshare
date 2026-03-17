"""
Notification Service — Kafka consumer that dispatches push/SMS notifications via RabbitMQ.

Design: Independent consumer group ensures notification delivery is not coupled to
payment processing speed. Each consumer group has its own Kafka offset.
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
from common.events import TripEvent, NotificationTask

log = structlog.get_logger()

notifications_enqueued = Counter('notifications_enqueued_total', 'Notifications enqueued', ['channel'])
notifications_sent = Counter('notifications_sent_total', 'Notifications sent', ['channel'])

running = True
rmq_connection = None
rmq_channel = None

NOTIFICATION_MESSAGES = {
    "TripMatched": {
        "rider": "Driver found! ETA {eta} min",
        "driver": "New trip request — pick up rider",
    },
    "TripStarted": {
        "rider": "Your driver has arrived",
    },
    "TripCompleted": {
        "rider": "Trip complete! ${amount} charged",
    },
    "TripCancelled": {
        "rider": "Trip cancelled",
        "driver": "Trip cancelled by rider",
    },
}

async def enqueue_notification(task: NotificationTask):
    routing_key = f"notifications.{task.channel}"
    await rmq_channel.default_exchange.publish(
        aio_pika.Message(body=task.model_dump_json().encode(), delivery_mode=aio_pika.DeliveryMode.PERSISTENT),
        routing_key=routing_key,
    )
    notifications_enqueued.labels(channel=task.channel).inc()

async def process_notification(message: aio_pika.IncomingMessage):
    async with message.process():
        task = NotificationTask.model_validate_json(message.body)
        notifications_sent.labels(channel=task.channel).inc()
        log.info("notification_sent", channel=task.channel, rider_id=task.rider_id, message=task.message, service="notification")

async def handle_event(event: TripEvent):
    messages = NOTIFICATION_MESSAGES.get(event.event_type, {})
    channel = random.choice(["push", "sms"])

    if "rider" in messages:
        msg = messages["rider"]
        if "{eta}" in msg:
            msg = msg.format(eta=event.metadata.get("eta_seconds", 5) // 60 + 1)
        elif "{amount}" in msg:
            msg = msg.format(amount=f"{(event.fare_cents or 0) / 100:.2f}")

        await enqueue_notification(NotificationTask(
            trip_id=event.trip_id,
            rider_id=event.rider_id,
            driver_id=event.driver_id,
            channel=channel,
            message=msg,
        ))

    if "driver" in messages and event.driver_id:
        await enqueue_notification(NotificationTask(
            trip_id=event.trip_id,
            rider_id=event.rider_id,
            driver_id=event.driver_id,
            channel=channel,
            message=messages["driver"],
        ))

async def kafka_consume_loop():
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap,
        "group.id": "notification-service",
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
                    log.error("kafka_error", error=str(msg.error()), service="notification")
                await asyncio.sleep(0.01)
                continue
            try:
                event = TripEvent.model_validate_json(msg.value())
                await handle_event(event)
            except Exception as e:
                log.error("event_error", error=str(e), service="notification")
            await asyncio.sleep(0)
    finally:
        consumer.close()

@asynccontextmanager
async def lifespan(app: FastAPI):
    global rmq_connection, rmq_channel, running

    rmq_connection = await aio_pika.connect_robust(settings.rabbitmq_url)
    rmq_channel = await rmq_connection.channel()

    # Start workers for push and sms queues
    push_queue = await rmq_channel.get_queue("notifications.push")
    sms_queue = await rmq_channel.get_queue("notifications.sms")
    await push_queue.consume(process_notification)
    await sms_queue.consume(process_notification)

    kafka_task = asyncio.create_task(kafka_consume_loop())
    log.info("notification_service_started", service="notification")
    yield

    running = False
    kafka_task.cancel()
    await rmq_connection.close()

app = FastAPI(lifespan=lifespan)
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)

@app.get("/status")
async def status():
    return {"service": "notification", "running": running}

@app.get("/health")
async def health():
    return {"status": "ok"}
