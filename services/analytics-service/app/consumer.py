import asyncio
import json
import os
import uuid
from datetime import datetime

import aio_pika
import clickhouse_connect

RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://admin:admin@rabbitmq:5672/")
EXCHANGE_NAME = "booking.events"
CH_HOST = os.getenv("CH_HOST", "clickhouse")
CH_PORT = int(os.getenv("CH_PORT", "8123"))
CH_USER = os.getenv("CH_USER", "admin")
CH_PASSWORD = os.getenv("CH_PASSWORD", "admin")
CH_DB = os.getenv("CH_DB", "booking_analytics")


def get_ch_client():
    return clickhouse_connect.get_client(
        host=CH_HOST,
        port=CH_PORT,
        username=CH_USER,
        password=CH_PASSWORD,
        database=CH_DB,
    )


def insert_resource_sync(payload: dict) -> None:
    client = get_ch_client()
    client.insert(
        "dim_resources",
        [(
            payload["resource_id"],
            payload["name"],
            payload["resource_type"],
            payload["location"],
            int(payload["capacity"]),
            datetime.utcnow(),
        )],
        column_names=["resource_id", "name", "resource_type", "location", "capacity", "updated_at"],
    )


def insert_booking_event_sync(payload: dict) -> None:
    client = get_ch_client()
    client.insert(
        "booking_events",
        [(
            uuid.UUID(payload["event_id"]),
            payload["booking_id"],
            payload["user_id"],
            payload["resource_id"],
            payload["resource_type"],
            payload["event_type"],
            datetime.strptime(payload["slot_start"], "%Y-%m-%d %H:%M:%S"),
            datetime.strptime(payload["slot_end"], "%Y-%m-%d %H:%M:%S"),
            int(payload["duration_minutes"]),
            datetime.strptime(payload["event_time"], "%Y-%m-%d %H:%M:%S"),
            payload.get("reason", ""),
        )],
        column_names=[
            "event_id", "booking_id", "user_id", "resource_id", "resource_type",
            "event_type", "slot_start", "slot_end", "duration_minutes", "event_time", "reason",
        ],
    )


async def run_consumer() -> None:
    while True:
        try:
            connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await connection.channel()
            await channel.set_qos(prefetch_count=20)

            exchange = await channel.declare_exchange(EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC, durable=True)
            queue = await channel.declare_queue("analytics.events", durable=True)
            await queue.bind(exchange, routing_key="booking.#")
            await queue.bind(exchange, routing_key="resource.#")

            print("[ANALYTICS-CONSUMER] Подключён к RabbitMQ, перенос событий в ClickHouse активен.")

            async with queue.iterator() as queue_iter:
                async for message in queue_iter:
                    async with message.process():
                        data = json.loads(message.body.decode("utf-8"))
                        if message.routing_key.startswith("resource."):
                            await asyncio.to_thread(insert_resource_sync, data)
                        else:
                            await asyncio.to_thread(insert_booking_event_sync, data)
        except asyncio.CancelledError:
            break
        except Exception as exc:
            print(f"[ANALYTICS-CONSUMER] Ошибка соединения, повтор через 3с: {exc}")
            await asyncio.sleep(3)
