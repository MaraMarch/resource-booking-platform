import asyncio
import json
import os
import uuid
from datetime import datetime, timezone

import aio_pika
from motor.motor_asyncio import AsyncIOMotorClient

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0")
MONGO_DB = os.getenv("MONGO_DB", "booking_db")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://admin:admin@rabbitmq:5672/")
EXCHANGE_NAME = "booking.events"
CHECK_INTERVAL_SEC = int(os.getenv("CHECK_INTERVAL_SEC", "5"))


def build_slot_dt(date_str: str, hour: int) -> str:
    return f"{date_str} {hour:02d}:00:00"


async def expire_overdue_bookings(mongo_client: AsyncIOMotorClient, db, exchange: aio_pika.abc.AbstractExchange) -> None:
    while True:
        try:
            now = datetime.now(timezone.utc)
            cursor = db.bookings.find(
                {"status": "pending", "confirm_deadline": {"$ne": None, "$lt": now}},
                {"_id": 0},
            )
            overdue = [b async for b in cursor]

            for booking in overdue:
                booking_id = booking["booking_id"]
                async with await mongo_client.start_session() as session:
                    async with session.start_transaction():
                        res = await db.bookings.update_one(
                            {"booking_id": booking_id, "status": "pending"},
                            {
                                "$set": {"status": "expired", "updated_at": now},
                                "$push": {
                                    "history": {
                                        "status": "expired",
                                        "changed_at": now,
                                        "comment": "Автоотмена по истечении срока подтверждения",
                                    }
                                },
                            },
                            session=session,
                        )
                        if res.modified_count == 1:
                            await db.slot_locks.delete_many({"booking_id": booking_id}, session=session)

                if res.modified_count == 1:
                    payload = {
                        "event_id": str(uuid.uuid4()),
                        "booking_id": booking_id,
                        "user_id": booking["user_id"],
                        "resource_id": booking["resource_id"],
                        "resource_type": booking["resource_type"],
                        "event_type": "expired",
                        "slot_start": build_slot_dt(booking["date"], booking["start_hour"]),
                        "slot_end": build_slot_dt(booking["date"], booking["end_hour"]),
                        "duration_minutes": (booking["end_hour"] - booking["start_hour"]) * 60,
                        "event_time": now.strftime("%Y-%m-%d %H:%M:%S"),
                        "reason": "Истёк срок подтверждения заявки",
                    }
                    await exchange.publish(
                        aio_pika.Message(
                            body=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                            content_type="application/json",
                            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                        ),
                        routing_key="booking.expired",
                    )
                    print(f"[SCHEDULE-WORKER] Просрочена заявка {booking_id} -> слоты освобождены")
        except Exception as exc:
            print(f"[SCHEDULE-WORKER] Ошибка проверки тайм-аутов: {exc}")

        await asyncio.sleep(CHECK_INTERVAL_SEC)


async def listen_notifications(channel: aio_pika.abc.AbstractChannel, exchange: aio_pika.abc.AbstractExchange) -> None:
    queue = await channel.declare_queue("schedule.notifications", durable=True)
    await queue.bind(exchange, routing_key="booking.*")
    print("[SCHEDULE-WORKER] Ожидание уведомлений по событиям booking.* ...")

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            async with message.process():
                data = json.loads(message.body.decode("utf-8"))
                print(
                    f"[NOTIFICATION] user={data.get('user_id')} | "
                    f"event={data.get('event_type')} | "
                    f"booking={data.get('booking_id')} | "
                    f"resource={data.get('resource_id')}"
                )


async def main() -> None:
    mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = mongo_client[MONGO_DB]

    rmq_connection = None
    for attempt in range(15):
        try:
            rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            break
        except Exception as exc:
            print(f"[SCHEDULE-WORKER] Жду RabbitMQ ({attempt + 1}/15): {exc}")
            await asyncio.sleep(2)

    if rmq_connection is None:
        raise RuntimeError("Не удалось подключиться к RabbitMQ")

    channel = await rmq_connection.channel()
    await channel.set_qos(prefetch_count=10)
    exchange = await channel.declare_exchange(EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC, durable=True)

    await asyncio.gather(
        expire_overdue_bookings(mongo_client, db, exchange),
        listen_notifications(channel, exchange),
    )


if __name__ == "__main__":
    asyncio.run(main())
