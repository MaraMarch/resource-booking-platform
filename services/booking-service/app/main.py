import asyncio
import json
import os
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Literal, Optional

import aio_pika
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, Field, model_validator
from pymongo.errors import BulkWriteError, CollectionInvalid, DuplicateKeyError, OperationFailure

MONGO_URI = os.getenv("MONGO_URI", "mongodb://mongo1:27017,mongo2:27017,mongo3:27017/?replicaSet=rs0")
MONGO_DB = os.getenv("MONGO_DB", "booking_db")
RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://admin:admin@rabbitmq:5672/")
EXCHANGE_NAME = "booking.events"

WORK_START_HOUR = 9
WORK_END_HOUR = 20  # последний слот 19:00-20:00 (end_hour=20)
PENDING_TTL_SECONDS = int(os.getenv("PENDING_TTL_SECONDS", "90"))


# --- Pydantic-схемы ---
class UserCreate(BaseModel):
    username: str = Field(..., min_length=2, max_length=32)
    full_name: str = Field(..., min_length=2, max_length=100)
    department: str = "Engineering"


class ResourceCreate(BaseModel):
    resource_id: Optional[str] = None
    name: str = Field(..., min_length=2, max_length=100)
    resource_type: Literal["room", "workspace", "equipment"]
    location: str = Field(..., min_length=2, max_length=100)
    capacity: int = Field(default=1, ge=1, le=200)
    description: str = ""


class BookingCreate(BaseModel):
    user_id: str
    resource_id: str
    date: str = Field(..., pattern=r"^\d{4}-\d{2}-\d{2}$", description="Дата YYYY-MM-DD")
    start_hour: int = Field(..., ge=WORK_START_HOUR, le=WORK_END_HOUR - 1)
    end_hour: int = Field(..., ge=WORK_START_HOUR + 1, le=WORK_END_HOUR)
    purpose: str = "Рабочая встреча"
    auto_confirm: bool = True

    @model_validator(mode="after")
    def validate_hours(self):
        if self.end_hour <= self.start_hour:
            raise ValueError("end_hour должен быть больше start_hour")
        return self


class BookingUpdate(BaseModel):
    date: Optional[str] = Field(default=None, pattern=r"^\d{4}-\d{2}-\d{2}$")
    start_hour: Optional[int] = Field(default=None, ge=WORK_START_HOUR, le=WORK_END_HOUR - 1)
    end_hour: Optional[int] = Field(default=None, ge=WORK_START_HOUR + 1, le=WORK_END_HOUR)
    purpose: Optional[str] = None


class CancelRequest(BaseModel):
    reason: str = "Отменено пользователем"


# --- Глобальные клиенты ---
mongo_client: AsyncIOMotorClient | None = None
db = None
rmq_connection: aio_pika.abc.AbstractRobustConnection | None = None
rmq_exchange: aio_pika.abc.AbstractExchange | None = None


async def publish_event(routing_key: str, payload: dict) -> None:
    if rmq_exchange is None:
        return
    message = aio_pika.Message(
        body=json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"),
        content_type="application/json",
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await rmq_exchange.publish(message, routing_key=routing_key)


async def seed_initial_data() -> None:
    for col_name in ("users", "resources", "bookings", "slot_locks"):
        try:
            await db.create_collection(col_name)
        except CollectionInvalid:
            pass

    await db.users.create_index("username", unique=True)
    await db.resources.create_index("resource_id", unique=True)
    await db.bookings.create_index("booking_id", unique=True)
    await db.bookings.create_index([("resource_id", 1), ("date", 1), ("status", 1)])
    await db.slot_locks.create_index("booking_id")

    if await db.users.count_documents({}) == 0:
        await db.users.insert_many([
            {"user_id": "u-alice", "username": "alice", "full_name": "Алиса Смирнова", "department": "Backend"},
            {"user_id": "u-bob", "username": "bob", "full_name": "Борис Иванов", "department": "Design"},
            {"user_id": "u-marat", "username": "marat", "full_name": "Марат Марчук", "department": "Platform"},
        ])

    default_resources = [
        {
            "resource_id": "res-room-alpha",
            "name": "Переговорная «Альфа»",
            "resource_type": "room",
            "location": "Этаж 3, каб. 301",
            "capacity": 8,
            "description": "Комната с большим экраном и маркерной доской",
            "is_active": True,
        },
        {
            "resource_id": "res-room-beta",
            "name": "Переговорная «Бета»",
            "resource_type": "room",
            "location": "Этаж 3, каб. 305",
            "capacity": 4,
            "description": "Уютная комната для созвонов",
            "is_active": True,
        },
        {
            "resource_id": "res-desk-01",
            "name": "Рабочее место Desk-01",
            "resource_type": "workspace",
            "location": "Опенспейс, зона A",
            "capacity": 1,
            "description": "Стол с монитором 27\" и док-станцией",
            "is_active": True,
        },
        {
            "resource_id": "res-desk-02",
            "name": "Рабочее место Desk-02",
            "resource_type": "workspace",
            "location": "Опенспейс, зона B",
            "capacity": 1,
            "description": "Тихая зона у окна",
            "is_active": True,
        },
        {
            "resource_id": "res-eq-projector",
            "name": "Проектор Epson 4K",
            "resource_type": "equipment",
            "location": "Стойка выдачи техники",
            "capacity": 1,
            "description": "Портативный проектор для презентаций",
            "is_active": True,
        },
    ]

    for r in default_resources:
        await db.resources.update_one(
            {"resource_id": r["resource_id"]},
            {"$setOnInsert": r},
            upsert=True,
        )
        await publish_event("resource.upsert", r)


@asynccontextmanager
async def lifespan(app: FastAPI):
    global mongo_client, db, rmq_connection, rmq_exchange

    mongo_client = AsyncIOMotorClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = mongo_client[MONGO_DB]

    # Ожидаем готовности RabbitMQ
    for attempt in range(10):
        try:
            rmq_connection = await aio_pika.connect_robust(RABBITMQ_URL)
            channel = await rmq_connection.channel()
            rmq_exchange = await channel.declare_exchange(
                EXCHANGE_NAME, aio_pika.ExchangeType.TOPIC, durable=True
            )
            break
        except Exception:
            if attempt == 9:
                raise
            await asyncio.sleep(2)

    await seed_initial_data()
    yield

    if rmq_connection:
        await rmq_connection.close()
    if mongo_client:
        mongo_client.close()


app = FastAPI(
    title="Booking Service (OLTP)",
    description="Микросервис бронирования ресурсов, управления расписанием и защиты от конкурирующих заявок",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


def serialize_doc(doc: dict | None) -> dict | None:
    if not doc:
        return None
    d = dict(doc)
    d.pop("_id", None)
    return d


def build_slot_dt(date_str: str, hour: int) -> str:
    return f"{date_str} {hour:02d}:00:00"


def emit_booking_payload(event_type: str, booking: dict, reason: str = "") -> dict:
    return {
        "event_id": str(uuid.uuid4()),
        "booking_id": booking["booking_id"],
        "user_id": booking["user_id"],
        "resource_id": booking["resource_id"],
        "resource_type": booking["resource_type"],
        "event_type": event_type,
        "slot_start": build_slot_dt(booking["date"], booking["start_hour"]),
        "slot_end": build_slot_dt(booking["date"], booking["end_hour"]),
        "duration_minutes": (booking["end_hour"] - booking["start_hour"]) * 60,
        "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "reason": reason,
    }


@app.get("/health")
async def health():
    await db.command("ping")
    return {"status": "ok", "service": "booking-service"}


# --- Пользователи ---
@app.get("/api/users")
async def list_users():
    users = [serialize_doc(u) async for u in db.users.find({}, {"_id": 0})]
    return users


@app.post("/api/users", status_code=201)
async def create_user(body: UserCreate):
    user = {
        "user_id": f"u-{body.username.lower()}",
        "username": body.username.lower(),
        "full_name": body.full_name,
        "department": body.department,
    }
    try:
        await db.users.insert_one(dict(user))
    except DuplicateKeyError:
        raise HTTPException(status_code=409, detail="Пользователь с таким username уже существует")
    return user


# --- Ресурсы ---
@app.get("/api/resources")
async def list_resources(resource_type: Optional[str] = None):
    query = {"resource_type": resource_type} if resource_type else {}
    resources = [serialize_doc(r) async for r in db.resources.find(query, {"_id": 0})]
    return resources


@app.post("/api/resources", status_code=201)
async def create_resource(body: ResourceCreate):
    res_id = body.resource_id or f"res-{uuid.uuid4().hex[:8]}"
    resource = {
        "resource_id": res_id,
        "name": body.name,
        "resource_type": body.resource_type,
        "location": body.location,
        "capacity": body.capacity,
        "description": body.description,
        "is_active": True,
    }
    try:
        await db.resources.insert_one(dict(resource))
    except DuplicateKeyError:
        raise HTTPException(status_code=409, detail="Ресурс с таким resource_id уже существует")
    await publish_event("resource.upsert", resource)
    return resource


# --- Доступность ресурса по временным интервалам ---
@app.get("/api/resources/{resource_id}/availability")
async def get_availability(
    resource_id: str,
    date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
):
    resource = await db.resources.find_one({"resource_id": resource_id}, {"_id": 0})
    if not resource:
        raise HTTPException(status_code=404, detail="Ресурс не найден")

    active_bookings = [
        b async for b in db.bookings.find(
            {"resource_id": resource_id, "date": date, "status": {"$in": ["pending", "confirmed"]}},
            {"_id": 0},
        )
    ]

    hour_map = {}
    for b in active_bookings:
        for h in range(b["start_hour"], b["end_hour"]):
            hour_map[h] = {"status": b["status"], "booking_id": b["booking_id"], "user_id": b["user_id"]}

    slots = []
    for h in range(WORK_START_HOUR, WORK_END_HOUR):
        busy = hour_map.get(h)
        slots.append({
            "hour": h,
            "label": f"{h:02d}:00 - {h + 1:02d}:00",
            "available": busy is None,
            "booking": busy,
        })

    return {"resource": resource, "date": date, "slots": slots}


# --- Бронирования ---
@app.get("/api/bookings")
async def list_bookings(
    user_id: Optional[str] = None,
    resource_id: Optional[str] = None,
    status: Optional[str] = None,
    date: Optional[str] = None,
):
    query = {}
    if user_id:
        query["user_id"] = user_id
    if resource_id:
        query["resource_id"] = resource_id
    if status:
        query["status"] = status
    if date:
        query["date"] = date

    items = [
        serialize_doc(b)
        async for b in db.bookings.find(query, {"_id": 0}).sort("created_at", -1).limit(100)
    ]
    return items


@app.post("/api/bookings", status_code=201)
async def create_booking(body: BookingCreate):
    resource = await db.resources.find_one({"resource_id": body.resource_id}, {"_id": 0})
    if not resource:
        raise HTTPException(status_code=404, detail="Ресурс не найден")

    now = datetime.now(timezone.utc)
    booking_id = f"bk-{uuid.uuid4().hex[:10]}"
    status = "confirmed" if body.auto_confirm else "pending"
    confirm_deadline = None if body.auto_confirm else now + timedelta(seconds=PENDING_TTL_SECONDS)

    booking_doc = {
        "booking_id": booking_id,
        "user_id": body.user_id,
        "resource_id": body.resource_id,
        "resource_type": resource["resource_type"],
        "date": body.date,
        "start_hour": body.start_hour,
        "end_hour": body.end_hour,
        "purpose": body.purpose,
        "status": status,
        "confirm_deadline": confirm_deadline,
        "created_at": now,
        "updated_at": now,
        "history": [{"status": status, "changed_at": now, "comment": "Заявка создана"}],
    }

    lock_docs = [
        {
            "_id": f"{body.resource_id}_{body.date}_{h}",
            "resource_id": body.resource_id,
            "date": body.date,
            "hour": h,
            "booking_id": booking_id,
        }
        for h in range(body.start_hour, body.end_hour)
    ]

    # Транзакционная защита от конкурирующих заявок
    try:
        async with await mongo_client.start_session() as session:
            async with session.start_transaction():
                await db.slot_locks.insert_many(lock_docs, session=session)
                await db.bookings.insert_one(dict(booking_doc), session=session)
    except (DuplicateKeyError, BulkWriteError, OperationFailure) as exc:
        is_conflict = (
            isinstance(exc, (DuplicateKeyError, BulkWriteError))
            or getattr(exc, "code", None) == 112
            or exc.has_error_label("TransientTransactionError")
        )
        if not is_conflict:
            raise
        # Фиксируем конфликт в аналитике через RabbitMQ
        await publish_event(
            "booking.conflict_rejected",
            emit_booking_payload("conflict_rejected", booking_doc, reason="Слот уже занят конкурирующей заявкой"),
        )
        raise HTTPException(
            status_code=409,
            detail=f"Конфликт бронирования: интервал {body.start_hour:02d}:00-{body.end_hour:02d}:00 уже занят",
        )

    event_key = "confirmed" if status == "confirmed" else "created"
    await publish_event(f"booking.{event_key}", emit_booking_payload(event_key, booking_doc))
    return booking_doc


@app.post("/api/bookings/{booking_id}/confirm")
async def confirm_booking(booking_id: str):
    now = datetime.now(timezone.utc)
    booking = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    if not booking:
        raise HTTPException(status_code=404, detail="Бронирование не найдено")
    if booking["status"] != "pending":
        raise HTTPException(status_code=400, detail=f"Нельзя подтвердить заявку в статусе '{booking['status']}'")

    await db.bookings.update_one(
        {"booking_id": booking_id, "status": "pending"},
        {
            "$set": {"status": "confirmed", "confirm_deadline": None, "updated_at": now},
            "$push": {"history": {"status": "confirmed", "changed_at": now, "comment": "Подтверждено пользователем"}},
        },
    )
    updated = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    await publish_event("booking.confirmed", emit_booking_payload("confirmed", updated))
    return updated


@app.patch("/api/bookings/{booking_id}")
async def update_booking(booking_id: str, body: BookingUpdate):
    booking = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    if not booking:
        raise HTTPException(status_code=404, detail="Бронирование не найдено")
    if booking["status"] not in ("pending", "confirmed"):
        raise HTTPException(status_code=400, detail="Изменять можно только активное бронирование")

    new_date = body.date or booking["date"]
    new_start = body.start_hour if body.start_hour is not None else booking["start_hour"]
    new_end = body.end_hour if body.end_hour is not None else booking["end_hour"]
    new_purpose = body.purpose if body.purpose is not None else booking["purpose"]

    if new_end <= new_start:
        raise HTTPException(status_code=422, detail="end_hour должен быть больше start_hour")

    now = datetime.now(timezone.utc)
    new_locks = [
        {
            "_id": f"{booking['resource_id']}_{new_date}_{h}",
            "resource_id": booking["resource_id"],
            "date": new_date,
            "hour": h,
            "booking_id": booking_id,
        }
        for h in range(new_start, new_end)
    ]

    try:
        async with await mongo_client.start_session() as session:
            async with session.start_transaction():
                await db.slot_locks.delete_many({"booking_id": booking_id}, session=session)
                await db.slot_locks.insert_many(new_locks, session=session)
                await db.bookings.update_one(
                    {"booking_id": booking_id},
                    {
                        "$set": {
                            "date": new_date,
                            "start_hour": new_start,
                            "end_hour": new_end,
                            "purpose": new_purpose,
                            "updated_at": now,
                        },
                        "$push": {
                            "history": {
                                "status": booking["status"],
                                "changed_at": now,
                                "comment": f"Изменено время на {new_date} {new_start:02d}:00-{new_end:02d}:00",
                            }
                        },
                    },
                    session=session,
                )
    except (DuplicateKeyError, BulkWriteError, OperationFailure) as exc:
        is_conflict = (
            isinstance(exc, (DuplicateKeyError, BulkWriteError))
            or getattr(exc, "code", None) == 112
            or exc.has_error_label("TransientTransactionError")
        )
        if not is_conflict:
            raise
        raise HTTPException(status_code=409, detail="Выбранное новое время уже занято")

    updated = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    return updated


@app.post("/api/bookings/{booking_id}/cancel")
async def cancel_booking(booking_id: str, body: CancelRequest = CancelRequest()):
    now = datetime.now(timezone.utc)
    booking = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    if not booking:
        raise HTTPException(status_code=404, detail="Бронирование не найдено")
    if booking["status"] in ("cancelled", "expired"):
        raise HTTPException(status_code=400, detail=f"Бронирование уже в статусе '{booking['status']}'")

    async with await mongo_client.start_session() as session:
        async with session.start_transaction():
            await db.slot_locks.delete_many({"booking_id": booking_id}, session=session)
            await db.bookings.update_one(
                {"booking_id": booking_id},
                {
                    "$set": {"status": "cancelled", "cancel_reason": body.reason, "updated_at": now},
                    "$push": {"history": {"status": "cancelled", "changed_at": now, "comment": body.reason}},
                },
                session=session,
            )

    updated = await db.bookings.find_one({"booking_id": booking_id}, {"_id": 0})
    await publish_event("booking.cancelled", emit_booking_payload("cancelled", updated, reason=body.reason))
    return updated
