import asyncio
from contextlib import asynccontextmanager

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware

from .consumer import get_ch_client, run_consumer

consumer_task: asyncio.Task | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global consumer_task
    consumer_task = asyncio.create_task(run_consumer())
    yield
    if consumer_task:
        consumer_task.cancel()


app = FastAPI(
    title="Analytics Service (OLAP)",
    description="Потребитель событий RabbitMQ и OLAP API аналитики на базе ClickHouse",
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


@app.get("/health")
async def health():
    res = await asyncio.to_thread(lambda: get_ch_client().command("SELECT 1"))
    return {"status": "ok", "service": "analytics-service", "clickhouse": res}


@app.get("/api/analytics/summary")
async def get_summary(days: int = Query(default=30, ge=1, le=365)):
    def _query():
        client = get_ch_client()
        sql = f"""
            SELECT
                uniqExactIf(booking_id, event_type IN ('created', 'confirmed')) AS total_requests,
                countIf(event_type = 'confirmed') AS confirmed_count,
                countIf(event_type = 'cancelled') AS cancelled_count,
                countIf(event_type = 'expired') AS expired_count,
                countIf(event_type = 'conflict_rejected') AS conflict_count,
                uniqExact(user_id) AS unique_users,
                round(sumIf(duration_minutes, event_type = 'confirmed') / 60.0, 1) AS confirmed_hours
            FROM booking_events
            WHERE event_time >= now() - INTERVAL {int(days)} DAY
        """
        row = client.query(sql).first_row
        total_finished = row[1] + row[2] + row[3]
        cancel_rate = round((row[2] + row[3]) * 100.0 / total_finished, 1) if total_finished else 0.0
        return {
            "days": days,
            "total_requests": row[0],
            "confirmed_count": row[1],
            "cancelled_count": row[2],
            "expired_count": row[3],
            "conflict_count": row[4],
            "unique_users": row[5],
            "confirmed_hours": row[6],
            "cancel_and_expire_rate_pct": cancel_rate,
        }

    return await asyncio.to_thread(_query)


@app.get("/api/analytics/resource-load")
async def get_resource_load(days: int = Query(default=30, ge=1, le=365)):
    def _query():
        client = get_ch_client()
        sql = f"""
            SELECT
                e.resource_id,
                any(r.name) AS resource_name,
                any(r.resource_type) AS resource_type,
                countIf(e.event_type = 'confirmed') AS confirmed_bookings,
                countIf(e.event_type = 'cancelled') AS cancelled_bookings,
                countIf(e.event_type = 'conflict_rejected') AS conflicts,
                round(sumIf(e.duration_minutes, e.event_type = 'confirmed') / 60.0, 1) AS booked_hours
            FROM booking_events AS e
            LEFT JOIN (
                SELECT resource_id, name, resource_type
                FROM dim_resources FINAL
            ) AS r ON e.resource_id = r.resource_id
            WHERE e.event_time >= now() - INTERVAL {int(days)} DAY
            GROUP BY e.resource_id
            ORDER BY booked_hours DESC, confirmed_bookings DESC
        """
        rows = client.query(sql).result_rows
        return [
            {
                "resource_id": r[0],
                "name": r[1] or r[0],
                "resource_type": r[2] or "unknown",
                "confirmed_bookings": r[3],
                "cancelled_bookings": r[4],
                "conflicts": r[5],
                "booked_hours": r[6],
            }
            for r in rows
        ]

    return await asyncio.to_thread(_query)


@app.get("/api/analytics/popular-hours")
async def get_popular_hours(days: int = Query(default=30, ge=1, le=365)):
    def _query():
        client = get_ch_client()
        sql = f"""
            SELECT
                toHour(slot_start) AS start_hour,
                countIf(event_type IN ('created', 'confirmed')) AS bookings_count,
                countIf(event_type = 'conflict_rejected') AS conflicts_count
            FROM booking_events
            WHERE event_time >= now() - INTERVAL {int(days)} DAY
            GROUP BY start_hour
            ORDER BY start_hour ASC
        """
        rows = client.query(sql).result_rows
        return [
            {"hour": f"{r[0]:02d}:00", "bookings_count": r[1], "conflicts_count": r[2]}
            for r in rows
        ]

    return await asyncio.to_thread(_query)


@app.get("/api/analytics/recent-events")
async def get_recent_events(limit: int = Query(default=15, ge=1, le=50)):
    def _query():
        client = get_ch_client()
        sql = f"""
            SELECT
                toString(event_time) AS event_time,
                event_type,
                resource_id,
                user_id,
                toString(slot_start) AS slot_start,
                duration_minutes,
                reason
            FROM booking_events
            ORDER BY event_time DESC
            LIMIT {int(limit)}
        """
        rows = client.query(sql).result_rows
        return [
            {
                "event_time": r[0],
                "event_type": r[1],
                "resource_id": r[2],
                "user_id": r[3],
                "slot_start": r[4],
                "duration_minutes": r[5],
                "reason": r[6],
            }
            for r in rows
        ]

    return await asyncio.to_thread(_query)
