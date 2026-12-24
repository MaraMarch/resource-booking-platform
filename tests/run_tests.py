import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

BOOKING_API = "http://localhost:8001/api/bookings"
AVAIL_API = "http://localhost:8001/api/resources"
ANALYTICS_API = "http://localhost:8002/api/analytics"


def req_json(method: str, url: str, body: dict | None = None) -> tuple[int, dict, float]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8")), time.perf_counter() - t0
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8")), time.perf_counter() - t0


def test_lifecycle() -> None:
    print("\n[ТЕСТ 1] Жизненный цикл заявки (pending -> conflict -> confirm -> patch -> cancel)")
    test_date = (date.today() + timedelta(days=12)).isoformat()
    res_id = "res-room-beta"

    # 1. Создаём pending-заявку
    code, doc, dt = req_json("POST", BOOKING_API, {
        "user_id": "u-alice",
        "resource_id": res_id,
        "date": test_date,
        "start_hour": 11,
        "end_hour": 12,
        "purpose": "Автотест жизненного цикла",
        "auto_confirm": False,
    })
    assert code == 201 and doc["status"] == "pending", f"Ожидался pending (201), получено {code}"
    b_id = doc["booking_id"]
    print(f"  1. Создана заявка {b_id} (pending) за {dt*1000:.1f} мс")

    # 2. Повторная заявка на то же время должна получить 409
    code2, _, _ = req_json("POST", BOOKING_API, {
        "user_id": "u-bob",
        "resource_id": res_id,
        "date": test_date,
        "start_hour": 11,
        "end_hour": 12,
        "purpose": "Проверка блокировки слота",
        "auto_confirm": True,
    })
    assert code2 == 409, f"Ожидался 409 Conflict, получено {code2}"
    print("  2. Пересекающаяся заявка отклонена (409 Conflict) — ОК")

    # 3. Подтверждение
    code3, doc3, _ = req_json("POST", f"{BOOKING_API}/{b_id}/confirm")
    assert code3 == 200 and doc3["status"] == "confirmed"
    print("  3. Заявка подтверждена (confirmed) — ОК")

    # 4. Перенос на 15:00-16:00
    code4, doc4, _ = req_json("PATCH", f"{BOOKING_API}/{b_id}", {"start_hour": 15, "end_hour": 16})
    assert code4 == 200 and doc4["start_hour"] == 15
    print("  4. Время перенесено на 15:00-16:00 — ОК")

    # 5. Отмена и проверка освобождения слота 15:00
    code5, doc5, _ = req_json("POST", f"{BOOKING_API}/{b_id}/cancel", {"reason": "Завершение автотеста"})
    assert code5 == 200 and doc5["status"] == "cancelled"
    _, avail, _ = req_json("GET", f"{AVAIL_API}/{res_id}/availability?date={test_date}")
    slot15 = next(s for s in avail["slots"] if s["hour"] == 15)
    assert slot15["available"] is True
    print("  5. Заявка отменена, слот 15:00 снова свободен — ОК")


def test_concurrency(workers: int = 20) -> None:
    print(f"\n[ТЕСТ 2] Стресс-тест конкурирующих заявок ({workers} одновременных запросов)")
    test_date = (date.today() + timedelta(days=14)).isoformat()
    res_id = "res-room-alpha"

    def worker(i: int):
        return req_json("POST", BOOKING_API, {
            "user_id": f"u-stress-{i}",
            "resource_id": res_id,
            "date": test_date,
            "start_hour": 13,
            "end_hour": 14,
            "purpose": f"Параллельный запрос #{i}",
            "auto_confirm": True,
        })

    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=workers) as pool:
        results = list(pool.map(worker, range(1, workers + 1)))
    total_time = time.perf_counter() - t0

    ok = [r for r in results if r[0] == 201]
    conflicts = [r for r in results if r[0] == 409]
    avg_ms = sum(r[2] for r in results) / len(results) * 1000

    print(f"  Общее время:     {total_time:.3f} сек (среднее на запрос: {avg_ms:.1f} мс)")
    print(f"  Успешно (201):   {len(ok)}")
    print(f"  Конфликты (409): {len(conflicts)}")

    assert len(ok) == 1, f"Ожидалась ровно 1 бронь, получено {len(ok)}"
    assert len(conflicts) == workers - 1, f"Ожидалось {workers - 1} конфликтов, получено {len(conflicts)}"

    # Освобождаем тестовый слот после проверки
    b_id = ok[0][1]["booking_id"]
    req_json("POST", f"{BOOKING_API}/{b_id}/cancel", {"reason": "Очистка после стресс-теста"})
    print("  Итог: двойное бронирование полностью исключено — ОК")


def test_olap_pipeline() -> None:
    print("\n[ТЕСТ 3] Проверка конвейера RabbitMQ -> ClickHouse (OLAP API)")
    time.sleep(1.5)
    c1, summary, dt1 = req_json("GET", f"{ANALYTICS_API}/summary?days=30")
    c2, load, dt2 = req_json("GET", f"{ANALYTICS_API}/resource-load?days=30")
    c3, hours, dt3 = req_json("GET", f"{ANALYTICS_API}/popular-hours?days=30")

    assert c1 == 200 and c2 == 200 and c3 == 200
    assert summary["total_requests"] > 0 and len(load) > 0
    print(f"  summary={c1} ({dt1*1000:.1f} мс) | resource-load={c2} ({dt2*1000:.1f} мс) | popular-hours={c3} ({dt3*1000:.1f} мс)")
    print(f"  В ClickHouse: заявок={summary['total_requests']}, часов={summary['confirmed_hours']}, конфликтов={summary['conflict_count']}")
    print("  Итог: аналитический контур работает — ОК")


def main() -> None:
    test_lifecycle()
    test_concurrency(20)
    test_olap_pipeline()
    print("\nВСЕ 3 КОМПЛЕКСНЫХ ТЕСТА УСПЕШНО ПРОЙДЕНЫ.")


if __name__ == "__main__":
    main()
