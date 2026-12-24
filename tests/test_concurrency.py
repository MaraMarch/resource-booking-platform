import json
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

API_URL = "http://localhost:8001/api/bookings"
RESOURCE_ID = "res-room-alpha"
TEST_DATE = (date.today() + timedelta(days=3)).isoformat()
START_HOUR = 15
END_HOUR = 16
REQUESTS_COUNT = 20


def send_booking(idx: int) -> tuple[int, int, str]:
    payload = json.dumps({
        "user_id": f"u-load-{idx}",
        "resource_id": RESOURCE_ID,
        "date": TEST_DATE,
        "start_hour": START_HOUR,
        "end_hour": END_HOUR,
        "purpose": f"Нагрузочный тест #{idx}",
        "auto_confirm": True,
    }).encode("utf-8")

    req = urllib.request.Request(
        API_URL,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = json.loads(resp.read().decode("utf-8"))
            return idx, resp.status, body.get("booking_id", "ok")
    except urllib.error.HTTPError as err:
        return idx, err.code, err.read().decode("utf-8")
    except Exception as exc:
        return idx, 0, str(exc)
    finally:
        _ = time.perf_counter() - t0


def main() -> None:
    print(f"Отправка {REQUESTS_COUNT} одновременных заявок на {RESOURCE_ID} ({TEST_DATE} {START_HOUR}:00-{END_HOUR}:00)...")
    started = time.perf_counter()

    with ThreadPoolExecutor(max_workers=REQUESTS_COUNT) as pool:
        results = list(pool.map(send_booking, range(1, REQUESTS_COUNT + 1)))

    elapsed = time.perf_counter() - started
    created = [r for r in results if r[1] == 201]
    conflicts = [r for r in results if r[1] == 409]
    other = [r for r in results if r[1] not in (201, 409)]

    print(f"\nЗавершено за {elapsed:.3f} сек")
    print(f"  Успешно (201 Created):      {len(created)}")
    print(f"  Отклонено (409 Conflict):   {len(conflicts)}")
    print(f"  Прочие ошибки:              {len(other)}")

    if created:
        print(f"  Победившая заявка:          {created[0][2]} (поток #{created[0][0]})")

    assert len(created) == 1, f"Ожидалась ровно 1 бронь, получено {len(created)}"
    assert len(conflicts) == REQUESTS_COUNT - 1, "Не все конкурирующие запросы получили 409 Conflict"
    print("\nТЕСТ ПРОЙДЕН: двойное бронирование полностью исключено.")


if __name__ == "__main__":
    main()
