import json
import random
import time
import urllib.error
import urllib.request
from datetime import date, timedelta

BOOKING_API = "http://localhost:8001/api/bookings"
USERS = ["u-alice", "u-bob", "u-marat"]
PURPOSES = [
    "Планирование спринта",
    "Созвон с заказчиком",
    "Ревью архитектуры",
    "Индивидуальная работа",
    "Презентация проекта",
]


def request_json(method: str, url: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def main() -> None:
    created_ids = []
    today = date.today()

    print("1. Создание разнообразных бронирований по ресурсам и часам...")
    scenarios = [
        ("res-room-alpha", 0, 10, 12, True),
        ("res-room-alpha", 0, 14, 16, True),
        ("res-room-alpha", 1, 11, 13, True),
        ("res-room-beta", 0, 9, 10, True),
        ("res-room-beta", 0, 13, 15, False),
        ("res-room-beta", 1, 16, 18, True),
        ("res-desk-01", 0, 9, 13, True),
        ("res-desk-01", 1, 10, 14, True),
        ("res-desk-02", 0, 12, 16, True),
        ("res-eq-projector", 0, 14, 16, True),
        ("res-eq-projector", 1, 15, 17, True),
        ("res-room-alpha", 2, 10, 11, False),
    ]

    for res_id, day_offset, start_h, end_h, auto_confirm in scenarios:
        payload = {
            "user_id": random.choice(USERS),
            "resource_id": res_id,
            "date": (today + timedelta(days=day_offset)).isoformat(),
            "start_hour": start_h,
            "end_hour": end_h,
            "purpose": random.choice(PURPOSES),
            "auto_confirm": auto_confirm,
        }
        code, resp = request_json("POST", BOOKING_API, payload)
        print(f"  POST {res_id:<17} {payload['date']} {start_h:02d}-{end_h:02d} -> HTTP {code}")
        if code == 201:
            created_ids.append((resp["booking_id"], resp["status"]))

    print("\n2. Подтверждение одной pending-заявки...")
    for b_id, status in created_ids:
        if status == "pending":
            code, _ = request_json("POST", f"{BOOKING_API}/{b_id}/confirm")
            print(f"  CONFIRM {b_id} -> HTTP {code}")
            break

    print("\n3. Перенос времени одной брони (PATCH)...")
    if created_ids:
        target_id = created_ids[0][0]
        code, _ = request_json("PATCH", f"{BOOKING_API}/{target_id}", {"start_hour": 17, "end_hour": 18})
        print(f"  PATCH {target_id} -> HTTP {code}")

    print("\n4. Отмена нескольких броней (для статистики отмен)...")
    for b_id, _ in created_ids[2:5]:
        code, _ = request_json("POST", f"{BOOKING_API}/{b_id}/cancel", {"reason": "Перенос планов команды"})
        print(f"  CANCEL {b_id} -> HTTP {code}")

    print("\n5. Имитация нескольких конфликтов (повторные заявки на занятый слот)...")
    for i in range(4):
        code, _ = request_json("POST", BOOKING_API, {
            "user_id": random.choice(USERS),
            "resource_id": "res-room-alpha",
            "date": today.isoformat(),
            "start_hour": 14,
            "end_hour": 15,
            "purpose": f"Конфликтная попытка #{i + 1}",
            "auto_confirm": True,
        })
        print(f"  CONFLICT CHECK #{i + 1} -> HTTP {code}")

    time.sleep(1.5)
    print("\nГотово! Обновите вкладку 'Аналитика' на http://localhost:8080.")


if __name__ == "__main__":
    main()
