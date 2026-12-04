# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12"]
# ///
"""Web О4.4: відновлення довгої операції після керованих відмов.

    uv run experiments/web_unlock_faults.py --repeats 3

Сценарій publisher_before_send (кожен повтор):
  1. `docker compose exec -T publisher touch /faults/publisher_before_send` (або --fault-dir).
  2. Бронювання + POST /v1/rentals/{id}/unlocks. Публікатор бере порцію з outbox і гине до
     надсилання; транзакція відкочується, рядки лишаються неопублікованими.
  3. Після перезапуску (restart: unless-stopped) подію опубліковано з тим самим id і оброблено:
     операція в кінцевому стані, published_at заповнено, у темі domain-events є повідомлення з цим id.

Сценарій after_external_before_commit:
  1. Відмова в обробнику; бронювання + розблокування.
  2. Обробник звертається до сервісу авто (ефект виконано), гине до COMMIT; зміщення в Kafka
     не підтверджено. Після перезапуску подія надходить знову, обробник звертається з ТИМ САМИМ
     ключем (id операції) – симулятор повертає збережений результат без другого ефекту.
  3. Перевірка: accepted – рівно один ефект (GET /effects), одне сповіщення car.unlocked, оренда
     active; rejected – жодного ефекту, оренда held, операція failed з причиною, одне сповіщення.
Повтори тривають, доки не трапляться обидва результати постачальника (10 % відмов) або --max.
"""

import argparse
import asyncio
import json
import subprocess
import time
from pathlib import Path

import httpx
import psycopg
from common import DB, WEB, idem, user

SIM = "http://localhost:8090"


def arm(place: str, service: str, fault_dir: str | None) -> None:
    if fault_dir:
        (Path(fault_dir) / place).touch()
    else:
        subprocess.run(["docker", "compose", "exec", "-T", service, "touch", f"/faults/{place}"], check=True)


def free_car(h: dict) -> str:
    for zone in ("airport", "center", "podil"):
        items = httpx.get(f"{WEB}/v1/cars?zone={zone}", headers=h).json()["items"]
        if items:
            return items[0]["id"]
    raise SystemExit("no free cars: finish or cancel rentals first")


def start_unlock(h: dict, before_unlock) -> tuple[str, str, str]:
    r = httpx.post(f"{WEB}/v1/rentals", json={"car_id": free_car(h)}, headers={**h, **idem()})
    assert r.status_code == 201, r.text
    rental = r.json()["id"]
    # спершу публікатор має надіслати rental.created, щоб відмова спрацювала саме на unlock.requested
    with psycopg.connect(DB) as conn:
        for _ in range(100):
            if conn.execute("SELECT count(*) FROM outbox WHERE entity_id = %s AND published_at IS NULL",
                            (rental,)).fetchone()[0] == 0:
                break
            time.sleep(0.1)
    before_unlock()
    r = httpx.post(f"{WEB}/v1/rentals/{rental}/unlocks", headers={**h, **idem()})
    assert r.status_code == 202, r.text
    return rental, r.json()["id"], r.headers["location"]


def wait_final(h: dict, location: str, limit_s: float = 90) -> dict:
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit_s:
        r = httpx.get(f"{WEB}{location}", headers=h)
        op = r.json()
        if op["status"] in ("succeeded", "failed"):
            return op
        time.sleep(float(r.headers.get("retry-after", 1)))
    return op


async def kafka_count(event_id: str) -> int:
    """Скільки повідомлень із цим id події в domain-events (читання з початку, окрема група)."""
    from aiokafka import AIOKafkaConsumer

    consumer = AIOKafkaConsumer("domain-events", bootstrap_servers="localhost:9094", group_id=None,
                                auto_offset_reset="earliest", enable_auto_commit=False)
    await consumer.start()
    found = 0
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=1500)
            if not batch:
                return found
            for records in batch.values():
                found += sum(1 for rec in records if json.loads(rec.value).get("id") == event_id)
    finally:
        await consumer.stop()


def facts(rental: str, op: str) -> dict:
    with psycopg.connect(DB) as conn:
        ev = conn.execute("SELECT id::text, published_at FROM outbox WHERE type = 'unlock.requested'"
                          " AND data->>'operation_id' = %s", (op,)).fetchall()
        notes = conn.execute("SELECT type FROM notification WHERE data->>'operation_id' = %s", (op,)).fetchall()
        processed = conn.execute("SELECT count(*) FROM processed_message WHERE event_id::text = %s",
                                 (ev[0][0],)).fetchone()[0]
        status = conn.execute("SELECT status FROM rental WHERE id = %s", (rental,)).fetchone()[0]
        started = conn.execute("SELECT count(*) FROM outbox WHERE type = 'rental.started' AND entity_id = %s",
                               (rental,)).fetchone()[0]
    eff = httpx.get(f"{SIM}/effects", params={"key": op}).json()["effects"][op]
    return {"unlock_events": len(ev), "event_id": ev[0][0], "published": ev[0][1] is not None,
            "processed_marks": processed, "notifications": [n[0] for n in notes], "rental_status": status,
            "rental_started_events": started, "sim_effects": eff["effects"], "sim_result": eff["result"]}


def ok(op: dict, f: dict) -> bool:
    common = f["published"] and f["processed_marks"] == 1 and len(f["notifications"]) == 1 and f["unlock_events"] == 1
    if op["status"] == "succeeded":
        return common and f["sim_effects"] == 1 and f["rental_status"] == "active" and \
            f["notifications"] == ["car.unlocked"] and f["rental_started_events"] == 1
    return common and f["sim_effects"] == 0 and f["rental_status"] == "held" and \
        f["notifications"] == ["unlock.rejected"] and f["rental_started_events"] == 0 and bool(op["error"]["reason"])


def finish(h: dict, rental: str, op: dict) -> None:
    """Звільнити авто для наступного повтору (завершити або скасувати)."""
    httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 3}, headers=h)


def scenario(place: str, service: str, h: dict, fault_dir: str | None) -> dict:
    t0 = time.monotonic()
    rental, op_id, location = start_unlock(h, lambda: arm(place, service, fault_dir))
    op = wait_final(h, location)
    f = facts(rental, op_id)
    f["kafka_messages_with_event_id"] = asyncio.run(kafka_count(f["event_id"]))
    fault_left = (Path(fault_dir) / place).exists() if fault_dir else None
    result = {"place": place, "operation": op_id, "status": op["status"], "attempts": op["attempts"],
              "reason": (op.get("error") or {}).get("reason"), "seconds": round(time.monotonic() - t0, 2),
              "fault_consumed": None if fault_left is None else not fault_left, **f}
    result["ok"] = ok(op, f)
    finish(h, rental, op)
    return result


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--max", type=int, default=15, help="найбільше повторів after_external, щоб побачити відмову")
    ap.add_argument("--fault-dir", default=None)
    ap.add_argument("--out", default="results/web-o4.4-faults.json")
    args = ap.parse_args()
    h = user("u-driver-2")

    runs = []
    for _ in range(args.repeats):
        runs.append(scenario("publisher_before_send", "publisher", h, args.fault_dir))
        print(json.dumps(runs[-1], ensure_ascii=False))
    seen: set[str] = set()
    for i in range(args.max):
        runs.append(scenario("after_external_before_commit", "worker", h, args.fault_dir))
        print(json.dumps(runs[-1], ensure_ascii=False))
        seen.add(runs[-1]["status"])
        if i + 1 >= args.repeats and seen == {"succeeded", "failed"}:
            break

    summary = {place: {"runs": len(rs), "ok": sum(r["ok"] for r in rs),
                       "succeeded": sum(r["status"] == "succeeded" for r in rs),
                       "failed": sum(r["status"] == "failed" for r in rs)}
               for place in ("publisher_before_send", "after_external_before_commit")
               for rs in [[r for r in runs if r["place"] == place]]}
    print(json.dumps(summary, ensure_ascii=False))
    Path(args.out).write_text(json.dumps({"summary": summary, "runs": runs}, ensure_ascii=False, indent=1),
                              encoding="utf-8")


if __name__ == "__main__":
    main()
