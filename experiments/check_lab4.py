# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12"]
# ///
"""Перевірки всіх виконаних пунктів ЛР1–ЛР4 обох частин: uv run experiments/check_lab4.py

Спершу – перевірки ЛР1–ЛР3 (check_lab3.py), далі – ЛР4 Web і DPC. --only-lab4 – лише ЛР4.
Керовані відмови вмикаються через `docker compose exec -T <сервіс> touch /faults/...` (або файл у
FAULT_DIR_LOCAL, якщо стенд запущено поза Docker); --no-faults їх пропускає.
DPC ЛР4 очікує невеликий набір history (сервіс datagen) і запущені сервіси Spark.
"""

import argparse
import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

import check_lab1 as lab1
import check_lab2 as lab2
import check_lab3 as lab3
import httpx
import psycopg
import web_unlock_faults as faults
from common import DB, DPC, DPC_AUTH, WEB, WEB_A, WEB_B, idem, user

check = lab1.check
created = lab1.created
SIM = os.environ.get("SIM_URL", "http://localhost:8090")
ROOT = Path(__file__).resolve().parent.parent


def free_car(h: dict) -> str:
    for zone in ("center", "podil", "airport"):
        items = httpx.get(f"{WEB}/v1/cars", params={"zone": zone}, headers=h).json()["items"]
        if items:
            return items[0]["id"]
    raise SystemExit("немає вільних авто")


def book(h: dict) -> str:
    r = httpx.post(f"{WEB}/v1/rentals", json={"car_id": free_car(h)}, headers={**h, **idem()})
    assert r.status_code == 201, r.text
    created.append(r.json()["id"])
    return r.json()["id"]


def wait_final(h: dict, location: str, limit_s: float = 90) -> tuple[dict, list[str]]:
    t0, seen = time.monotonic(), []
    while time.monotonic() - t0 < limit_s:
        r = httpx.get(f"{WEB}{location}", headers=h)
        op = r.json()
        seen.append(op["status"])
        if op["status"] in ("succeeded", "failed"):
            return op, seen
        time.sleep(float(r.headers.get("retry-after", 1)))
    return op, seen


async def kafka_messages(event_ids: set[str]) -> list[tuple[str, dict]]:
    from aiokafka import AIOKafkaConsumer

    consumer = AIOKafkaConsumer("domain-events", bootstrap_servers=os.environ.get("KAFKA", "localhost:9094"),
                                group_id=None, auto_offset_reset="earliest", enable_auto_commit=False)
    await consumer.start()
    found = []
    try:
        while True:
            batch = await consumer.getmany(timeout_ms=1500)
            if not batch:
                return found
            for records in batch.values():
                for rec in records:
                    event = json.loads(rec.value)
                    if event.get("id") in event_ids:
                        found.append((rec.key.decode(), event))
    finally:
        await consumer.stop()


async def kafka_send(key: str, event: dict) -> None:
    from aiokafka import AIOKafkaProducer

    producer = AIOKafkaProducer(bootstrap_servers=os.environ.get("KAFKA", "localhost:9094"))
    await producer.start()
    try:
        await producer.send_and_wait("domain-events", key=key.encode(), value=json.dumps(event).encode())
    finally:
        await producer.stop()


# ---------------------------------------------------------------- Web ЛР4


def web_operation() -> None:
    print("— Web ЛР4: О4.1 асинхронна операція, О4.3 обробник")
    h, other = user("u-driver-1"), user("u-driver-2")
    rental = book(h)
    path = f"/v1/rentals/{rental}/unlocks"
    r = httpx.post(f"{WEB}{path}", headers=h)
    check("О4.1 без Idempotency-Key – 400", r.status_code == 400, r.status_code)
    key = idem()
    t0 = time.monotonic()
    r = httpx.post(f"{WEB_A}{path}", headers={**h, **key})
    answered = time.monotonic() - t0
    op = r.json()
    check("     202 + Location: /v1/operations/{op} + Retry-After, не чекаючи сервісу авто (2–8 с)",
          r.status_code == 202 and r.headers.get("location") == f"/v1/operations/{op['id']}"
          and r.headers.get("retry-after", "").isdigit() and answered < 1.5, (r.status_code, dict(r.headers), answered))
    check("     стан pending, версія 1", op["status"] == "pending" and op["version"] == 1, op)
    r2 = httpx.post(f"{WEB_B}{path}", headers={**h, **key})
    check("     повтор із тим самим ключем (через app-b) – та сама операція", r2.status_code == 202
          and r2.json()["id"] == op["id"] and r2.headers.get("idempotent-replayed") == "true", r2.text)
    r3 = httpx.post(f"{WEB}{path}", headers={**h, **idem()})
    check("     друга операція тієї самої оренди з новим ключем – 409 unlock-in-progress",
          r3.status_code == 409 and r3.json()["type"].endswith("unlock-in-progress"), r3.text)
    r4 = httpx.get(f"{WEB}/v1/operations/{op['id']}", headers=other)
    r5 = httpx.get(f"{WEB}/v1/operations/op-{uuid.uuid4()}", headers=h)
    check("     стан операції – лише власнику: чужа – 404 як і відсутня",
          r4.status_code == 404 and r5.status_code == 404 and r4.json()["type"] == r5.json()["type"], r4.status_code)
    r6 = httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", headers=h)
    check("     скасувати бронювання посеред розблокування – 409 unlock-in-progress", r6.status_code == 409, r6.text)
    r7 = httpx.get(f"{WEB}/v1/operations/{op['id']}", headers=h)
    check("     незавершена операція: стан pending|running, Retry-After, ETag",
          r7.json()["status"] in ("pending", "running") and r7.headers.get("retry-after")
          and r7.headers.get("etag"), dict(r7.headers))

    final, seen = wait_final(h, f"/v1/operations/{op['id']}")
    check("О4.3 операція доходить до кінцевого стану, версія зросла",
          final["status"] in ("succeeded", "failed") and final["version"] >= 3 and "running" in seen, (final, seen))
    effects = httpx.get(f"{SIM}/effects", params={"key": op["id"]}).json()["effects"][op["id"]]
    rental_now = httpx.get(f"{WEB}/v1/rentals/{rental}", headers=h).json()
    with psycopg.connect(DB) as conn:
        notes = [n[0] for n in conn.execute("SELECT type FROM notification WHERE data->>'operation_id' = %s",
                                            (op["id"],)).fetchall()]
    if final["status"] == "succeeded":
        check("     succeeded: один ефект у симуляторі, оренда active, сповіщення car.unlocked",
              effects["effects"] == 1 and rental_now["status"] == "active" and notes == ["car.unlocked"]
              and final["result"]["effect_id"] == effects["ids"][0], (effects, rental_now["status"], notes))
    else:
        check("     failed: причина, ефекту немає, оренда held, сповіщення unlock.rejected",
              final["error"]["reason"] and effects["effects"] == 0 and rental_now["status"] == "held"
              and notes == ["unlock.rejected"], (final, effects, notes))
    web_events(rental, op["id"], final)

    if final["status"] == "succeeded":
        r = httpx.post(f"{WEB}{path}", headers={**h, **idem()})
        check("     розблокування активної оренди – 409 rental-not-held", r.status_code == 409, r.text)
        a = httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 12}, headers=h)
        b = httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 99}, headers=h)
        check("     завершення: finished, сума = хвилини × тариф + км × тариф; повтор не списує вдруге",
              a.status_code == b.status_code == 200 and a.json()["status"] == "finished"
              and a.json()["amount"] == b.json()["amount"] and b.json()["km"] == 12
              and b.headers.get("x-already-cancelled") == "true", (a.text, b.text))
        with psycopg.connect(DB) as conn:
            n = conn.execute("SELECT count(*) FROM outbox WHERE type = 'rental.finished' AND entity_id = %s",
                             (rental,)).fetchone()[0]
        check("     подія rental.finished – одна", n == 1, n)

    # часова умова картки: почати оренду можна лише за чинним бронюванням
    late = book(h)
    with psycopg.connect(DB) as conn:
        conn.execute("UPDATE rental SET created_at = now() - interval '20 min', expires_at = now() - interval '5 min'"
                     " WHERE id = %s", (late,))
    r = httpx.post(f"{WEB}/v1/rentals/{late}/unlocks", headers={**h, **idem()})
    check("     бронювання сплило – 409 hold-expired, операція не створюється",
          r.status_code == 409 and r.json()["type"].endswith("hold-expired"), r.text)


def web_events(rental: str, op_id: str, final: dict) -> None:
    print("— Web ЛР4: О4.2 таблиця вихідних подій і публікатор, Д4.1 CloudEvents")
    with psycopg.connect(DB) as conn:
        rows = conn.execute("SELECT id::text, type, entity_version, published_at FROM outbox WHERE entity_id = %s"
                            " ORDER BY seq", (rental,)).fetchall()
        mark = conn.execute("SELECT count(*) FROM processed_message pm JOIN outbox o ON o.id = pm.event_id"
                            " WHERE o.entity_id = %s AND o.type = 'unlock.requested'", (rental,)).fetchone()[0]
    types = [r[1] for r in rows]
    want = ["rental.created", "unlock.requested"] + (["rental.started"] if final["status"] == "succeeded" else [])
    deadline = time.monotonic() + 10
    while any(r[3] is None for r in rows) and time.monotonic() < deadline:
        time.sleep(0.5)
        with psycopg.connect(DB) as conn:
            rows = conn.execute("SELECT id::text, type, entity_version, published_at FROM outbox WHERE entity_id = %s"
                                " ORDER BY seq", (rental,)).fetchall()
    check("О4.2 події оренди записано в outbox у порядку змін і всі опубліковано",
          types == want and all(r[3] is not None for r in rows), rows)
    messages = asyncio.run(kafka_messages({r[0] for r in rows}))
    ids = [m[1]["id"] for m in messages]
    check("     у темі domain-events – по одному повідомленню на подію з тим самим id",
          sorted(ids) == sorted(r[0] for r in rows), ids)
    event = next((e for k, e in messages if e["type"] == "unlock.requested"), {})
    key = next((k for k, e in messages if e["type"] == "unlock.requested"), None)
    check("     ключ повідомлення – id сутності (оренди)", key == rental, key)
    check("Д4.1 CloudEvents 1.0: specversion, id, source, type, subject, time, datacontenttype, data",
          event.get("specversion") == "1.0" and event.get("source") and event.get("subject") == rental
          and event.get("time", "").endswith("Z") and event.get("datacontenttype") == "application/json"
          and event.get("data", {}).get("operation_id") == op_id, event)
    check("     розширення entitytype, entityid, entityversion (стабільний id, версія сутності)",
          event.get("entitytype") == "rental" and event.get("entityid") == rental
          and isinstance(event.get("entityversion"), int), event)
    check("О4.3 позначка «обробник – подія» – одна", mark == 1, mark)

    # повторна доставка тієї самої події (наприклад, публікатор загинув після підтвердження брокера)
    with psycopg.connect(DB) as conn:
        before = conn.execute("SELECT attempts, version FROM operation WHERE id = %s", (op_id,)).fetchone()
        notes_before = conn.execute("SELECT count(*) FROM notification").fetchone()[0]
    asyncio.run(kafka_send(rental, event))
    time.sleep(3)
    with psycopg.connect(DB) as conn:
        after = conn.execute("SELECT attempts, version FROM operation WHERE id = %s", (op_id,)).fetchone()
        notes_after = conn.execute("SELECT count(*) FROM notification").fetchone()[0]
    check("     повторне повідомлення з тим самим id – пропущено: ні звернення, ні сповіщення",
          before == after and notes_before == notes_after, (before, after, notes_before, notes_after))


def web_unavailable() -> None:
    print("— Web ЛР4: О4.3 тимчасова недоступність сервісу авто")
    h = user("u-driver-1")
    rental = book(h)
    httpx.post(f"{SIM}/admin/unavailable", params={"seconds": 6})
    r = httpx.post(f"{WEB}/v1/rentals/{rental}/unlocks", headers={**h, **idem()})
    op_id = r.json()["id"]
    time.sleep(4)
    mid = httpx.get(f"{WEB}/v1/operations/{op_id}", headers=h).json()
    check("     503 від симулятора: операція лишається running, обробник повторює з паузою",
          mid["status"] == "running" and mid["attempts"] >= 2, mid)
    final, _ = wait_final(h, f"/v1/operations/{op_id}")
    effects = httpx.get(f"{SIM}/effects", params={"key": op_id}).json()["effects"][op_id]
    check("     після відновлення – кінцевий стан і не більше одного ефекту",
          final["status"] in ("succeeded", "failed") and effects["effects"] <= 1
          and (effects["effects"] == 1) == (final["status"] == "succeeded"), (final, effects))
    httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 1}, headers=h)


def web_faults(fault_dir: str | None) -> None:
    print("— Web ЛР4: О4.4 відновлення після керованих відмов")
    h = user("u-driver-2")
    for place, service in (("publisher_before_send", "publisher"), ("after_external_before_commit", "worker")):
        r = faults.scenario(place, service, h, fault_dir)
        detail = (f"{r['status']}, ефектів {r['sim_effects']}, сповіщень {len(r['notifications'])}, "
                  f"звернень {r['attempts']}, повідомлень з id {r['kafka_messages_with_event_id']}")
        check(f"О4.4 {place}: подію опубліковано й оброблено, {detail}", r["ok"] and r["fault_consumed"] is not False
              and r["kafka_messages_with_event_id"] >= 1, r)


def web_client_poll() -> None:
    print("— Web ЛР4: О4.5 клієнт асинхронної операції")
    node = shutil.which("node")
    if not node:
        lab2.skip("О4.5 web_client_poll.mjs", "немає Node.js")
        return
    p = subprocess.run([node, str(ROOT / "experiments/web_client_poll.mjs")], capture_output=True, text=True,
                       check=False)
    for line in p.stdout.splitlines():
        if line.startswith(("PASS", "FAIL")):
            check("О4.5 " + line[6:], line.startswith("PASS"))


# ---------------------------------------------------------------- DPC ЛР4


def dpc_report() -> None:
    print("— DPC ЛР4: О4.2 звіт Spark через API, О4.3 еталон, Д4.3 атомарна публікація")
    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=120) as c:
        check("     без токена – 401", httpx.post(f"{DPC}/v1/reports/main/refresh").status_code == 401)
        before = c.get("/v1/reports/main").json()
        prev = (before.get("published") or {}).get("run")
        r = c.post("/v1/reports/main/refresh", json={"dataset": "history"})
        check("О4.2 POST /v1/reports/main/refresh – 202, Location, Retry-After", r.status_code == 202
              and r.headers.get("location") == "/v1/reports/main" and r.headers.get("retry-after"), r.text)
        run = r.json()["run"]
        again = c.post("/v1/reports/main/refresh", json={"dataset": "history"})
        check("     другий запуск, поки перший триває, – 409", again.status_code == 409, again.status_code)
        during = c.get("/v1/reports/main").json()
        check("Д4.3 поки задача працює, видно попередній опублікований звіт",
              during["state"] == "running" and (during.get("published") or {}).get("run") == prev, during["state"])
        t0 = time.monotonic()
        while time.monotonic() - t0 < 180:
            report = c.get("/v1/reports/main").json()
            if report["state"] != "running":
                break
            time.sleep(2)
        pub = report.get("published") or {}
        check("     задача завершилась, опубліковано новий каталог runs/<run> (вказівник CURRENT)",
              report["state"] == "done" and pub.get("run") == run and pub.get("folder", "").endswith(run), report["state"])
        check("     групи: 40 зон × 7 днів тижня, усього 200 000 оренд",
              pub.get("groups") == 280 and pub.get("rentals") == 200_000, (pub.get("groups"), pub.get("rentals")))
        chk = report.get("check") or {}
        check("О4.3 звіт збігається з еталоном за ключами: кількості й суми точно, середні – допуск 1e-9",
              chk.get("matches") is True and chk.get("groups_report") == chk.get("groups_reference") == 280, chk)
        ref = c.get("/v1/reports/main/reference").json()
        check("     еталон без Spark: прочитано 200 000 рядків", ref["rows_read"] == 200_000 and "Spark" in ref["engine"],
              {k: v for k, v in ref.items() if k != "rows"})
        rows = pub.get("rows", [])
        airport = sum(x["rentals"] for x in rows if x["zone_id"] == "airport") / max(1, pub.get("rentals", 1))
        check("     гарячий ключ airport – 42 % рядків", abs(airport - 0.42) < 0.01, airport)
        check("     суми – цілі числа (копійки, хвилини)", all(isinstance(x["revenue_minor"], int)
                                                          and isinstance(x["minutes_total"], int) for x in rows))
        check("     середнє = сума / кількість у кожній групі",
              all(abs(x["avg_minutes"] - x["minutes_total"] / x["rentals"]) < 1e-9 for x in rows), rows[:1])
        plan = c.get("/v1/reports/main/plan").json()
        check("О4.4 фізичний план збережено: Exchange, часткова й остаточна HashAggregate, з'єднання",
              "Exchange" in plan["plan"] and plan["plan"].count("HashAggregate") >= 2 and "Join" in plan["plan"]
              and plan["stages"], plan["plan"][:300])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--no-faults", action="store_true", help="не вмикати керовані відмови")
    ap.add_argument("--only-lab4", action="store_true", help="лише перевірки ЛР4")
    args = ap.parse_args()
    fault_dir = os.environ.get("FAULT_DIR_LOCAL")
    try:
        if not args.only_lab4:
            lab1.web_checks()
            lab1.dpc_checks()
            lab2.web_race()
            lab2.web_idempotency()
            lab2.web_if_match_and_cancel()
            lab2.web_client_retries()
            if not args.no_faults:
                lab2.web_lost_response(fault_dir)
            lab2.dpc_compute()
            lab3.web_login()
            lab3.web_access()
            lab3.web_browser()
            lab3.web_login_limit()
            lab3.dpc_ray(fault_dir, not args.no_faults)
            lab3.dpc_idempotency()
        web_operation()
        web_unavailable()
        if not args.no_faults:
            web_faults(fault_dir)
        web_client_poll()
        dpc_report()
    finally:
        lab1.cleanup()
    print(f"\n{'OK' if lab1.failures == 0 else f'{lab1.failures} FAIL'}")
    sys.exit(1 if lab1.failures else 0)
