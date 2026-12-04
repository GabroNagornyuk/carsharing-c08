# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "websockets>=15", "aiokafka>=0.12"]
# ///
"""Дослід О5.2 Web: доставка через два шлюзи двом клієнтам одного користувача.

    uv run experiments/web_ws_delivery.py --rounds 3

Водій u-driver-2 входить двічі (два пристрої, дві сесії). Клієнт A підключається напряму до
gateway-a (:8091), клієнт B – до gateway-b (:8092); квитки – через nginx. Кожен раунд: бронювання
вільного авто -> розблокування (довга операція ЛР4) -> обидва клієнти мають отримати сповіщення
(car.unlocked або unlock.rejected) з тією самою позицією НАЖИВО, не з історії.
Наприкінці той самий запис Kafka з теми notifications надсилається вдруге (як після загибелі
публікатора між підтвердженням брокера й COMMIT): обидва шлюзи доставляють його ще раз, а
клієнти не застосовують повтор (лічильник duplicates, кількість застосованих не змінюється).
"""

import argparse
import asyncio
import json
import os
import sys
import time
from pathlib import Path

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

sys.path.insert(0, str(Path(__file__).parent))
from common import WEB, idem, login  # noqa: E402
from ws_feed import Feed  # noqa: E402

GW_A = os.environ.get("GATEWAY_A_URL", "http://localhost:8091")
GW_B = os.environ.get("GATEWAY_B_URL", "http://localhost:8092")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")


def free_car(h: dict) -> str:
    for zone in ("center", "podil", "airport"):
        items = httpx.get(f"{WEB}/v1/cars", params={"zone": zone}, headers=h).json()["items"]
        if items:
            return items[0]["id"]
    raise SystemExit("немає вільних авто")


async def unlock_round(h: dict) -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        r = await c.post(f"{WEB}/v1/rentals", json={"car_id": free_car(h)}, headers={**h, **idem()})
        assert r.status_code == 201, r.text
        rental = r.json()["id"]
        r = await c.post(f"{WEB}/v1/rentals/{rental}/unlocks", headers={**h, **idem()})
        assert r.status_code == 202, r.text
        loc = r.headers["Location"]
        t0 = time.monotonic()
        while time.monotonic() - t0 < 90:
            op = (await c.get(f"{WEB}{loc}", headers=h)).json()
            if op["status"] in ("succeeded", "failed"):
                break
            await asyncio.sleep(1)
        if op["status"] == "succeeded":  # звільнити авто для наступних раундів
            await c.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 3}, headers={**h, **idem()})
        return {"rental_id": rental, "operation": op["status"]}


async def replay_last_notification(user_id: str) -> int:
    """Надіслати вдруге останній запис теми notifications цього користувача (той самий id події)."""
    consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA, enable_auto_commit=False)
    await consumer.start()
    last = None
    try:
        parts = [TopicPartition("notifications", p) for p in range(3)]  # 3 партиції (broker-init у compose.yaml)
        consumer.assign(parts)
        ends = await consumer.end_offsets(parts)
        for tp in parts:
            consumer.seek(tp, 0)
        for tp in parts:
            while await consumer.position(tp) < ends[tp]:
                batch = await consumer.getmany(tp, timeout_ms=1000)
                for rec in batch.get(tp, []):
                    ev = json.loads(rec.value)
                    if ev["data"].get("user_id") == user_id and ev["type"] != "session.revoked":
                        if last is None or ev["data"]["position"] > json.loads(last.value)["data"]["position"]:
                            last = rec
    finally:
        await consumer.stop()
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA, acks="all")
    await producer.start()
    try:
        await producer.send_and_wait("notifications", key=last.key, value=last.value, headers=list(last.headers))
    finally:
        await producer.stop()
    return json.loads(last.value)["data"]["position"]


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--out", default="results/web-o5.2-two-gateways.json")
    args = ap.parse_args()

    ca = {"Cookie": f"session={login('driver2')}"}
    cb = {"Cookie": f"session={login('driver2')}"}
    a, b = Feed(WEB, ca, GW_A), Feed(WEB, cb, GW_B)
    await a.start()
    await b.start()
    print(f"клієнт A -> {a.instance}, клієнт B -> {b.instance}; застосовано з історії {a.last}")

    rounds = []
    for i in range(args.rounds):
        before_a, before_b = a.from_history, b.from_history
        target = a.last + 1
        res = await unlock_round(ca)
        ok_a, ok_b = await a.wait_position(target, 20), await b.wait_position(target, 20)
        item_a, item_b = a.applied.get(target), b.applied.get(target)
        row = {**res, "position": target, "client_a": ok_a, "client_b": ok_b,
               "kind": item_a and item_a.get("kind", item_a.get("type")),
               "same_notification": bool(item_a and item_b and item_a["id"] == item_b["id"]),
               "live_a": a.from_history == before_a, "live_b": b.from_history == before_b}
        rounds.append(row)
        print(f"раунд {i + 1}: {row}")

    applied_before = (len(a.applied), len(b.applied))
    pos = await replay_last_notification("u-driver-2")
    await asyncio.sleep(3)
    replay = {"replayed_position": pos, "duplicates_a": a.duplicates, "duplicates_b": b.duplicates,
              "applied_unchanged": (len(a.applied), len(b.applied)) == applied_before}
    print(f"повтор запису Kafka: {replay}")
    await a.close()
    await b.close()

    out = {"gateways": {"client_a": a.instance, "client_b": b.instance}, "rounds": rounds, "replay": replay,
           "ok": all(r["client_a"] and r["client_b"] and r["same_notification"] and r["live_a"] and r["live_b"]
                     for r in rounds) and replay["applied_unchanged"] and replay["duplicates_a"] >= 1
           and replay["duplicates_b"] >= 1 and a.instance != b.instance}
    Path(args.out).write_text(json.dumps(out, ensure_ascii=False, indent=2))
    print(("PASS" if out["ok"] else "FAIL") + f" -> {args.out}")


if __name__ == "__main__":
    asyncio.run(main())
