"""Обробник подій (ЛР4 Web, О4.3) – окремий процес: `python -m app.worker` (група споживачів worker).

Подія unlock.requested -> звернення до симулятора «сервіс авто» (POST /unlock) з ключем
Idempotency-Key = id операції та обмеженим часом очікування -> ОДНА транзакція:
позначка (обробник, подія), стан операції, оренда held -> active, подія rental.started,
сповіщення користувачу (з ЛР5 – із позицією стрічки й вихідною подією в notifications,
notifications.notify). Зміщення в Kafka підтверджується лише після COMMIT (broker.consume).

Зовнішню дію виконує симулятор; локальна транзакція її не охоплює. Тому після загибелі між
відповіддю симулятора й COMMIT (fault after_external_before_commit) подія надійде знову,
обробник звернеться з ТИМ САМИМ ключем і отримає збережений результат – другого
розблокування не буде (одна оренда на команду).

Три результати постачальника:
  accepted          -> succeeded, оренда active, сповіщення car.unlocked;
  rejected          -> failed з причиною (предметне правило: посвідчення не підтверджено),
                       оренда лишається held, ефекту немає, сповіщення unlock.rejected;
  503 / тайм-аут    -> тимчасова недоступність: повтор із паузою (експонента з випадковістю,
                       не менша за Retry-After), операція лишається running.
"""

import asyncio
import json
import random
from typing import Any

import httpx
from aiokafka.structs import ConsumerRecord
from psycopg.types.json import Jsonb

from . import background, broker, config, db, events, notifications
from .faults import fault
from .jsonlog import log

HANDLER = "unlock-handler"


class Stopping(Exception):
    """SIGTERM під час повторів: виходимо без підтвердження повідомлення."""


_stop: asyncio.Event | None = None
_client: httpx.AsyncClient | None = None


async def call_external(op_id: str, body: dict[str, Any]) -> dict[str, Any]:
    """Остаточний результат постачальника (accepted | rejected); тимчасові відмови повторюються."""
    assert _client is not None and _stop is not None
    pause = 0.5
    while True:
        async with db.connection() as conn:
            await conn.execute("UPDATE operation SET attempts = attempts + 1 WHERE id = %s", (op_id,))
        retry_after = 0.0
        try:
            r = await _client.post(config.EXTERNAL_URL + config.EXTERNAL_ROUTE, json=body,
                                   headers={"Idempotency-Key": op_id}, timeout=config.EXTERNAL_TIMEOUT_S)
            if r.status_code == 200 and r.json().get("status") in ("accepted", "rejected"):
                return r.json()
            if r.status_code < 500:
                raise RuntimeError(f"external refused the request: {r.status_code} {r.text[:200]}")
            retry_after = float(r.headers.get("Retry-After") or 0)
            log("external.unavailable", operation_id=op_id, status=r.status_code)
        except httpx.TransportError as exc:  # тайм-аут, відмова з'єднання: результат невідомий – повтор тим самим ключем
            log("external.unavailable", operation_id=op_id, error=type(exc).__name__)
        wait = max(retry_after, random.uniform(0, pause))
        pause = min(pause * 2, config.EXTERNAL_RETRY_MAX_S)
        try:
            await asyncio.wait_for(_stop.wait(), timeout=wait)
            raise Stopping
        except TimeoutError:
            pass


async def process_unlock(event: dict[str, Any]) -> None:
    event_id, data = event["id"], event["data"]
    op_id = data["operation_id"]

    async with db.connection() as conn:
        cur = await conn.execute("SELECT 1 FROM processed_message WHERE handler = %s AND event_id = %s",
                                 (HANDLER, event_id))
        if await cur.fetchone() is not None:
            log("event.duplicate", event_id=event_id, operation_id=op_id)
            return
        await conn.execute(
            "UPDATE operation SET status = 'running', version = version + 1, updated_at = now()"
            " WHERE id = %s AND status = 'pending'", (op_id,))

    outcome = await call_external(op_id, {
        "operation_id": op_id, "rental_id": data["rental_id"], "car_id": data["car_id"], "driver_id": data["user_id"],
    })
    log("external.final", operation_id=op_id, status=outcome["status"])
    fault("after_external_before_commit")  # О4.4: дію виконано в симуляторі, результат не зафіксовано

    async with db.connection() as conn, conn.transaction():
        cur = await conn.execute(
            "INSERT INTO processed_message (handler, event_id) VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING 1",
            (HANDLER, event_id))
        if await cur.fetchone() is None:  # ту саму подію щойно зафіксував інший екземпляр обробника
            return
        cur = await conn.execute("SELECT * FROM operation WHERE id = %s FOR UPDATE", (op_id,))
        op = await cur.fetchone()
        if op is None or op["status"] in ("succeeded", "failed"):
            return
        cur = await conn.execute("SELECT * FROM rental WHERE id = %s FOR UPDATE", (data["rental_id"],))
        rental = await cur.fetchone()

        if outcome["status"] == "accepted" and rental["status"] == "held":
            cur = await conn.execute(
                "UPDATE rental SET status = 'active', started_at = now(), version = version + 1"
                " WHERE id = %s RETURNING *", (rental["id"],))
            rental = await cur.fetchone()
            result = {"rental_id": rental["id"], "car_id": rental["car_id"], "rental_status": "active",
                      "started_at": rental["started_at"].isoformat(), "effect_id": outcome["effect_id"]}
            await conn.execute(
                "UPDATE operation SET status = 'succeeded', result = %s, version = version + 1, updated_at = now()"
                " WHERE id = %s", (Jsonb(result), op_id))
            cur = await conn.execute("SELECT zone_id FROM car WHERE id = %s", (rental["car_id"],))
            zone = (await cur.fetchone())["zone_id"]
            # zone (ЛР5): за цією подією dpc_bridge передає команду старту оренди в DPC
            await events.add(conn, "rental.started", "rental", rental["id"], rental["version"], {
                "rental_id": rental["id"], "car_id": rental["car_id"], "user_id": rental["user_id"], "zone": zone,
                "started_at": result["started_at"], "operation_id": op_id})
            await notifications.notify(conn, rental["user_id"], "car.unlocked", {**result, "operation_id": op_id}, event_id)
        else:
            if outcome["status"] == "accepted":  # не мало б статися: оренда під захистом незавершеної операції
                error = {"code": "rental-not-held", "reason": f"rental is {rental['status']}"}
            else:
                error = {"code": "unlock-rejected", "reason": outcome.get("reason", "rejected by the car service")}
            await conn.execute(
                "UPDATE operation SET status = 'failed', error = %s, version = version + 1, updated_at = now()"
                " WHERE id = %s", (Jsonb(error), op_id))
            await notifications.notify(conn, rental["user_id"], "unlock.rejected",
                         {"operation_id": op_id, "rental_id": rental["id"], **error}, event_id)
    log("operation.finished", operation_id=op_id, outcome=outcome["status"], event_id=event_id)


async def process_finished(event: dict[str, Any]) -> None:
    """ЛР6: сповіщення водію про суму завершеної оренди, зокрема частину за страхування.

    О6.2 – обидві схеми події rental.finished: v2 (dataschema …:v2) має insured і insurance_minor;
    v1 (без dataschema – записана попередньою версією сервера, може ще лежати в брокері) їх не має:
    оренда без страхування, insurance_minor = 0. Розбір v1 не видаляється, доки такі події можуть бути в темі.
    """
    data = event["data"]
    version = events.schema_version(event)
    insured = bool(data.get("insured")) if version >= 2 else False
    insurance_minor = int(data.get("insurance_minor") or 0) if version >= 2 else 0
    payload = {"rental_id": data["rental_id"], "car_id": data["car_id"], "km": data["km"],
               "amount_minor": data["amount_minor"], "currency": data["currency"],
               "insured": insured, "insurance_minor": insurance_minor, "schema_version": version}
    async with db.connection() as conn, conn.transaction():
        created = await notifications.notify(conn, data["user_id"], "rental.finished", payload, event["id"])
    log("rental.finished_notified", rental_id=data["rental_id"], schema_version=version,
        duplicate=created is None, event_id=event["id"])


async def handle(record: ConsumerRecord) -> None:
    try:
        event = events.parse(json.loads(record.value))
    except (ValueError, TypeError) as exc:
        # без Д4.4 карантину немає: несумісне повідомлення лише записуємо в журнал і пропускаємо
        log("event.invalid", partition=record.partition, offset=record.offset, error=str(exc)[:200])
        return
    if event["type"] == "unlock.requested":
        await process_unlock(event)
    elif event["type"] == "rental.finished":
        await process_finished(event)


async def main(stop: asyncio.Event) -> None:
    global _stop, _client
    _stop = stop
    _client = httpx.AsyncClient()
    await db.open_pool(size=3)
    consumer = asyncio.create_task(broker.consume(config.EVENTS_TOPIC, config.GROUP_ID, handle, stop))
    stopper = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait({consumer, stopper}, return_when=asyncio.FIRST_COMPLETED)
        if consumer in done:
            consumer.result()
        else:
            # ЛР6, О6.3: SIGTERM – нових подій не беремо, поточну доводимо до COMMIT і підтвердження
            # (не довше HANDLER_DRAIN_S); не встигли – зміщення не підтверджено, подія прийде знову
            log("handler.draining", timeout_s=config.HANDLER_DRAIN_S)
            await asyncio.wait({consumer}, timeout=config.HANDLER_DRAIN_S)
            if consumer.done():
                consumer.result()  # помилка споживача – процес завершується, Docker його перезапустить
    except Stopping:
        pass
    finally:
        consumer.cancel()
        stopper.cancel()
        await asyncio.gather(consumer, return_exceptions=True)
        await _client.aclose()
        await db.close_pool()


if __name__ == "__main__":
    background.run(main)
