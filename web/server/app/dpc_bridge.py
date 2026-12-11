"""Передавання старту оренди в DPC (спільний проєкт, ЛР5) – окремий процес: `python -m app.dpc_bridge`.

Картка C08, розділ 6: Web бронює конкретне авто й передає команду початку оренди в DPC;
лічильник орендованих авто зони (zone_cars.rented) змінює тільки DPC.

Подія rental.started (тема domain-events, група споживачів dpc-bridge) -> POST /v1/rental-starts
частини DPC з command_id = rental_id і Idempotency-Key = rental_id; подія rental.finished ->
POST /v1/rental-starts/{rental_id}/end (DPC звільняє авто зони, повтор нічого не змінює). Зміщення підтверджується лише
після остаточної відповіді DPC (202 – прийнято, 200 – цю команду вже прийнято раніше).
  * 429, 5xx, обрив, тайм-аут – повтор із паузою (експонента з випадковістю, не менша за
    Retry-After) з ТИМ САМИМ command_id: повторна передача зберігає ідентифікатор операції,
    тож DPC не застосує старт удруге;
  * 409 rental-start-pending (старт ще в черзі DPC) – теж повтор;
  * 404 / 409 / 422 – предметна відмова DPC (інший зміст під тим самим id, невідома зона): у журнал,
    повідомлення підтверджується, повтор нічого не змінить.
Повторна доставка події (перезапуск між відповіддю DPC і підтвердженням зміщення) дає ще один
POST з тим самим command_id – DPC відповідає 200 без другого запису.
"""

import asyncio
import json
import random
from typing import Any

import httpx
from aiokafka.structs import ConsumerRecord

from . import background, broker, config, events
from .jsonlog import log


class Stopping(Exception):
    """SIGTERM під час повторів: виходимо без підтвердження повідомлення."""


_stop: asyncio.Event | None = None
_client: httpx.AsyncClient | None = None


async def send(kind: str, command_id: str, path: str, body: dict[str, Any] | None) -> int:
    """POST у DPC до остаточної відповіді; тимчасові відмови – повтор із тим самим command_id."""
    assert _client is not None and _stop is not None
    headers = {"Authorization": f"Bearer {config.DPC_TOKEN}"}
    if body is not None:
        headers["Idempotency-Key"] = command_id
    pause = 0.5
    while True:
        retry_after = 0.0
        try:
            r = await _client.post(f"{config.DPC_URL}{path}", json=body, timeout=5.0, headers=headers)
            if r.status_code in (200, 202):
                log(f"dpc.{kind}_submitted", rental_id=command_id, status=r.status_code, reply=r.json())
                return r.status_code
            pending = r.status_code == 409 and "rental-start-pending" in r.text  # старт ще в черзі DPC
            if r.status_code in (404, 409, 422) and not pending:
                log(f"dpc.{kind}_refused", rental_id=command_id, status=r.status_code, detail=r.text[:200])
                return r.status_code
            retry_after = float(r.headers.get("Retry-After") or 0)
            log("dpc.unavailable", rental_id=command_id, status=r.status_code)
        except httpx.TransportError as exc:
            log("dpc.unavailable", rental_id=command_id, error=type(exc).__name__)
        wait = max(retry_after, random.uniform(0, pause))
        pause = min(pause * 2, config.DPC_RETRY_MAX_S)
        try:
            await asyncio.wait_for(_stop.wait(), timeout=wait)
            raise Stopping
        except TimeoutError:
            pass


async def handle(record: ConsumerRecord) -> None:
    try:
        event = events.parse(json.loads(record.value))
    except (ValueError, TypeError) as exc:
        log("event.invalid", partition=record.partition, offset=record.offset, error=str(exc)[:200])
        return
    data = event["data"]
    if event["type"] == "rental.started" and data.get("zone"):
        await send("start", data["rental_id"], "/v1/rental-starts", {
            "command_id": data["rental_id"], "car_id": data["car_id"], "driver_id": data["user_id"],
            "zone": data["zone"]})
    elif event["type"] == "rental.finished":
        # завершення активної оренди звільняє авто зони в DPC (той самий command_id)
        await send("end", data["rental_id"], f"/v1/rental-starts/{data['rental_id']}/end", None)


async def main(stop: asyncio.Event) -> None:
    global _stop, _client
    _stop = stop
    _client = httpx.AsyncClient()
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
                consumer.result()
    except Stopping:
        pass
    finally:
        consumer.cancel()
        stopper.cancel()
        await asyncio.gather(consumer, return_exceptions=True)
        await _client.aclose()


if __name__ == "__main__":
    background.run(main)
