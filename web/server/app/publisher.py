"""Публікатор таблиці вихідних подій (ЛР4 Web, О4.2) – окремий процес: `python -m app.publisher`.

Цикл: транзакція -> порція неопублікованих рядків outbox у порядку запису з
FOR UPDATE SKIP LOCKED -> надсилання кожної події в domain-events з acks=all (send повертається,
коли брокер зберіг повідомлення) -> published_at = now() -> COMMIT.
ЛР5: тема береться з рядка (outbox.topic): сповіщення й сигнал виходу – у notifications з ключем
id користувача (усі сповіщення одного користувача – в одній партиції, у порядку позицій).

Відмови:
  * загибель до надсилання (fault publisher_before_send) або до COMMIT – транзакція відкочується,
    рядки лишаються неопублікованими й після перезапуску надсилаються знову з тим самим id;
  * загибель після підтвердження брокера, але до COMMIT – подія надійде в брокер двічі з ТИМ САМИМ
    id; обробник упізнає повтор за парою (обробник, id події). Тобто доставка «щонайменше один раз».
SKIP LOCKED дає змогу запустити кілька публікаторів без подвійного захоплення рядків; порядок
подій однієї оренди гарантується лише з одним публікатором (так у compose.yaml).
"""

import asyncio

from aiokafka import AIOKafkaProducer

from . import background, broker, config, db, events
from .faults import fault
from .jsonlog import log


async def publish_batch(producer: AIOKafkaProducer) -> int:
    async with db.connection() as conn, conn.transaction():
        cur = await conn.execute(
            "SELECT * FROM outbox WHERE published_at IS NULL ORDER BY seq LIMIT %s FOR UPDATE SKIP LOCKED",
            (config.OUTBOX_BATCH,),
        )
        rows = await cur.fetchall()
        if not rows:
            return 0

        fault("publisher_before_send")  # О4.4: процес гине, коли рядки вже взято, але нічого не надіслано
        for row in rows:
            await broker.send(producer, row["topic"], row["entity_id"], events.cloudevent(row),
                              headers={"content-type": events.CONTENT_TYPE, "ce_type": row["type"]})
        # усі send повернулися – брокер підтвердив кожне повідомлення; лише тепер позначка
        await conn.execute("UPDATE outbox SET published_at = now() WHERE seq = ANY(%s)", ([r["seq"] for r in rows],))
    for row in rows:
        log("outbox.published", event_id=str(row["id"]), type=row["type"], key=row["entity_id"], topic=row["topic"])
    return len(rows)


async def main(stop: asyncio.Event) -> None:
    await db.open_pool(size=2)
    producer = None
    try:
        while not stop.is_set():
            try:
                if producer is None:
                    producer = await broker.start_producer()
                sent = await publish_batch(producer)
            except Exception as exc:  # noqa: BLE001 - брокер чи база недоступні: транзакцію відкочено, пробуємо далі
                log("outbox.publish_failed", error=type(exc).__name__, detail=str(exc)[:200])
                sent = 0
                await asyncio.sleep(1.0)
            if sent < config.OUTBOX_BATCH:
                try:
                    await asyncio.wait_for(stop.wait(), timeout=config.OUTBOX_POLL_S)
                except TimeoutError:
                    pass
    finally:
        if producer is not None:
            await producer.stop()
        await db.close_pool()


if __name__ == "__main__":
    background.run(main)
