"""Заповнення нових стовпців порціями (ЛР6 Web, О6.1, крок 2): `python -m app.backfill_insurance`.

Оренди, записані попередньою версією сервера, мають insured = NULL, а завершені – ще й
insurance_minor = NULL. Їх заповнюємо значеннями «без страхування»: insured = false, insurance_minor = 0.
Ці оренди створено без вибору, тож інших значень у них бути не може – сума не змінюється.

Чому порціями, а не одним UPDATE: один UPDATE усієї таблиці тримав би блокування всіх рядків до
кінця й заважав би бронюванням. Порція – BACKFILL_BATCH рядків (типово 500) в окремій короткій
транзакції; рядки, які зараз змінює запит, пропускаються (FOR UPDATE SKIP LOCKED) і потрапляють у
наступний прохід; між порціями – пауза BACKFILL_PAUSE_S. Повторний запуск безпечний: умова
«IS NULL» вибирає лише незаповнене.

Поки працює екземпляр попередньої версії, нові рядки з NULL з'являються знову, тому команда
наприкінці повторно рахує NULL і друкує, чи можна вмикати прапорець і виконувати скорочення (013).
"""

import asyncio
import sys
import time

import psycopg
from psycopg.rows import dict_row

from . import config
from .jsonlog import log


async def _batch(conn: psycopg.AsyncConnection, batch: int) -> int:
    async with conn.transaction():
        cur = await conn.execute(
            """
            WITH portion AS (
              SELECT id FROM rental
              WHERE insured IS NULL OR (status = 'finished' AND insurance_minor IS NULL)
              ORDER BY id LIMIT %s FOR UPDATE SKIP LOCKED
            )
            UPDATE rental r SET insured = coalesce(r.insured, false),
                   insurance_minor = CASE WHEN r.status = 'finished' THEN coalesce(r.insurance_minor, 0)
                                          ELSE r.insurance_minor END
            FROM portion WHERE r.id = portion.id
            """,
            (batch,),
        )
        return cur.rowcount


async def main() -> int:
    batch = config.BACKFILL_BATCH
    pause = config.BACKFILL_PAUSE_S
    started = time.perf_counter()
    total = portions = 0
    async with await psycopg.AsyncConnection.connect(config.DATABASE_URL, row_factory=dict_row,
                                                     autocommit=True) as conn:
        while True:
            n = await _batch(conn, batch)
            if n == 0:
                break
            total += n
            portions += 1
            log("backfill.portion", rows=n, total=total)
            await asyncio.sleep(pause)
        cur = await conn.execute(
            "SELECT count(*) AS left FROM rental"
            " WHERE insured IS NULL OR (status = 'finished' AND insurance_minor IS NULL)")
        left = (await cur.fetchone())["left"]
    log("backfill.done", rows=total, portions=portions, left=left,
        seconds=round(time.perf_counter() - started, 2))
    print(f"backfilled {total} rows in {portions} portions of <= {batch}; rows still to fill: {left}")
    if left:
        print("rows with NULL remain: an instance of the previous version may still be writing - do not enable the flag")
        return 1
    print("ok: the flag rental-insurance may be enabled (python -m app.flags on), then migration 013 may run")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
