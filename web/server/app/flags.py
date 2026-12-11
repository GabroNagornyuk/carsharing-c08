"""Прапорці функцій (ЛР6 Web, О6.1): таблиця feature_flag у спільній базі.

Обидва екземпляри (app-a, app-b) читають прапорець у тій самій транзакції, що й предметна зміна,
тож після перемикання наступний запит на будь-якому екземплярі бачить нове значення без перезапуску.

Перемикання – окрема команда, а не маршрут API:

    docker compose exec app-a python -m app.flags                       # стан прапорців і даних
    docker compose exec app-a python -m app.flags on rental-insurance    # увімкнути після перевірки даних
    docker compose exec app-a python -m app.flags off rental-insurance   # повернутися до поведінки без страхування

`on` перевіряє дані: якщо є оренди з insured IS NULL (заповнення не завершено або ще пише екземпляр
попередньої версії), прапорець не вмикається. `off` показує, скільки незавершених оренд зі страхуванням
лишилось: поки їх більше нуля, повернення попередньої версії сервера неможливе (README, «Web · ЛР6»).
"""

import asyncio
import sys
from typing import Any

import psycopg
from psycopg.rows import dict_row

from . import config

INSURANCE = "rental-insurance"


async def enabled(conn: Any, name: str) -> bool:
    """Значення прапорця в поточній транзакції conn; немає рядка – вимкнено."""
    cur = await conn.execute("SELECT enabled FROM feature_flag WHERE name = %s", (name,))
    row = await cur.fetchone()
    return bool(row and row["enabled"])


async def _state(conn: psycopg.AsyncConnection) -> dict[str, Any]:
    cur = await conn.execute("SELECT name, enabled, updated_at, updated_by FROM feature_flag ORDER BY name")
    flags = await cur.fetchall()
    cur = await conn.execute(
        """
        SELECT count(*) FILTER (WHERE insured IS NULL) AS not_backfilled,
               count(*) FILTER (WHERE status = 'finished' AND insurance_minor IS NULL) AS finished_not_backfilled,
               count(*) FILTER (WHERE insured AND status IN ('held', 'active')) AS open_insured
        FROM rental
        """
    )
    return {"flags": flags, **(await cur.fetchone())}


async def main(argv: list[str]) -> int:
    async with await psycopg.AsyncConnection.connect(config.DATABASE_URL, row_factory=dict_row) as conn:
        if argv and argv[0] in ("on", "off"):
            name = argv[1] if len(argv) > 1 else INSURANCE
            turn_on = argv[0] == "on"
            async with conn.transaction():
                state = await _state(conn)
                if turn_on and (state["not_backfilled"] or state["finished_not_backfilled"]):
                    print(f"refused: {state['not_backfilled']} rentals with insured IS NULL, "
                          f"{state['finished_not_backfilled']} finished without insurance_minor; "
                          "run python -m app.backfill_insurance (and make sure no old instance is running)")
                    return 1
                cur = await conn.execute(
                    "UPDATE feature_flag SET enabled = %s, updated_at = now(), updated_by = %s WHERE name = %s"
                    " RETURNING name",
                    (turn_on, config.INSTANCE, name),
                )
                if await cur.fetchone() is None:
                    print(f"unknown flag {name!r}")
                    return 1
            print(f"{name}: {'on' if turn_on else 'off'}")
        state = await _state(conn)
        for f in state["flags"]:
            print(f"flag {f['name']}: {'on' if f['enabled'] else 'off'} (changed {f['updated_at']:%Y-%m-%d %H:%M:%S} "
                  f"by {f['updated_by'] or '-'})")
        print(f"rentals with insured IS NULL: {state['not_backfilled']}; finished without insurance_minor: "
              f"{state['finished_not_backfilled']}; open insured rentals: {state['open_insured']}")
        if state["open_insured"]:
            print("previous server version must NOT be started while open insured rentals exist")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main(sys.argv[1:])))
