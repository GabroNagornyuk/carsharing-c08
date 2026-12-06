"""Головна операція C08: POST /v1/rentals – забронювати автомобіль на HOLD_MINUTES хвилин.

Перевірка й зміна ресурсу та запис оренди – в одній транзакції; відповідь 201 – після фіксації.
Інваріант 1 (авто в одній незавершеній оренді) тримає блокування рядка car (FOR UPDATE) і,
як остання лінія, частковий унікальний індекс rental_one_open_per_car.
Інваріант 2 (авто на обслуговуванні не бронюється) перевіряється під тим самим блокуванням.

ЛР2: заголовок Idempotency-Key обов'язковий; ключ, відбиток тіла й відповідь фіксуються в тій
самій транзакції, що й оренда (idempotency.py). Чому блокування рядка, а не умовний запис чи
SERIALIZABLE – у README, розділ «Web · ЛР2».
"""

import re
import uuid
from datetime import timedelta
from typing import Annotated, Any

import psycopg
from fastapi import APIRouter, Depends, Header, Request, Response
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from . import config, db, events, idempotency
from .problems import Problem
from .users import User, current_user

router = APIRouter(prefix="/v1")


def _json_int(value: Any) -> Any:
    """Ціле за JSON Schema: 7 і 7.0 – так; "7" чи true – ні (pydantic без цього їх перетворює)."""
    if isinstance(value, bool | str):
        raise ValueError("must be a JSON integer")  # noqa: TRY004 - pydantic перетворює на 422 лише ValueError
    return value


JsonInt = Annotated[int, BeforeValidator(_json_int)]


class RentalCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    car_id: str = Field(min_length=1, max_length=64)


def rental_json(row: dict[str, Any]) -> dict[str, Any]:
    amount = None
    if row["amount_minor"] is not None:
        amount = {"amount_minor": row["amount_minor"], "currency": row["currency"]}
    return {
        "id": row["id"],
        "car_id": row["car_id"],
        "status": row["status"],
        "version": row["version"],
        "created_at": row["created_at"].isoformat(),
        "expires_at": row["expires_at"].isoformat(),
        "started_at": row["started_at"].isoformat() if row["started_at"] else None,
        "finished_at": row["finished_at"].isoformat() if row["finished_at"] else None,
        "km": row["km"],
        "amount": amount,
    }


@router.post("/rentals", status_code=201)
async def create_rental(
    body: RentalCreate,
    user: Annotated[User, Depends(current_user)],
    idempotency_key: Annotated[str | None, Header()] = None,
) -> JSONResponse:
    key = idempotency.require_key(idempotency_key)

    async def book(conn: AsyncConnection) -> idempotency.Outcome:
        cur = await conn.execute("SELECT id, status FROM car WHERE id = %s FOR UPDATE", (body.car_id,))
        car = await cur.fetchone()
        if car is None:
            raise Problem(404, "car-not-found", "Car not found", f"car {body.car_id!r} does not exist")
        if car["status"] == "service":
            raise Problem(409, "car-in-service", "Car is in service", "a car in service cannot be booked")

        # бронювання, строк якого минув, переходить у expired і звільняє авто
        await conn.execute(
            "UPDATE rental SET status = 'expired', version = version + 1"
            " WHERE car_id = %s AND status = 'held' AND expires_at <= now()"
            # ЛР4: бронювання з розблокуванням, що ще виконується, не спливає посеред операції
            " AND NOT EXISTS (SELECT 1 FROM operation o WHERE o.rental_id = rental.id"
            "                 AND o.status IN ('pending', 'running'))",
            (body.car_id,),
        )
        cur = await conn.execute(
            "SELECT 1 FROM rental WHERE car_id = %s AND status IN ('held', 'active')", (body.car_id,)
        )
        if await cur.fetchone() is not None:
            raise Problem(409, "car-busy", "Car is already rented", "the car is in another active rental")

        rental_id = str(uuid.uuid4())
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    """
                    INSERT INTO rental (id, user_id, car_id, status, created_at, expires_at)
                    VALUES (%s, %s, %s, 'held', now(), now() + %s)
                    RETURNING *
                    """,
                    (rental_id, user.id, body.car_id, timedelta(minutes=config.HOLD_MINUTES)),
                )
                row = await cur.fetchone()
        except psycopg.errors.UniqueViolation:
            # другий рубіж інваріанта: індекс rental_one_open_per_car
            raise Problem(409, "car-busy", "Car is already rented", "the car is in another active rental") from None
        # ЛР4, О4.2: подія – в тій самій транзакції, що й оренда (таблиця outbox)
        await events.add(conn, "rental.created", "rental", rental_id, row["version"],
                         {"rental_id": rental_id, "car_id": body.car_id, "user_id": user.id,
                          "expires_at": row["expires_at"].isoformat()})
        return idempotency.Outcome(201, rental_json(row), f"/v1/rentals/{rental_id}")

    return await idempotency.run(
        user_id=user.id, operation="POST /v1/rentals", key=key, body=body.model_dump(),
        path="/v1/rentals", action=book,
    )


@router.get("/rentals")
async def my_rentals(user: Annotated[User, Depends(current_user)]) -> dict[str, Any]:
    """ЛР3, О3.2: мої оренди. Власник – умова самого запиту, тож чужі рядки в список не потрапляють."""
    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM rental WHERE user_id = %s ORDER BY created_at DESC, id DESC LIMIT 20", (user.id,)
        )
        rows = await cur.fetchall()
    return {"items": [rental_json(r) for r in rows]}


@router.get("/rentals/{rental_id}")
async def get_rental(
    rental_id: str, user: Annotated[User, Depends(current_user)], response: Response
) -> dict[str, Any]:
    async with db.connection() as conn:
        # спільний проєкт (ЛР5): Web лише ЧИТАЄ зафіксований результат DPC – стан команди старту
        # оренди з command_id = id оренди; змінює його тільки DPC
        cur = await conn.execute(
            "SELECT r.*, rs.state AS dpc_state, rs.reason AS dpc_reason FROM rental r"
            " LEFT JOIN rental_start rs ON rs.id = r.id WHERE r.id = %s AND r.user_id = %s",
            (rental_id, user.id),
        )
        row = await cur.fetchone()
    if row is None:  # чужа оренда – так само 404, щоб не розкривати її існування
        raise Problem(404, "rental-not-found", "Rental not found")
    response.headers["ETag"] = etag(row["version"])
    start = {"state": row["dpc_state"], "reason": row["dpc_reason"]} if row["dpc_state"] else None
    return {**rental_json(row), "start_registration": start}


# ---------------------------------------------------------------- ЛР2 Web, Д2.4: продовження з If-Match


class RentalExtend(BaseModel):
    """Змінити можна лише строк бронювання; власник, стан і версія – не поля запиту (інакше 422)."""

    model_config = ConfigDict(extra="forbid")
    extend_minutes: JsonInt = Field(ge=1, le=15)


def etag(version: int) -> str:
    return f'"{version}"'


_ETAG = re.compile(r'(W/)?"[0-9]{1,18}"')


def _parse_if_match(raw: str | None) -> int:
    if raw is None:
        raise Problem(428, "precondition-required", "If-Match header required",
                      "send If-Match with the ETag from GET /v1/rentals/{id}")
    if not _ETAG.fullmatch(raw.strip()):  # не ETag цього API ("3" або W/"3") – помилка запиту, а не конфлікт версій
        raise Problem(400, "bad-if-match", "Invalid If-Match header", 'expected an ETag like "3"')
    return int(raw.strip().removeprefix("W/").strip('"'))


@router.patch("/rentals/{rental_id}")
async def extend_rental(
    rental_id: str,
    body: RentalExtend,
    user: Annotated[User, Depends(current_user)],
    response: Response,
    if_match: Annotated[str | None, Header()] = None,
) -> dict[str, Any]:
    version = _parse_if_match(if_match)
    async with db.connection() as conn:
        # перевірка версії й запис – ОДНА інструкція: між ними ніхто не вклиниться
        cur = await conn.execute(
            """
            UPDATE rental SET expires_at = expires_at + %s, version = version + 1
            WHERE id = %s AND user_id = %s AND version = %s AND status = 'held' AND expires_at > now()
            RETURNING *
            """,
            (timedelta(minutes=body.extend_minutes), rental_id, user.id, version),
        )
        row = await cur.fetchone()
        if row is None:  # чому не вдалося – читаємо поточний стан лише для відповіді
            cur = await conn.execute("SELECT * FROM rental WHERE id = %s AND user_id = %s", (rental_id, user.id))
            current = await cur.fetchone()
    if row is None:
        if current is None:
            raise Problem(404, "rental-not-found", "Rental not found")
        if current["version"] != version:
            raise Problem(412, "precondition-failed", "Rental was changed",
                          f"current ETag is {etag(current['version'])}", headers={"ETag": etag(current["version"])})
        raise Problem(409, "rental-not-held", "Only a valid hold can be extended",
                      f"rental is {current['status']}" + (" (hold expired)" if current["status"] == "held" else ""))
    response.headers["ETag"] = etag(row["version"])
    return rental_json(row)


# ---------------------------------------------------------------- ЛР2 Web, Д2.5: повторне скасування;
# ЛР4: завершення активної оренди тим самим маршрутом (картка: «скасувати або завершити»)


class RentalClose(BaseModel):
    """Пробіг вводить водій під час завершення: телеметрію картка не вимагає збирати."""

    model_config = ConfigDict(extra="forbid")
    km: JsonInt = Field(default=0, ge=0, le=5000)


@router.post("/rentals/{rental_id}/cancel")
async def cancel_rental(
    rental_id: str,
    user: Annotated[User, Depends(current_user)],
    request: Request,
    response: Response,
    body: RentalClose | None = None,
) -> dict[str, Any]:
    """held -> cancelled або active -> finished умовним записом. Повтор бачить уже зафіксований
    cancelled / finished і повертає його без жодної зміни: авто не «звільняється» вдруге, сума не
    списується вдруге, чужа нова оренда цього авто не зачіпається.

    Сума завершеної оренди: фактичні хвилини між started_at і finished_at (timestamptz – оренда через
    північ і перехід на літній час рахується правильно), округлені вгору, × тариф за хвилину +
    км × тариф за кілометр; усе в цілих копійках.
    """
    if body is None and (await request.body()).strip() == b"null":  # тіло необов'язкове, але якщо є – лише об'єкт
        raise Problem(422, "invalid-request", "Invalid request data", "the body must be a JSON object")
    km = body.km if body else 0
    async with db.connection() as conn, conn.transaction():
        cur = await conn.execute(
            """
            UPDATE rental SET status = 'cancelled', version = version + 1
            WHERE id = %s AND user_id = %s AND status = 'held' AND expires_at > now()
              AND NOT EXISTS (SELECT 1 FROM operation o WHERE o.rental_id = rental.id
                              AND o.status IN ('pending', 'running'))
            RETURNING *
            """,
            (rental_id, user.id),
        )
        row = await cur.fetchone()
        if row is None:
            cur = await conn.execute(
                """
                UPDATE rental r SET status = 'finished', finished_at = now(), km = %s,
                       amount_minor = ceil(extract(epoch FROM now() - r.started_at) / 60)::bigint * c.price_min_minor
                                      + %s::bigint * c.price_km_minor,
                       currency = c.currency, version = r.version + 1
                FROM car c
                WHERE c.id = r.car_id AND r.id = %s AND r.user_id = %s AND r.status = 'active'
                RETURNING r.*
                """,
                (km, km, rental_id, user.id),
            )
            row = await cur.fetchone()
            if row is not None:  # О4.2: подія завершення – у тій самій транзакції
                await events.add(conn, "rental.finished", "rental", row["id"], row["version"], {
                    "rental_id": row["id"], "car_id": row["car_id"], "user_id": row["user_id"],
                    "finished_at": row["finished_at"].isoformat(), "km": row["km"],
                    "amount_minor": row["amount_minor"], "currency": row["currency"]})
        repeated = row is None
        if repeated:
            cur = await conn.execute("SELECT *, now() AS now FROM rental WHERE id = %s AND user_id = %s",
                                     (rental_id, user.id))
            row = await cur.fetchone()
    if row is None:
        raise Problem(404, "rental-not-found", "Rental not found")
    if repeated and row["status"] == "held" and row["expires_at"] > row["now"]:
        # ЛР4: розблокування вже звертається до сервісу авто – скасовувати посеред операції не можна
        raise Problem(409, "unlock-in-progress", "Unlock is in progress",
                      "wait for the unlock operation to finish", headers={"Retry-After": "2"})
    if repeated and row["status"] not in ("cancelled", "finished"):
        raise Problem(409, "rental-not-cancellable", "Rental cannot be cancelled",
                      f"rental is {row['status']}" + (" (hold expired)" if row["status"] == "held" else ""))
    response.headers["ETag"] = etag(row["version"])
    response.headers["X-Already-Cancelled"] = "true" if repeated else "false"
    return rental_json(row)
