"""Довга операція C08 (ЛР4 Web, О4.1): перевірка посвідчення й розблокування авто.

POST /v1/rentals/{id}/unlocks – лише створює операцію й подію unlock.requested (одна транзакція
разом із ключем ідемпотентності ЛР2) і відповідає 202 + Location: /v1/operations/{op} +
Retry-After. До сервісу авто звертається не запит, а обробник події (worker.py).
GET /v1/operations/{op} – стан pending | running | succeeded | failed, версія й результат;
доступний лише власнику (чужа операція – 404, як і відсутня).

Часова умова картки: почати оренду можна лише за чинним бронюванням – перевіряється під
блокуванням рядка оренди; поки розблокування виконується, бронювання не спливає й не
скасовується (rentals.py).
"""

import uuid
from typing import Annotated, Any

import psycopg
from fastapi import APIRouter, Depends, Header, Response
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection

from . import config, db, events, idempotency
from .problems import Problem
from .users import User, current_user

router = APIRouter(prefix="/v1")

FINAL = ("succeeded", "failed")


def operation_json(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": row["id"],
        "kind": row["kind"],
        "rental_id": row["rental_id"],
        "status": row["status"],
        "version": row["version"],
        "attempts": row["attempts"],
        "result": row["result"],
        "error": row["error"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


@router.post("/rentals/{rental_id}/unlocks", status_code=202)
async def request_unlock(
    rental_id: str,
    user: Annotated[User, Depends(current_user)],
    idempotency_key: Annotated[str | None, Header()] = None,
) -> JSONResponse:
    key = idempotency.require_key(idempotency_key)

    async def start(conn: AsyncConnection) -> idempotency.Outcome:
        cur = await conn.execute(
            "SELECT r.*, now() AS now FROM rental r WHERE r.id = %s AND r.user_id = %s FOR UPDATE",
            (rental_id, user.id),
        )
        rental = await cur.fetchone()
        if rental is None:  # чужа оренда – так само 404
            raise Problem(404, "rental-not-found", "Rental not found")
        if rental["status"] != "held":
            raise Problem(409, "rental-not-held", "Only a held rental can be unlocked", f"rental is {rental['status']}")
        if rental["expires_at"] <= rental["now"]:
            raise Problem(409, "hold-expired", "The hold has expired",
                          "a rental can start only within a valid hold; book the car again")

        op_id = f"op-{uuid.uuid4()}"
        try:
            async with conn.transaction():
                cur = await conn.execute(
                    "INSERT INTO operation (id, user_id, kind, rental_id) VALUES (%s, %s, 'unlock', %s) RETURNING *",
                    (op_id, user.id, rental_id),
                )
                op = await cur.fetchone()
        except psycopg.errors.UniqueViolation:  # operation_one_open_per_rental
            raise Problem(409, "unlock-in-progress", "Unlock is already in progress",
                          "poll the existing operation", headers={"Retry-After": "2"}) from None

        # О4.2: подія – у тій самій транзакції; ключ повідомлення – id оренди (порядок подій оренди)
        await events.add(conn, "unlock.requested", "rental", rental_id, rental["version"], {
            "operation_id": op_id, "rental_id": rental_id, "car_id": rental["car_id"], "user_id": user.id,
        })
        return idempotency.Outcome(202, operation_json(op), f"/v1/operations/{op_id}")

    response = await idempotency.run(
        user_id=user.id, operation="POST /v1/rentals/{id}/unlocks", key=key, body={"rental_id": rental_id},
        path=f"/v1/rentals/{rental_id}/unlocks", action=start,
    )
    if response.status_code == 202:
        response.headers["Retry-After"] = str(config.OPERATION_RETRY_AFTER_S)
    return response


@router.get("/operations/{op_id}")
async def get_operation(op_id: str, user: Annotated[User, Depends(current_user)], response: Response) -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute("SELECT * FROM operation WHERE id = %s AND user_id = %s", (op_id, user.id))
        row = await cur.fetchone()
    if row is None:
        raise Problem(404, "operation-not-found", "Operation not found")
    response.headers["ETag"] = f'"{row["version"]}"'
    if row["status"] not in FINAL:
        response.headers["Retry-After"] = str(config.OPERATION_RETRY_AFTER_S)
    return operation_json(row)
