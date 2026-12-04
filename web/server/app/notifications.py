"""ЛР5 Web: сповіщення користувачу – запис, квитки WebSocket, стрічка й межа.

notify() викликає обробник (worker.py) у ТІЙ САМІЙ транзакції, що й предметний результат:
  1) позиція – UPDATE notification_feed ... RETURNING під блокуванням рядка користувача (О5.3);
  2) рядок notification (одне сповіщення на подію-причину – UNIQUE (type, source_event));
  3) вихідна подія в outbox з темою notifications і ключем id користувача (О5.2).
Публікатор передає її в Kafka, а кожен шлюз читає тему власною групою споживачів.

POST /v1/ws-tickets (О5.1) – одноразовий квиток на 30 с для /v1/ws?ticket=. Квиток прив'язаний
до сесії, з якої виданий: вихід (users.logout) пише сигнал session.revoked, і шлюзи закривають
з'єднання цієї сесії кодом 1008.

GET /v1/me/notifications?after=&limit= і GET /v1/me/notifications/head (О5.3): стрічка з
позиціями, що зростають без пропусків, і її межа. Порядок клієнта: підписка (WebSocket) ->
накопичення живих -> межа -> історія від останньої застосованої позиції до межі -> накопичені
без повторів (див. web/client/notifications.js).
"""

import hashlib
import secrets
from datetime import timedelta
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Request
from psycopg.types.json import Jsonb

from . import config, db, events
from .jsonlog import log
from .users import COOKIE, User, current_user, token_hash

router = APIRouter(prefix="/v1")


def notification_json(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(row["id"]),
        "position": row["position"],
        "type": row["type"],
        "data": row["data"],
        "created_at": row["created_at"].isoformat(),
    }


async def notify(conn: Any, user_id: str, type_: str, data: dict[str, Any], source_event: str) -> dict[str, Any] | None:
    """Записати сповіщення в поточній транзакції conn; None – таке сповіщення вже є (повтор події)."""
    cur = await conn.execute(
        "SELECT 1 FROM notification WHERE type = %s AND source_event = %s", (type_, source_event))
    if await cur.fetchone() is not None:
        return None
    # позицію видає рядок стрічки під блокуванням: інша транзакція того самого користувача
    # дочекається нашого COMMIT і отримає наступне число – позиції фіксуються по порядку
    cur = await conn.execute(
        """
        INSERT INTO notification_feed (user_id, last_position) VALUES (%s, 1)
        ON CONFLICT (user_id) DO UPDATE SET last_position = notification_feed.last_position + 1
        RETURNING last_position
        """,
        (user_id,),
    )
    position = (await cur.fetchone())["last_position"]
    cur = await conn.execute(
        "INSERT INTO notification (user_id, type, data, source_event, position) VALUES (%s, %s, %s, %s, %s)"
        " RETURNING *",
        (user_id, type_, Jsonb(data), source_event, position),
    )
    row = await cur.fetchone()
    payload = {"user_id": user_id, **notification_json(row)}
    await events.add(conn, type_, "notification", user_id, position, payload, topic="notifications")
    return payload


async def revoke_session(conn: Any, user_id: str, session_hash: str) -> None:
    """Сигнал виходу для всіх шлюзів (у транзакції видалення сесії): закрити з'єднання сесії кодом 1008."""
    await events.add(conn, "session.revoked", "session", user_id, 1,
                     {"user_id": user_id, "session": session_hash}, topic="notifications")


# ---------------------------------------------------------------- О5.1: квиток підключення


def ticket_hash(ticket: str) -> str:
    return hashlib.sha256(ticket.encode()).hexdigest()


@router.post("/ws-tickets", status_code=201)
async def create_ticket(request: Request, user: Annotated[User, Depends(current_user)]) -> dict[str, Any]:
    ticket = secrets.token_urlsafe(32)
    async with db.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO ws_ticket (ticket_hash, user_id, session_hash, expires_at)"
            " VALUES (%s, %s, %s, now() + %s) RETURNING expires_at",
            (ticket_hash(ticket), user.id, token_hash(request.cookies[COOKIE]),
             timedelta(seconds=config.WS_TICKET_TTL_S)),
        )
        expires_at = (await cur.fetchone())["expires_at"]
    log("ws.ticket_issued", user_id=user.id)
    return {"ticket": ticket, "expires_at": expires_at.isoformat(), "url": f"/v1/ws?ticket={ticket}"}


# ---------------------------------------------------------------- О5.3: стрічка й межа


@router.get("/me/notifications")
async def feed(
    user: Annotated[User, Depends(current_user)],
    after: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=200)] = 50,
) -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM notification WHERE user_id = %s AND position > %s ORDER BY position LIMIT %s",
            (user.id, after, limit),
        )
        rows = await cur.fetchall()
    items = [notification_json(r) for r in rows]
    return {"items": items, "after": after, "next_after": items[-1]["position"] if items else after,
            "more": len(items) == limit}


@router.get("/me/notifications/head")
async def head(user: Annotated[User, Depends(current_user)]) -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute("SELECT last_position FROM notification_feed WHERE user_id = %s", (user.id,))
        row = await cur.fetchone()
    return {"position": row["last_position"] if row else 0}


async def cleanup(conn: Any) -> None:
    """Прострочені й використані квитки (викликає фонове прибирання ЛР2)."""
    await conn.execute("DELETE FROM ws_ticket WHERE expires_at <= now() - interval '10 minutes'")
