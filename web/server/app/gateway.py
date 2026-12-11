"""Шлюз WebSocket (ЛР5 Web): `uvicorn app.gateway:app --host 0.0.0.0 --port 8000 --ws-ping-interval 20`.

Працюють два екземпляри (gateway-a, gateway-b) за nginx `location = /v1/ws` (least_conn).

О5.1 – перед accept() перевіряються Origin (лише CLIENT_ORIGIN) і одноразовий квиток ?ticket=:
  UPDATE ws_ticket SET used_at ... WHERE не використаний і не прострочений, а сесія ще чинна.
  Прострочений – з запасом WS_TICKET_MARGIN_S (2 с) до expires_at: строк рахується від запису
  квитка в базу, а клієнт – від свого запиту, тож без запасу квиток, якому за годинником клієнта
  вже понад 30 с, міг би ще пройти через затримку мережі чи розходження годинників.
  Користувача бере шлюз із квитка, а не з того, що надсилає клієнт. Невдача – відмова до
  прийняття з'єднання (HTTP 403, код закриття 1008 у журналі).
  Зв'язок сесії зі з'єднаннями: кожне з'єднання пам'ятає sha256 сесії, з якої видано квиток.
  Вихід пише в notifications сигнал session.revoked (у транзакції видалення сесії) – кожен шлюз
  закриває з'єднання цієї сесії кодом 1008. Запасний шлях: раз на WS_SESSION_CHECK_S шлюз
  перевіряє в базі, чи сесії його з'єднань ще існують (сплив строк – теж 1008).
О5.2 – кожен шлюз читає ВСЮ тему notifications власною групою споживачів (GROUP_ID = gateway-a /
  gateway-b) і надсилає сповіщення лише з'єднанням того користувача, якому воно адресоване.
  Спільна сесія не дає доступу до сокета іншого екземпляра: доставку дає саме тема.
  Запис у сокет – не доказ отримання: пропущене клієнт дочитує зі стрічки (О5.3).
Д5.5 – контрольні сигнали: uvicorn надсилає ping кожні HEARTBEAT_S (20 с) і закриває з'єднання,
  якщо pong не прийшов за 20 с; 20 с менше за proxy_read_timeout nginx (60 с).
Кожне з'єднання має власну обмежену чергу (WS_BUFFER) і окреме завдання надсилання, тож
повільний клієнт не затримує читання теми; переповнення черги – закриття кодом 1013.

ЛР6, О6.3 – коректне завершення (запуск через app.serve): після SIGTERM шлюз не приймає нових
з'єднань (/ready = 503, нове підключення закривається кодом 1012 до accept) і за GATEWAY_DRAIN_S
поступово закриває наявні кодом 1012 (Service Restart). Поступово – щоб клієнти не перепідключались
одночасно: вони відкривають нове з'єднання (через nginx – до іншого шлюзу) і дочитують пропущене зі
стрічки від останньої позиції (О5.3). Прапорець готовності сам з'єднань не закриває – це робить drain().
"""

import asyncio
import contextlib
import json
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta
from typing import Any

from aiokafka.structs import ConsumerRecord
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from starlette.websockets import WebSocketState

from . import broker, config, db, lifecycle, metrics, middleware, problems, service, telemetry
from .jsonlog import log
from .notifications import ticket_hash

_CLOSE = object()


class Connection:
    def __init__(self, socket: WebSocket, user_id: str, session_hash: str) -> None:
        self.socket = socket
        self.user_id = user_id
        self.session_hash = session_hash
        self.queue: asyncio.Queue[Any] = asyncio.Queue(maxsize=config.WS_BUFFER)
        self.close_code: int | None = None

    def offer(self, message: dict[str, Any]) -> None:
        """Покласти повідомлення в чергу з'єднання без очікування; переповнення – 1013."""
        if self.close_code is not None:
            return
        try:
            self.queue.put_nowait(message)
        except asyncio.QueueFull:
            log("ws.buffer_overflow", user_id=self.user_id, buffer=config.WS_BUFFER)
            self.close(1013, "buffer overflow")

    def close(self, code: int, reason: str) -> None:
        if self.close_code is not None:
            return
        self.close_code = code
        # закриття йде поза чергою: повна черга не повинна його затримати
        asyncio.get_running_loop().create_task(self._close(code, reason))

    async def _close(self, code: int, reason: str) -> None:
        with contextlib.suppress(Exception):
            await self.socket.close(code=code, reason=reason)

    async def send_loop(self) -> None:
        while True:
            message = await self.queue.get()
            await self.socket.send_text(json.dumps(message, ensure_ascii=False))


_by_user: dict[str, set[Connection]] = {}


def _all() -> list[Connection]:
    return [c for conns in _by_user.values() for c in conns]


async def on_message(record: ConsumerRecord) -> None:
    """Сповіщення – з'єднанням його користувача на цьому шлюзі; session.revoked – закрити 1008."""
    try:
        event = json.loads(record.value)
        kind, data = event["type"], event["data"]
        user_id = data["user_id"]
    except (ValueError, KeyError, TypeError):
        log("gateway.message_invalid", partition=record.partition, offset=record.offset)
        return
    conns = list(_by_user.get(user_id, ()))
    if kind == "session.revoked":
        closed = 0
        for conn in conns:
            if conn.session_hash == data["session"]:
                conn.close(1008, "logged out")
                closed += 1
        log("gateway.session_revoked", user_id=user_id, closed=closed)
        return
    message = {"type": "notification", "id": data["id"], "position": data["position"], "kind": data["type"],
               "data": data["data"], "created_at": data["created_at"], "event_id": event["id"]}
    for conn in conns:
        conn.offer(message)
    log("gateway.delivered", user_id=user_id, position=data["position"], kind=kind, connections=len(conns),
        offset=record.offset)


async def _read_forever(topic: str, group_id: str) -> None:
    """Keep reading even if the broker is not up yet or restarts."""
    while True:
        try:
            await broker.consume(topic, group_id, on_message)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - the reader must survive any error and retry
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


async def _check_sessions_forever() -> None:
    """Запасний шлях до сигналу виходу: сесія видалена або прострочена – закрити 1008."""
    while True:
        await asyncio.sleep(config.WS_SESSION_CHECK_S)
        conns = _all()
        if not conns:
            continue
        try:
            async with db.connection() as conn:
                cur = await conn.execute(
                    "SELECT token_hash FROM session WHERE token_hash = ANY(%s) AND expires_at > now()",
                    (list({c.session_hash for c in conns}),),
                )
                alive = {r["token_hash"] for r in await cur.fetchall()}
        except Exception as exc:  # noqa: BLE001 - база недоступна: перевіримо наступного разу
            log("gateway.session_check_failed", error=type(exc).__name__)
            continue
        for c in conns:
            if c.session_hash not in alive:
                c.close(1008, "session ended")


async def drain() -> None:
    """О6.3: закрити всі з'єднання кодом 1012 рівномірно за GATEWAY_DRAIN_S секунд."""
    conns = _all()
    log("gateway.draining", connections=len(conns), seconds=config.GATEWAY_DRAIN_S)
    if not conns:
        return
    step = config.GATEWAY_DRAIN_S / len(conns)
    for i, conn in enumerate(conns):
        if i:
            await asyncio.sleep(step)
        conn.close(1012, "service restart")
    log("gateway.drained", closed=len(conns))


lifecycle.on_drain(drain)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    # GROUP_ID is gateway-a / gateway-b in compose.yaml: every gateway reads every message (O5.2)
    tasks = [asyncio.create_task(_read_forever(config.NOTIFICATIONS_TOPIC, config.GROUP_ID)),
             asyncio.create_task(_check_sessions_forever())]
    log("gateway.started")

    yield

    for c in _all():
        c.close(1001, "gateway stopping")
    for task in tasks:
        task.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await asyncio.gather(*tasks)
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
problems.install(app)
app.include_router(service.router)
app.include_router(metrics.router)
telemetry.install(app)


@app.get("/v1/gateway/connections")
async def connections() -> dict[str, Any]:
    """Скільки з'єднань тримає цей шлюз (досліди О5.2, Д5.5); без ідентифікаторів сесій."""
    return {"instance": config.INSTANCE, "connections": len(_all()),
            "users": {u: len(c) for u, c in _by_user.items() if c}}


async def _accept_ticket(ticket: str | None) -> dict[str, Any] | None:
    if not ticket or len(ticket) > 128:
        return None
    async with db.connection() as conn:
        cur = await conn.execute(
            """
            UPDATE ws_ticket t SET used_at = now(), used_by = %s
            WHERE t.ticket_hash = %s AND t.used_at IS NULL AND t.expires_at - %s > clock_timestamp()
              AND EXISTS (SELECT 1 FROM session s WHERE s.token_hash = t.session_hash AND s.expires_at > now())
            RETURNING t.user_id, t.session_hash
            """,
            (config.INSTANCE, ticket_hash(ticket), timedelta(seconds=config.WS_TICKET_MARGIN_S)),
        )
        return await cur.fetchone()


@app.websocket("/v1/ws")
async def notifications(socket: WebSocket) -> None:
    if lifecycle.is_draining():  # О6.3: нову роботу не приймаємо – клієнт підключиться до іншого шлюзу
        log("ws.rejected", reason="draining", code=1012)
        await socket.close(code=1012)
        return
    origin = socket.headers.get("origin")
    if origin not in config.CLIENT_ORIGINS:
        log("ws.rejected", reason="origin", origin=origin, code=1008)
        await socket.close(code=1008)
        return
    granted = await _accept_ticket(socket.query_params.get("ticket"))
    if granted is None:  # немає, чужий, прострочений, уже використаний або сесія завершена
        log("ws.rejected", reason="ticket", code=1008)
        await socket.close(code=1008)
        return

    await socket.accept()
    conn = Connection(socket, granted["user_id"], granted["session_hash"])
    _by_user.setdefault(conn.user_id, set()).add(conn)
    conn.offer({"type": "hello", "instance": config.INSTANCE, "user_id": conn.user_id})
    sender = asyncio.create_task(conn.send_loop())
    log("ws.opened", user_id=conn.user_id, connections=len(_all()))

    receiver = asyncio.create_task(_receive(socket))
    try:
        await asyncio.wait({sender, receiver}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        sender.cancel()
        receiver.cancel()
        await asyncio.gather(sender, receiver, return_exceptions=True)
        users = _by_user.get(conn.user_id)
        if users is not None:
            users.discard(conn)
            if not users:
                _by_user.pop(conn.user_id, None)
        if socket.client_state == WebSocketState.CONNECTED and conn.close_code is None:
            with contextlib.suppress(Exception):
                await socket.close(code=1011)
        log("ws.closed", user_id=conn.user_id, code=conn.close_code, connections=len(_all()))


async def _receive(socket: WebSocket) -> None:
    """Клієнт нічого не мусить надсилати; читання потрібне, щоб помітити закриття з його боку."""
    with contextlib.suppress(WebSocketDisconnect):
        while True:
            await socket.receive_text()
