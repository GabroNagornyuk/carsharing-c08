"""Клієнт стрічки сповіщень для сценаріїв ЛР5 Web (той самий алгоритм, що й web/client/notifications.js).

Порядок (О5.3):
  1) квиток POST /v1/ws-tickets -> підключення /v1/ws?ticket= (підписка); живі сповіщення
     поки що лише накопичуються;
  2) межа GET /v1/me/notifications/head;
  3) історія GET /v1/me/notifications?after=<остання застосована> до межі;
  4) накопичені застосовуються без повторів (позиція <= застосованої – пропуск).
Далі живе сповіщення з позицією last+1 застосовується одразу; більша позиція означає прогалину –
клієнт дочитує історію, а не покладається на дедуплікацію. Після розриву – те саме з кроку 1
від останньої застосованої позиції.
"""

import asyncio
import json
from typing import Any

import httpx
import websockets

ORIGIN = "http://localhost:8081"


def ws_url(base: str) -> str:
    return base.replace("http://", "ws://").replace("https://", "wss://")


async def ticket(web: str, cookie: dict[str, str]) -> str:
    async with httpx.AsyncClient() as c:
        r = await c.post(f"{web}/v1/ws-tickets", headers={**cookie, "Origin": ORIGIN})
        r.raise_for_status()
        return r.json()["ticket"]


async def connect(web: str, cookie: dict[str, str], ws_base: str | None = None, origin: str = ORIGIN) -> Any:
    t = await ticket(web, cookie)
    return await websockets.connect(f"{ws_url(ws_base or web)}/v1/ws?ticket={t}", origin=origin, open_timeout=5)


class Feed:
    """Стан клієнта: застосовані сповіщення за позицією й журнал дій для звіту досліду."""

    def __init__(self, web: str, cookie: dict[str, str], ws_base: str | None = None) -> None:
        self.web, self.cookie, self.ws_base = web, cookie, ws_base
        self.applied: dict[int, dict[str, Any]] = {}
        self.last = 0
        self.duplicates = 0     # живі сповіщення, які вже були застосовані (не застосовані вдруге)
        self.gaps = 0           # прогалини, заповнені з історії
        self.from_history = 0
        self.socket: Any = None
        self.instance: str | None = None
        self._reader: asyncio.Task | None = None
        self._buffer: list[dict[str, Any]] = []
        self._synced = False
        self.closed_code: int | None = None
        self.changed = asyncio.Event()

    async def _get(self, path: str, **params: Any) -> dict[str, Any]:
        async with httpx.AsyncClient() as c:
            r = await c.get(f"{self.web}{path}", params=params, headers=self.cookie)
            r.raise_for_status()
            return r.json()

    def _apply(self, item: dict[str, Any]) -> None:
        pos = item["position"]
        if pos <= self.last:
            self.duplicates += 1
            return
        self.applied[pos] = item
        self.last = pos
        self.changed.set()

    async def _read_history(self, until: int | None = None) -> None:
        while True:
            page = await self._get("/v1/me/notifications", after=self.last, limit=100)
            for item in page["items"]:
                self.from_history += 1
                self._apply(item)
            if not page["more"] or (until is not None and self.last >= until):
                return

    async def start(self) -> None:
        """Кроки 1–4: підписка, межа, історія до межі, накопичені без повторів."""
        self._synced = False
        self._buffer = []
        self.closed_code = None
        self.socket = await connect(self.web, self.cookie, self.ws_base)
        hello = json.loads(await self.socket.recv())
        self.instance = hello.get("instance")
        self._reader = asyncio.create_task(self._read())
        head = (await self._get("/v1/me/notifications/head"))["position"]
        await self._read_history(until=head)
        buffered, self._buffer = self._buffer, []
        self._synced = True
        for item in sorted(buffered, key=lambda i: i["position"]):
            await self._live(item)

    async def _live(self, item: dict[str, Any]) -> None:
        if item["position"] > self.last + 1:  # прогалина: дочитати історію
            self.gaps += 1
            await self._read_history()
        self._apply(item)

    async def _read(self) -> None:
        try:
            async for raw in self.socket:
                msg = json.loads(raw)
                if msg.get("type") != "notification":
                    continue
                if not self._synced:
                    self._buffer.append(msg)
                else:
                    await self._live(msg)
        except websockets.ConnectionClosed:
            pass
        self.closed_code = self.socket.close_code
        self.changed.set()

    async def wait_position(self, position: int, timeout: float = 30) -> bool:
        async def until() -> None:
            while self.last < position:
                self.changed.clear()
                await self.changed.wait()
        try:
            await asyncio.wait_for(until(), timeout)
            return True
        except TimeoutError:
            return False

    async def close(self) -> None:
        if self.socket is not None:
            await self.socket.close()
        if self._reader is not None:
            await asyncio.gather(self._reader, return_exceptions=True)


def inject(db_url: str, user_id: str, text: str = "перевірка") -> int:
    """Тестове сповіщення test.ping тим самим шляхом, що й notifications.notify у обробнику:
    позиція під блокуванням рядка стрічки, рядок notification і подія outbox (тема notifications)
    в одній транзакції. Повертає позицію."""
    import uuid

    import psycopg
    from psycopg.types.json import Jsonb

    with psycopg.connect(db_url) as conn, conn.transaction():
        pos = conn.execute(
            "INSERT INTO notification_feed (user_id, last_position) VALUES (%s, 1) ON CONFLICT (user_id)"
            " DO UPDATE SET last_position = notification_feed.last_position + 1 RETURNING last_position",
            (user_id,)).fetchone()[0]
        nid, created = conn.execute(
            "INSERT INTO notification (user_id, type, data, source_event, position) VALUES (%s, 'test.ping', %s, %s, %s)"
            " RETURNING id, created_at", (user_id, Jsonb({"text": text}), str(uuid.uuid4()), pos)).fetchone()
        payload = {"user_id": user_id, "id": str(nid), "position": pos, "type": "test.ping", "data": {"text": text},
                   "created_at": created.isoformat()}
        conn.execute(
            "INSERT INTO outbox (id, type, entity_type, entity_id, entity_version, data, topic)"
            " VALUES (%s, 'test.ping', 'notification', %s, %s, %s, 'notifications')",
            (str(uuid.uuid4()), user_id, pos, Jsonb(payload)))
    return pos
