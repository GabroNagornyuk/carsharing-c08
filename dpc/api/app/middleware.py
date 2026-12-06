"""Request id, one JSON log line per request and the request metrics.

/health and /metrics are not counted in the latencies: under load they would hide the
latency of the real requests (they are still logged).

О1.2: це чистий ASGI-проміжний шар, а не `app.middleware("http")` (BaseHTTPMiddleware). Той
на кожен запит створює окреме завдання й потоки пам'яті для тіла відповіді – за тисяч відмов 429
на секунду цикл подій витрачав на це більше часу, ніж на самі відповіді, і /health чекав у
черзі готових завдань. /health відповідає тут же, без маршрутизації FastAPI.
"""

import json
import re
import time
import uuid
from typing import Any

from fastapi import FastAPI, Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import config, metrics, problems
from .jsonlog import log

_SANE_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
_SERVICE = {"/health", "/metrics", "/metrics/prom"}


class Observe:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app
        self._health = json.dumps({"status": "ok", "instance": config.INSTANCE}).encode()

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        incoming = ""
        for name, value in scope["headers"]:
            if name == b"x-request-id":
                incoming = value.decode("latin-1")
                break
        request_id = incoming if _SANE_ID.match(incoming) else str(uuid.uuid4())
        scope.setdefault("state", {})["request_id"] = request_id
        extra = [(b"x-request-id", request_id.encode()), (b"x-instance", config.INSTANCE.encode())]

        started = time.perf_counter()
        metrics.request_started()
        status = 500
        sent = False

        async def send_with_headers(message: Message) -> None:
            nonlocal status, sent
            if message["type"] == "http.response.start":
                status = message["status"]
                sent = True
                message["headers"] = [*message.get("headers", []), *extra]
            await send(message)

        try:
            if scope["path"] == "/health" and scope["method"] == "GET":
                await self._answer_health(send_with_headers)
            else:
                try:
                    await self.app(scope, receive, send_with_headers)
                except Exception as exc:  # the answer is built here, so it gets the headers
                    if sent:
                        raise
                    await problems.crash(Request(scope), exc)(scope, receive, send_with_headers)
        finally:
            elapsed_ms = (time.perf_counter() - started) * 1000
            route = _route(scope)
            metrics.request_finished(status, elapsed_ms, count_latency=route not in _SERVICE)
            log(
                "http.request",
                request_id=request_id,
                method=scope["method"],
                route=route,
                status=status,
                duration_ms=round(elapsed_ms, 1),
            )

    async def _answer_health(self, send: Send) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": [
            (b"content-type", b"application/json"), (b"content-length", str(len(self._health)).encode())]})
        await send({"type": "http.response.body", "body": self._health})


def _route(scope: dict[str, Any]) -> str:
    if scope["path"] == "/health":
        return "/health"
    return getattr(scope.get("route"), "path", "unmatched")


def install(app: FastAPI) -> None:
    app.add_middleware(Observe)
