"""Запуск uvicorn із коректним завершенням (ЛР6 Web, О6.3):

    python -m app.serve app.main:app                       # app-a, app-b
    python -m app.serve app.gateway:app --ws-ping 20       # gateway-a, gateway-b (Д5.5: ping/pong 20 с)

Перший SIGTERM (docker compose stop, оновлення контейнера):
  1. lifecycle.start_draining(): /ready -> 503, кожна відповідь – з Connection: close;
  2. обробники lifecycle.on_drain() – шлюз за GATEWAY_DRAIN_S поступово закриває WebSocket кодом 1012;
  3. через DRAIN_DELAY_S (типово 2 с) – should_exit: uvicorn закриває слухаючий сокет (нові з'єднання
     отримують відмову, і nginx передає запит іншому екземпляру – запит туди ще не надсилався, тож
     повтор безпечний навіть для POST), розпочаті запити завершуються, але не довше GRACEFUL_TIMEOUT_S;
  4. lifespan shutdown – зупинка фонових завдань і пулу з'єднань.
Другий SIGTERM / SIGINT – звичайна поведінка uvicorn (негайніше завершення).
stop_grace_period у compose.yaml (30 с) більший за DRAIN_DELAY_S + GRACEFUL_TIMEOUT_S (22 с).
"""

import argparse
import asyncio
import time
from types import FrameType

import uvicorn

from . import config, lifecycle
from .jsonlog import log


class DrainingServer(uvicorn.Server):
    _loop: asyncio.AbstractEventLoop | None = None
    _signal_at = 0.0

    async def serve(self, sockets=None) -> None:  # noqa: ANN001 - підпис uvicorn
        self._loop = asyncio.get_running_loop()
        await super().serve(sockets)

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if lifecycle.is_draining() or self._loop is None:
            super().handle_exit(sig, frame)
            return
        lifecycle.start_draining()
        self._signal_at = time.monotonic()
        self._loop.call_soon_threadsafe(lambda: self._loop.create_task(self._drain(sig)))

    async def _drain(self, sig: int) -> None:
        log("shutdown.draining", signal=sig, in_flight=lifecycle.in_flight(), drain_delay_s=config.DRAIN_DELAY_S)
        await asyncio.gather(asyncio.sleep(config.DRAIN_DELAY_S), lifecycle.run_hooks())
        log("shutdown.stop_accepting", in_flight=lifecycle.in_flight(),
            graceful_timeout_s=config.GRACEFUL_TIMEOUT_S)
        self.should_exit = True

    async def shutdown(self, sockets=None) -> None:  # noqa: ANN001 - підпис uvicorn
        await super().shutdown(sockets)
        log("shutdown.done", in_flight=lifecycle.in_flight(),
            seconds_since_sigterm=round(time.monotonic() - self._signal_at, 2) if self._signal_at else None)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("app")
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--ws-ping", type=float, default=20.0, help="Д5.5: період ping і час очікування pong")
    args = parser.parse_args()
    server = DrainingServer(uvicorn.Config(
        args.app, host=args.host, port=args.port, access_log=False,
        timeout_graceful_shutdown=int(config.GRACEFUL_TIMEOUT_S),
        ws_ping_interval=args.ws_ping, ws_ping_timeout=args.ws_ping,
    ))
    server.run()


if __name__ == "__main__":
    main()
