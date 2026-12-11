"""Стан готовності процесу (ЛР6 Web, О6.3): спільний для /ready, журналу запитів і serve.py.

SIGTERM -> start_draining(): /ready = 503, відповіді йдуть із Connection: close (клієнт і nginx
відкривають наступне з'єднання вже до іншого екземпляра), виконуються обробники on_drain()
(шлюз поступово закриває з'єднання кодом 1012). Через DRAIN_DELAY_S serve.py закриває слухаючий
сокет – нові з'єднання більше не приймаються, а розпочаті запити завершуються (до GRACEFUL_TIMEOUT_S).
Прапорець сам по собі нічого не зупиняє: роботу припиняє саме закриття сокета й обробники.
"""

import asyncio
from collections.abc import Awaitable, Callable

_draining = False
_in_flight = 0
_hooks: list[Callable[[], Awaitable[None]]] = []


def start_draining() -> None:
    global _draining
    _draining = True


def is_draining() -> bool:
    return _draining


def on_drain(hook: Callable[[], Awaitable[None]]) -> None:
    """Зареєструвати дію процесу, яку треба виконати після SIGTERM до закриття сокета."""
    _hooks.append(hook)


async def run_hooks() -> None:
    await asyncio.gather(*(hook() for hook in _hooks))


def request_started() -> None:
    global _in_flight
    _in_flight += 1


def request_finished() -> None:
    global _in_flight
    _in_flight -= 1


def in_flight() -> int:
    return _in_flight
