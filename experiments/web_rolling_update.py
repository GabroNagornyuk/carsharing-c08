# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "websockets>=15"]
# ///
"""ЛР6 Web, О6.4 – поступове оновлення під навантаженням: uv run experiments/web_rolling_update.py

Порядок досліду (README «Web · ЛР6»): спершу сумісність (experiments/web_compat.py), потім цей сценарій.
  * навантаження через nginx (WEB_URL): --users віртуальних користувачів у циклі
    «список авто -> бронювання випадкового авто зони -> читання -> скасування»;
  * через --warmup с запускається ROLL_CMD – оновлення по черзі (типово
    `sh web/tools/rolling-update.sh app-a app-b gateway-a gateway-b`: кожен наступний екземпляр замінюється
    лише тоді, коли попередній відповів GET /ready);
  * після завершення ROLL_CMD навантаження триває ще --tail с;
  * паралельно клієнт стрічки сповіщень (О5.3) тримає WebSocket через nginx, а в стрічку кожні 0,5 с
    додається тестове сповіщення: після закриття з'єднання (1012 під час оновлення шлюзу) клієнт
    підключається знову й дочитує пропущене – наприкінці всі позиції мають бути застосовані.

Правило підрахунку: кожен HTTP-запит – одна спроба; клієнт НЕ повторює запити.
  технічна помилка – 5xx (502/503/504 nginx теж) або помилка транспорту (обрив, тайм-аут);
  очікуване предметне відхилення – 409 (авто зайняте іншим віртуальним користувачем) – окремо;
  інші коди 4xx – окремий рядок (мають бути 0).
Вимога: частка технічних помилок <= 0,5 %. Результат – results/web-rolling/summary.json.
"""

import argparse
import asyncio
import json
import os
import random
import shlex
import sys
import time
import uuid
from collections import Counter
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).parent))
from common import DB, WEB, login  # noqa: E402
from ws_feed import Feed, inject  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
ROLL_CMD = os.environ.get("ROLL_CMD", "sh web/tools/rolling-update.sh app-a app-b gateway-a gateway-b")
CARS = [f"car-air-{n:03d}" for n in range(1, 11)]

stats: Counter[str] = Counter()
by_status: Counter[str] = Counter()
by_instance: Counter[str] = Counter()
timeline: list[dict[str, Any]] = []
errors: list[str] = []


def record(started: float, kind: str, status: int | str, instance: str | None = None) -> None:
    stats["requests"] += 1
    by_status[str(status)] += 1
    if instance:
        by_instance[instance] += 1
    if isinstance(status, str) or status >= 500:
        stats["technical"] += 1
        if len(errors) < 50:
            errors.append(f"{time.time() - started:.1f}s {kind} {status}")
    elif status == 409:
        stats["domain_409"] += 1
    elif status >= 400:
        stats["other_4xx"] += 1
    sec = int(time.time() - started)
    while len(timeline) <= sec:
        timeline.append({"s": len(timeline), "requests": 0, "technical": 0})
    timeline[sec]["requests"] += 1
    if isinstance(status, str) or status >= 500:
        timeline[sec]["technical"] += 1


async def call(c: httpx.AsyncClient, started: float, kind: str, method: str, url: str, **kw: Any) -> httpx.Response | None:
    try:
        r = await c.request(method, url, **kw)
    except httpx.HTTPError as exc:
        record(started, kind, type(exc).__name__)
        return None
    record(started, kind, r.status_code, r.headers.get("x-instance"))
    return r


async def user_loop(web: str, cookie: dict[str, str], stop: asyncio.Event, started: float) -> None:
    async with httpx.AsyncClient(base_url=web, headers=cookie, timeout=10) as c:
        while not stop.is_set():
            await call(c, started, "cars", "GET", "/v1/cars", params={"zone": "airport"})
            r = await call(c, started, "book", "POST", "/v1/rentals", json={"car_id": random.choice(CARS)},
                           headers={"Idempotency-Key": f"k-{uuid.uuid4()}"})
            if r is not None and r.status_code == 201:
                rid = r.json()["id"]
                await call(c, started, "read", "GET", f"/v1/rentals/{rid}")
                await call(c, started, "cancel", "POST", f"/v1/rentals/{rid}/cancel")
            await asyncio.sleep(0.02)


async def feed_loop(web: str, cookie: dict[str, str], user_id: str, stop: asyncio.Event,
                    result: dict[str, Any]) -> None:
    feed = Feed(web, cookie)
    await feed.start()
    result["first_instance"] = feed.instance
    while not stop.is_set():
        if feed.closed_code is not None:
            result.setdefault("closes", []).append({"code": feed.closed_code, "instance": feed.instance})
            for attempt in range(20):
                try:
                    await feed.start()
                    break
                except Exception as exc:  # noqa: BLE001 - шлюз ще піднімається: пробуємо знову
                    result.setdefault("reconnect_errors", []).append(type(exc).__name__)
                    await asyncio.sleep(0.5 * (attempt + 1))
            result.setdefault("reconnected_to", []).append(feed.instance)
        await asyncio.sleep(0.1)
    result["feed"] = feed


async def inject_loop(user_id: str, stop: asyncio.Event, positions: list[int]) -> None:
    while not stop.is_set():
        positions.append(await asyncio.to_thread(inject, DB, user_id, "О6.4"))
        await asyncio.sleep(0.5)


async def run(a: argparse.Namespace) -> dict[str, Any]:
    cookies = [{"Cookie": f"session={login(name, base=a.web)}"} for name in ("driver1", "driver2")]
    stop_load, stop_inject, stop_feed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    started = time.time()
    feed_result: dict[str, Any] = {}
    positions: list[int] = []
    users = [asyncio.create_task(user_loop(a.web, cookies[i % 2], stop_load, started)) for i in range(a.users)]
    feeder = asyncio.create_task(feed_loop(a.web, cookies[0], "u-driver-1", stop_feed, feed_result))
    injector = asyncio.create_task(inject_loop("u-driver-1", stop_inject, positions))

    await asyncio.sleep(a.warmup)
    roll_started = time.time() - started
    print(f"[{roll_started:.1f}s] {a.roll}")
    proc = await asyncio.create_subprocess_exec(*shlex.split(a.roll), cwd=ROOT,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    out, _ = await proc.communicate()
    roll_finished = time.time() - started
    print(out.decode()[-1500:])
    print(f"[{roll_finished:.1f}s] оновлення завершено (код {proc.returncode}); ще {a.tail} с навантаження")
    await asyncio.sleep(a.tail)
    stop_load.set()
    stop_inject.set()
    await asyncio.gather(*users, injector)
    feed: Feed | None = None
    if positions:
        await asyncio.sleep(1)
        while feeder.done() is False and "feed" not in feed_result:
            stop_feed.set()
            await asyncio.sleep(0.2)
        await feeder
        feed = feed_result.pop("feed")
        await feed.wait_position(max(positions), timeout=15)
        await feed.close()
    missing = [p for p in positions if feed is None or p not in feed.applied]
    duration = time.time() - started
    share = stats["technical"] / max(stats["requests"], 1)
    return {
        "roll_cmd": a.roll, "roll_exit_code": proc.returncode,
        "users": a.users, "duration_s": round(duration, 1),
        "roll_started_s": round(roll_started, 1), "roll_finished_s": round(roll_finished, 1),
        "requests": stats["requests"], "technical_errors": stats["technical"],
        "technical_share_pct": round(100 * share, 3), "domain_409": stats["domain_409"],
        "other_4xx": stats["other_4xx"], "by_status": dict(by_status), "by_instance": dict(by_instance),
        "errors_sample": errors, "timeline": timeline,
        "notifications": {"injected": len(positions), "missing": missing, "ws": feed_result,
                          "duplicates_skipped": feed.duplicates if feed else None,
                          "from_history": feed.from_history if feed else None},
        "ok": share <= 0.005 and not missing and proc.returncode == 0,
    }


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--web", default=WEB)
    p.add_argument("--users", type=int, default=8)
    p.add_argument("--warmup", type=float, default=10)
    p.add_argument("--tail", type=float, default=10)
    p.add_argument("--roll", default=ROLL_CMD)
    p.add_argument("--out", default="results/web-rolling")
    a = p.parse_args()
    summary = asyncio.run(run(a))
    out = ROOT / a.out
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    s = summary
    print(f"\nзапитів {s['requests']} за {s['duration_s']} с; технічних помилок {s['technical_errors']} "
          f"({s['technical_share_pct']} %, межа 0,5 %); 409 – {s['domain_409']}; інші 4xx – {s['other_4xx']}")
    print(f"за екземплярами: {s['by_instance']}")
    n = s["notifications"]
    print(f"сповіщень додано {n['injected']}, не отримано {len(n['missing'])}; закриття WebSocket: "
          f"{[c['code'] for c in n['ws'].get('closes', [])]}")
    print(("PASS" if s["ok"] else "FAIL") + f"  О6.4 – {out / 'summary.json'}")
    sys.exit(0 if s["ok"] else 1)


if __name__ == "__main__":
    main()
