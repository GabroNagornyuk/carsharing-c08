# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2"]
# ///
"""ЛР6 Web, О6.3 – коректне завершення app-a після SIGTERM: uv run experiments/web_graceful.py

Режим досліду: DRAIN_DELAY_S=0.5 (типово 2 с), щоб розпочатий запит гарантовано тривав і після
закриття сокета: `DRAIN_DELAY_S=0.5 docker compose up -d app-a`.

  1. розпочатий запит: POST /v1/rentals на app-a напряму чекає на блокування рядка авто, яке сценарій
     тримає в окремій транзакції (--hold с);
  2. STOP_CMD (типово `docker compose stop -t 30 app-a`) надсилає SIGTERM;
  3. одразу після сигналу: /ready = 503, /health ще 200, але з Connection: close;
  4. після DRAIN_DELAY_S: нове з'єднання з app-a відхиляється – процес більше не приймає роботу;
  5. блокування знято – розпочатий запит завершується 201 (а не обривається);
  6. увесь цей час запити через nginx успішні (їх обслуговує app-b);
  7. START_CMD (типово `docker compose up -d app-a`) – app-a знову готовий.
Результат – results/web-graceful/summary.json.
"""

import argparse
import json
import os
import shlex
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import psycopg

sys.path.insert(0, str(Path(__file__).parent))
from common import DB, WEB, login  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
STOP = os.environ.get("STOP_CMD", "docker compose stop -t 30 app-a")
START = os.environ.get("START_CMD", "docker compose up -d app-a")
CAR = "car-pod-001"
failures = 0
log: list[dict[str, Any]] = []


def check(name: str, ok: bool, info: object = "") -> None:
    global failures
    failures += 0 if ok else 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({info})" if info and not ok else ""))


def note(t0: float, what: str, **kw: Any) -> None:
    log.append({"t": round(time.monotonic() - t0, 3), "what": what, **kw})


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--app", default=os.environ.get("WEB_A_URL", "http://localhost:8001"))
    p.add_argument("--web", default=WEB)
    p.add_argument("--drain-delay", type=float, default=float(os.environ.get("DRAIN_DELAY_S", "0.5")))
    p.add_argument("--hold", type=float, default=1.6, help="скільки тримати блокування авто (менше за statement_timeout 2 с)")
    a = p.parse_args()
    cookie = {"Cookie": f"session={login('driver1', base=a.web)}"}

    check("до сигналу: /ready = 200", httpx.get(f"{a.app}/ready").status_code == 200)
    with psycopg.connect(DB) as lock_conn:
        lock_conn.execute("UPDATE rental SET status = 'cancelled' WHERE car_id = %s AND status = 'held'", (CAR,))
        lock_conn.commit()
        lock_conn.execute("SELECT 1 FROM car WHERE id = %s FOR UPDATE", (CAR,))  # транзакція відкрита
        t0 = time.monotonic()
        slow: dict[str, Any] = {}

        def started_request() -> None:
            try:
                r = httpx.post(f"{a.app}/v1/rentals", json={"car_id": CAR}, timeout=30,
                               headers={**cookie, "Idempotency-Key": f"k-{uuid.uuid4()}"})
                slow.update(status=r.status_code, instance=r.headers.get("x-instance"), body=r.json())
            except httpx.HTTPError as exc:
                slow.update(status=type(exc).__name__)
            note(t0, "started request finished", status=slow.get("status"))

        th = threading.Thread(target=started_request)
        th.start()
        time.sleep(0.2)
        note(t0, "SIGTERM", cmd=STOP)
        stopper = subprocess.Popen(shlex.split(STOP), cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        time.sleep(0.15)
        ready = httpx.get(f"{a.app}/ready")
        health = httpx.get(f"{a.app}/health")
        note(t0, "/ready during drain", status=ready.status_code)
        check("після SIGTERM: /ready = 503", ready.status_code == 503, ready.status_code)
        check("після SIGTERM: відповідь із Connection: close (клієнт іде до іншого екземпляра)",
              health.headers.get("connection") == "close", dict(health.headers))
        time.sleep(a.drain_delay + 0.3)
        try:
            r = httpx.get(f"{a.app}/health", timeout=2)
            refused = f"answered {r.status_code}"
        except httpx.ConnectError:
            refused = "refused"
        note(t0, "new connection after drain delay", result=refused)
        check("після DRAIN_DELAY_S нове з'єднання відхиляється (сокет закрито)", refused == "refused", refused)
        via_nginx = [httpx.get(f"{a.web}/v1/cars", params={"zone": "airport"}, headers=cookie).status_code for _ in range(20)]
        check("запити через nginx у цей час успішні (20 з 20)", via_nginx.count(200) == 20, via_nginx)
        rest = a.hold - (time.monotonic() - t0)
        if rest > 0:
            time.sleep(rest)
        note(t0, "lock released")
        lock_conn.rollback()
    th.join(30)
    check("розпочатий до сигналу запит завершився 201 від app-a", slow.get("status") == 201 and slow.get("instance") == "app-a",
          slow)
    stopper.wait(60)
    note(t0, "process exited", code=stopper.returncode)
    if slow.get("status") == 201:
        httpx.post(f"{a.web}/v1/rentals/{slow['body']['id']}/cancel", headers=cookie)
    subprocess.run(shlex.split(START), cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(60):
        try:
            if httpx.get(f"{a.app}/ready", timeout=2).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    note(t0, "ready again")
    check("після запуску: /ready = 200", httpx.get(f"{a.app}/ready").status_code == 200)
    out = ROOT / "results/web-graceful"
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps({"timeline": log, "started_request": slow}, ensure_ascii=False,
                                                 indent=2, default=str))
    for e in log:
        print(f"  {e['t']:6.2f} с  {e['what']}  {({k: v for k, v in e.items() if k not in ('t', 'what')}) or ''}")
    print(f"\n{'OK' if not failures else f'FAILURES: {failures}'} – results/web-graceful/summary.json")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
