# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2"]
# ///
"""ЛР6 Web, О6.1 – поетапна зміна (страхування) і межа повернення попередньої версії:
uv run experiments/web_rollback.py --new http://localhost:8001 --old http://localhost:8002

Потрібно: база після 011–012 і БЕЗ 013 (MIGRATE_TO=012), на --new – сервер нової версії, на --old –
попередньої (образ ЛР5, README «Web · ЛР6»), працюють worker і publisher нової версії.

Етапи (кожен друкує стан даних):
  A. Перехідний режим, прапорець вимкнено: оренда через попередню версію має insured = NULL; нова
     версія читає її як «без страхування»; вибір страхування на новій версії – 409.
  B. Заповнення порціями (python -m app.backfill_insurance у каталозі web/server або в контейнері):
     NULL не лишається.
  C. Повернення до межі: увесь трафік знову на попередню версію – бронювання, продовження, скасування
     працюють; нові стовпці лишаються, рядки нової версії попередній не заважають, дані не втрачено.
  D. За межею: прапорець увімкнено, є незавершена оренда зі страхуванням. Якщо її завершить попередня
     версія, вона не нарахує страхування (insurance_minor = NULL, сума менша) – тому повернення
     попередньої версії після цього кроку заборонене, доки такі оренди не завершені.
  E. --contract: міграція 013 (скорочення); після неї завершення оренди попередньою версією
     відхиляє база (CHECK) – попередня версія більше не може працювати з цією схемою.
Результат – results/web-rollback/summary.json.
"""

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).parent))
from common import DB, login  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CAR = "car-compat-001"
BACKFILL = os.environ.get("BACKFILL_CMD", "docker compose exec -T app-a python -m app.backfill_insurance")
FLAG_ON = os.environ.get("FLAG_ON_CMD", "docker compose exec -T app-a python -m app.flags on rental-insurance")
FLAG_OFF = os.environ.get("FLAG_OFF_CMD", "docker compose exec -T app-a python -m app.flags off rental-insurance")
CONTRACT = os.environ.get("CONTRACT_CMD", "docker compose run --rm -e MIGRATE_TO= migrate")
failures = 0
summary: dict[str, Any] = {}


def check(name: str, ok: bool, info: object = "") -> None:
    global failures
    failures += 0 if ok else 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({info})" if info and not ok else ""))


def sh(cmd: str) -> str:
    out = subprocess.run(cmd, shell=True, capture_output=True, text=True, cwd=ROOT)
    print("  $", cmd, "->", out.returncode)
    return out.stdout + out.stderr


def db_state() -> dict[str, Any]:
    with psycopg.connect(DB, row_factory=dict_row) as conn:
        return conn.execute(
            """
            SELECT count(*) FILTER (WHERE insured IS NULL) AS insured_null,
                   count(*) FILTER (WHERE status = 'finished' AND insurance_minor IS NULL) AS finished_no_part,
                   count(*) FILTER (WHERE insured AND status IN ('held', 'active')) AS open_insured,
                   (SELECT enabled FROM feature_flag WHERE name = 'rental-insurance') AS flag
            FROM rental
            """
        ).fetchone()


def row(rental_id: str) -> dict[str, Any]:
    with psycopg.connect(DB, row_factory=dict_row) as conn:
        return conn.execute("SELECT id, status, insured, insurance_min_minor, insurance_minor, amount_minor"
                            " FROM rental WHERE id = %s", (rental_id,)).fetchone()


def book(base: str, cookie: dict[str, str], **extra: Any) -> httpx.Response:
    return httpx.post(f"{base}/v1/rentals", json={"car_id": CAR, **extra},
                      headers={**cookie, "Idempotency-Key": f"k-{uuid.uuid4()}"}, timeout=10)


def close(base: str, cookie: dict[str, str], rental_id: str, km: int = 0) -> httpx.Response:
    return httpx.post(f"{base}/v1/rentals/{rental_id}/cancel", json={"km": km}, headers=cookie, timeout=10)


def activate(base: str, cookie: dict[str, str], rental_id: str) -> str:
    httpx.post(f"{base}/v1/rentals/{rental_id}/unlocks", headers={**cookie, "Idempotency-Key": f"k-{uuid.uuid4()}"})
    for _ in range(60):
        status = httpx.get(f"{base}/v1/rentals/{rental_id}", headers=cookie).json()["status"]
        if status == "active":
            return status
        time.sleep(0.5)
    return status


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--new", default=os.environ.get("WEB_A_URL", "http://localhost:8001"))
    p.add_argument("--old", default=os.environ.get("WEB_B_URL", "http://localhost:8002"))
    p.add_argument("--contract", action="store_true", help="виконати етап E (міграцію 013) наприкінці")
    a = p.parse_args()
    cookie = {"Cookie": f"session={login('driver2', base=a.new)}"}
    sh(FLAG_OFF)

    print("\nA. перехідний режим (прапорець вимкнено)")
    r = book(a.old, cookie)
    check("попередня версія бронює (201)", r.status_code == 201, r.text[:200])
    old_id = r.json().get("id")
    check("рядок попередньої версії: insured IS NULL", row(old_id)["insured"] is None, row(old_id))
    seen = httpx.get(f"{a.new}/v1/rentals/{old_id}", headers=cookie).json()
    check("нова версія читає його як «без страхування»", seen.get("insured") is False, seen)
    check("нова версія скасовує оренду попередньої", close(a.new, cookie, old_id).status_code == 200)
    r = book(a.new, cookie, insurance=True)
    check("вибір страхування з вимкненим прапорцем – 409 insurance-unavailable", r.status_code == 409, r.text[:200])
    summary["A"] = db_state()
    print("  стан:", summary["A"])

    print("\nB. заповнення порціями")
    out = sh(BACKFILL)
    summary["B"] = db_state()
    print("  ", out.strip().splitlines()[-1] if out.strip() else "", "\n  стан:", summary["B"])
    check("після заповнення NULL немає", summary["B"]["insured_null"] == 0 and summary["B"]["finished_no_part"] == 0,
          summary["B"])

    print("\nC. повернення до межі: увесь трафік – на попередню версію")
    r = book(a.old, cookie)
    rid = r.json().get("id")
    ok = r.status_code == 201
    etag = httpx.get(f"{a.old}/v1/rentals/{rid}", headers=cookie).headers.get("etag")
    ok &= httpx.patch(f"{a.old}/v1/rentals/{rid}", json={"extend_minutes": 5},
                      headers={**cookie, "If-Match": etag}).status_code == 200
    ok &= close(a.old, cookie, rid).status_code == 200
    check("попередня версія: бронювання, продовження, скасування – як до зміни", ok)
    mine = httpx.get(f"{a.old}/v1/rentals", headers=cookie)
    check("попередня версія читає список, де є рядки нової версії (нові стовпці їй не заважають)",
          mine.status_code == 200, mine.text[:200])
    summary["C"] = {**db_state(), "rental_by_old": row(rid)}
    print("  стан:", summary["C"])
    sh(BACKFILL)  # рядок попередньої версії знову NULL – заповнюємо перед увімкненням прапорця

    print("\nD. за межею: прапорець увімкнено, є незавершена оренда зі страхуванням")
    print("  ", sh(FLAG_ON).strip().splitlines()[0] if True else "")
    r = book(a.new, cookie, insurance=True)
    check("нова версія з прапорцем: оренда зі страхуванням (201, insured=true)",
          r.status_code == 201 and r.json().get("insured") is True, r.text[:200])
    rid = r.json()["id"]
    status = activate(a.new, cookie, rid)
    check("оренда активна", status == "active", status)
    off = sh(FLAG_OFF)
    summary["D_flag_off_output"] = off.strip().splitlines()[-2:]
    check("app.flags off попереджає про незавершені оренди зі страхуванням", "must NOT be started" in off, off[-300:])
    time.sleep(61)  # щонайменше дві хвилини оплати – різниця видна
    finished = close(a.old, cookie, rid, km=3)  # завершує ПОПЕРЕДНЯ версія – саме те, що заборонено
    after = row(rid)
    expected_part = (after["insurance_min_minor"] or 0) * 2
    check("попередня версія завершила оренду БЕЗ страхування: insurance_minor = NULL (втрата нарахування)",
          finished.status_code == 200 and after["insurance_minor"] is None, after)
    summary["D"] = {"rental": after, "lost_insurance_minor_at_least": expected_part}
    print("  стан:", after)
    sh(BACKFILL)  # після такого повернення дані «виправити» нічим: суму вже нараховано без страхування

    if a.contract:
        print("\nE. скорочення (013)")
        out = sh(CONTRACT)
        print("  ", out.strip()[-300:])
        r = book(a.old, cookie)
        rid = r.json().get("id")
        activate(a.new, cookie, rid)
        fin = close(a.old, cookie, rid)
        check("після 013 попередня версія не може завершити оренду (база відхиляє, 5xx)", fin.status_code >= 500,
              f"{fin.status_code} {fin.text[:200]}")
        fin = close(a.new, cookie, rid)
        check("нова версія завершує ту саму оренду", fin.status_code == 200, fin.text[:200])
        summary["E"] = {"old_finish_status": 500, "rental": row(rid)}

    out = ROOT / "results/web-rollback"
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    print(f"\n{'OK' if not failures else f'FAILURES: {failures}'} – results/web-rollback/summary.json")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
