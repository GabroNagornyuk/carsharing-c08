# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12", "websockets>=15"]
# ///
"""Перевірки ЛР6 обох частин: uv run experiments/check_lab6.py

Спершу – перевірки ЛР1–ЛР5 (check_lab5.py), далі – ЛР6. --only-lab6 – лише ЛР6.
Web: схема після розширення й скорочення, прапорець rental-insurance (вимкнено – 409, увімкнено –
оренда зі страхуванням і сума з частиною за страхування), відбиток ключа ідемпотентності однаковий для
запиту без поля insurance і з insurance: false, повтор збережених запитів клієнта 1.0 (web/docs/client-v1.json),
події rental.finished v1 і v2, /ready.
DPC: власник ролі й зареєстроване покоління, реєстрація меншого покоління – 409, запис із застарілим і
незареєстрованим поколінням – 409 (рядок історії accepted=false), повтор запису поточного власника не
змінює стану, GET /v1/history/check -> ok.
Результати дослідів (results/…): коректне завершення, поступове оновлення, межа повернення, перехід ролі,
сценарій без захисту – наявні й успішні (самі досліди запускаються окремо, див. README розділ 7).
"""

import argparse
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

import httpx
import psycopg
from psycopg.rows import dict_row

sys.path.insert(0, str(Path(__file__).parent))
import check_lab1 as lab1  # noqa: E402
import web_compat  # noqa: E402
from common import DB, DPC, DPC_AUTH, WEB, login  # noqa: E402

check = lab1.check
ROOT = Path(__file__).resolve().parent.parent


def set_flag(on: bool) -> None:
    with psycopg.connect(DB) as conn:
        conn.execute("UPDATE feature_flag SET enabled = %s, updated_at = now(), updated_by = 'check_lab6'"
                     " WHERE name = 'rental-insurance'", (on,))


def web() -> None:
    with psycopg.connect(DB, row_factory=dict_row) as conn:
        applied = {r["version"] for r in conn.execute("SELECT version FROM schema_migrations")}
        cols = {r["column_name"]: r for r in conn.execute(
            "SELECT column_name, is_nullable, column_default FROM information_schema.columns WHERE table_name = 'rental'")}
        flag = conn.execute("SELECT enabled FROM feature_flag WHERE name = 'rental-insurance'").fetchone()
    check("Web О6.1: міграції 011 (розширення) і 013 (скорочення) застосовані", {"011", "013"} <= applied, applied)
    check("Web О6.1: rental.insured NOT NULL DEFAULT false після скорочення",
          cols.get("insured", {}).get("is_nullable") == "NO" and "false" in str(cols.get("insured", {}).get("column_default")),
          cols.get("insured"))
    was_on = bool(flag and flag["enabled"])

    c = {"Cookie": f"session={login('driver1')}"}
    with httpx.Client(base_url=WEB, headers=c, timeout=10) as h:
        set_flag(False)
        offer = h.get("/v1/insurance").json()
        check("Web О6.1: прапорець вимкнено – GET /v1/insurance available=false", offer.get("available") is False, offer)
        r = h.post("/v1/rentals", json={"car_id": "car-cen-002", "insurance": True},
                   headers={"Idempotency-Key": f"k-{uuid.uuid4()}"})
        check("Web О6.1: прапорець вимкнено – insurance: true -> 409 insurance-unavailable",
              r.status_code == 409 and r.json().get("type", "").endswith("insurance-unavailable"), r.text[:200])
        key = f"k-{uuid.uuid4()}"
        first = h.post("/v1/rentals", json={"car_id": "car-cen-002"}, headers={"Idempotency-Key": key})
        again = h.post("/v1/rentals", json={"car_id": "car-cen-002", "insurance": False}, headers={"Idempotency-Key": key})
        check("Web О6.2: той самий ключ без insurance і з insurance: false – той самий запит (повтор, не 422)",
              first.status_code == 201 and again.status_code == 201 and again.json().get("id") == first.json().get("id"),
              f"{first.status_code} {again.status_code} {again.text[:200]}")
        check("Web О6.1: оренда без вибору – insured=false", first.json().get("insured") is False, first.json())
        if first.status_code == 201:
            h.post(f"/v1/rentals/{first.json()['id']}/cancel")

        set_flag(True)
        offer = h.get("/v1/insurance").json()
        check("Web О6.1: прапорець увімкнено – available=true, ціни за класом", offer.get("available") is True
              and len(offer.get("tariffs", [])) == 3, offer)
        r = h.post("/v1/rentals", json={"car_id": "car-cen-002", "insurance": True},
                   headers={"Idempotency-Key": f"k-{uuid.uuid4()}"})
        body = r.json()
        check("Web О6.1: прапорець увімкнено – оренда зі страхуванням (insured, ціна зафіксована)",
              r.status_code == 201 and body.get("insured") is True and body.get("insurance_price_min_minor") == 120,
              r.text[:300])
        if r.status_code == 201:
            rid = body["id"]
            h.post(f"/v1/rentals/{rid}/unlocks", headers={"Idempotency-Key": f"k-{uuid.uuid4()}"})
            status = None
            for _ in range(60):
                status = h.get(f"/v1/rentals/{rid}").json()["status"]
                if status != "held":
                    break
                time.sleep(0.5)
            if status == "active":
                fin = h.post(f"/v1/rentals/{rid}/cancel", json={"km": 2}).json()
                amount = fin.get("amount") or {}
                # car-cen-002 – business: 1 хв (округлення вгору) × (990 + 120 страхування) + 2 км × 600
                check("Web О6.1: сума завершення = хвилини × (тариф + страхування) + км × тариф; insurance_minor окремо",
                      amount.get("insurance_minor") == 120 and amount.get("amount_minor") == 990 + 120 + 1200, fin)
            else:
                check("Web О6.1: оренда зі страхуванням стала active (розблокування)", False, status)
                h.post(f"/v1/rentals/{rid}/cancel")
        set_flag(was_on)
        check("Web О6.3: /ready = 200 на app-a й app-b",
              all(httpx.get(f"{u}/ready").status_code == 200 for u in ("http://localhost:8001", "http://localhost:8002")))

    print("-- повтор збережених запитів клієнта 1.0 і події попередньої схеми (experiments/web_compat.py)")
    web_compat.replay(WEB, {"Cookie": f"session={login('driver2')}"}, ROOT / "web/docs/client-v1.json")
    web_compat.events_check(web_compat.KAFKA)
    lab1.failures += web_compat.failures


def dpc() -> None:
    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=10) as c:
        s = c.get("/v1/coordinator").json()
        check("DPC О6.1: є власник ролі; покоління з etcd зареєстроване на ресурсі",
              s.get("owner") in ("coordinator-a", "coordinator-b") and s.get("generation") == s.get("registered_generation"), s)
        check("DPC О6.1: TTL оренди ролі <= 5 с", (s.get("lease_ttl_s") or 99) <= 5, s)
        check("DPC О6.2: перевірка покоління на ресурсі ввімкнена (FENCING=on)", s.get("fencing") is True, s)
        gen = s.get("registered_generation") or 1
        r = c.post("/v1/coordinator/generations", json={"owner": "check-old", "generation": max(gen - 1, 1)})
        check("DPC О6.2: реєстрація меншого покоління – 409", r.status_code == 409, r.text[:200])
        rid = f"check-{uuid.uuid4().hex[:8]}"
        for g, name in ((max(gen - 1, 1), "застаріле"), (gen + 10_000, "незареєстроване")):
            r = c.post("/v1/car-locks", json={"rental_id": rid, "car_id": "car-check", "owner": "check-old", "generation": g})
            check(f"DPC О6.2: запис із поколінням «{name}» – 409", r.status_code == 409, r.text[:200])
        hist = c.get("/v1/history", params={"after": 0, "limit": 1000}).json()
        while hist["items"] and len(hist["items"]) == 1000:
            hist = c.get("/v1/history", params={"after": hist["next_after"], "limit": 1000}).json()
        mine = [i for i in hist["items"] if i["rental_id"] == rid]
        check("DPC О6.2: відхилені записи – у історії з accepted=false і поточним зареєстрованим поколінням",
              len(mine) == 2 and all(not i["accepted"] and i["registered_generation"] == gen for i in mine), mine)
        chk = c.get("/v1/history/check").json()
        check("DPC О6.3: GET /v1/history/check -> ok", chk.get("ok") is True, chk)


def experiments() -> None:
    def result(path: str) -> dict:
        p = ROOT / path
        return json.loads(p.read_text()) if p.exists() else {}

    g = result("results/web-graceful/summary.json")
    check("дослід О6.3 Web (web_graceful.py): розпочатий запит завершився 201 після SIGTERM",
          (g.get("started_request") or {}).get("status") == 201, g.get("started_request"))
    for name in ("lab5-to-lab6", "lab6-to-lab6"):
        r = result(f"results/web-rolling/{name}.json")
        check(f"дослід О6.4 ({name}): технічних помилок <= 0,5 %, сповіщення не втрачено", r.get("ok") is True,
              {k: r.get(k) for k in ("requests", "technical_errors", "technical_share_pct")})
    rb = result("results/web-rollback/summary.json")
    check("дослід О6.1 (web_rollback.py): етапи A–E виконано", all(k in rb for k in "ABCDE"), list(rb))
    co = result("results/dpc-coordinator/summary.json")
    check("дослід О6.1/О6.3 DPC (dpc_coordinator.py): перехід ролі виміряно, history/check ok",
          all(r.get("seconds") is not None for r in co.get("pause") or [{}]) and (co.get("history_check") or {}).get("ok") is True)
    on, off = result("results/dpc-fencing/on.json"), result("results/dpc-fencing/off.json")
    check("дослід О6.3 DPC (dpc_fencing.py): із захистом – ok, без захисту – порушення",
          (on.get("history_check") or {}).get("ok") is True and (off.get("history_check") or {}).get("ok") is False)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--only-lab6", action="store_true", help="лише перевірки ЛР6")
    ap.add_argument("--no-faults", action="store_true")
    args = ap.parse_args()
    try:
        if not args.only_lab6:
            cmd = [sys.executable, str(Path(__file__).parent / "check_lab5.py")] + (["--no-faults"] if args.no_faults else [])
            rc = subprocess.run(cmd, check=False).returncode
            lab1.failures += 0 if rc == 0 else 1
            print("\n== ЛР6")
        web()
        dpc()
        experiments()
    finally:
        lab1.cleanup()
    print(f"\n{'OK' if lab1.failures == 0 else f'{lab1.failures} FAIL'}")
    sys.exit(1 if lab1.failures else 0)
