# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28"]
# ///
"""ЛР6 DPC, О6.1 і О6.3 – перехід ролі й старий власник після паузи: uv run experiments/dpc_coordinator.py

Працюють api, etcd, coordinator-a, coordinator-b (LEASE_TTL_S=5). Під час досліду сценарій безперервно
створює завершені оренди в зоні loadtest (POST /v1/rental-starts -> done -> /end), тож у власника ролі
завжди є команди блокування.

  1. Зупинка власника (STOP_CMD, SIGTERM): координатор відкликає оренду – роль переходить одразу.
  2. Пауза власника (PAUSE_CMD) на TTL + 4 с: оренда спливає, роль бере інший координатор і реєструє
     нове покоління на ресурсі. Після UNPAUSE_CMD старий власник продовжує з місця зупинки – з командою
     в руках і старим поколінням; ресурс відхиляє його запис (409, рядок історії accepted=false).
  3. GET /v1/history/check – інваріант: після реєстрації нового покоління не прийнято жодного запису старого.

Час переходу ролі – від повернення команди зупинки/паузи до першого опитування GET /v1/coordinator
(кожні 50 мс), у якому ресурс уже має зареєстроване НОВЕ покоління іншого координатора (тобто роль
перейшла й новий власник може писати), а не лише змінився ключ у etcd. Окремо – момент зміни ключа в etcd.

Команди (типово для Docker Compose; {name} – coordinator-a або coordinator-b):
  STOP_CMD="docker compose stop {name}"   START_CMD="docker compose start {name}"
  PAUSE_CMD="docker compose pause {name}" UNPAUSE_CMD="docker compose unpause {name}"
Результат – results/dpc-coordinator/summary.json.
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

sys.path.insert(0, str(Path(__file__).parent))
from common import DPC, DPC_AUTH  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
CMD = {
    "stop": os.environ.get("STOP_CMD", "docker compose stop {name}"),
    "start": os.environ.get("START_CMD", "docker compose start {name}"),
    "pause": os.environ.get("PAUSE_CMD", "docker compose pause {name}"),
    "unpause": os.environ.get("UNPAUSE_CMD", "docker compose unpause {name}"),
}
OTHER = {"coordinator-a": "coordinator-b", "coordinator-b": "coordinator-a"}
failures = 0


def check(name: str, ok: bool, info: object = "") -> None:
    global failures
    failures += 0 if ok else 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({info})" if info and not ok else ""))


def run(kind: str, name: str) -> None:
    subprocess.run(shlex.split(CMD[kind].format(name=name)), cwd=ROOT, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def coordinator(c: httpx.Client) -> dict[str, Any]:
    return c.get("/v1/coordinator").json()


def feeder(stop: threading.Event, stats: dict[str, int]) -> None:
    """Завершені оренди в зоні loadtest: старт -> (done) -> завершення; авто щоразу нове."""
    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=10) as c:
        pending: list[str] = []
        while not stop.is_set():
            cid = f"lock-{uuid.uuid4().hex[:12]}"
            r = c.post("/v1/rental-starts", json={"command_id": cid, "car_id": f"car-{cid}", "driver_id": "u-driver-1",
                                                  "zone": "loadtest"}, headers={"Idempotency-Key": f"k-{cid}"})
            if r.status_code == 202:
                pending.append(cid)
                stats["starts"] += 1
            for p in list(pending):
                if c.post(f"/v1/rental-starts/{p}/end").status_code == 200:
                    pending.remove(p)
                    stats["ends"] += 1
            stop.wait(0.3)


def wait_takeover(c: httpx.Client, old_owner: str, old_gen: int, t0: float, timeout: float = 30) -> dict[str, Any]:
    etcd_changed = None
    while time.monotonic() - t0 < timeout:
        s = coordinator(c)
        if etcd_changed is None and s["owner"] not in (None, old_owner):
            etcd_changed = time.monotonic() - t0
        if s["registered_owner"] == OTHER[old_owner] and (s["registered_generation"] or 0) > old_gen:
            return {"seconds": round(time.monotonic() - t0, 3), "etcd_key_changed_s": round(etcd_changed or 0, 3),
                    "new_owner": s["registered_owner"], "new_generation": s["registered_generation"]}
        time.sleep(0.05)
    return {"seconds": None}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--ttl", type=float, default=5)
    p.add_argument("--pause-extra", type=float, default=4, help="пауза довша за TTL на стільки секунд")
    p.add_argument("--repeats", type=int, default=3, help="скільки разів повторити паузу")
    a = p.parse_args()
    summary: dict[str, Any] = {"ttl_s": a.ttl}
    stop = threading.Event()
    stats = {"starts": 0, "ends": 0}
    th = threading.Thread(target=feeder, args=(stop, stats), daemon=True)
    th.start()
    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=10) as c:
        s = coordinator(c)
        check("є власник ролі, його покоління зареєстроване на ресурсі",
              s["owner"] is not None and s["owner"] == s["registered_owner"] and s["generation"] == s["registered_generation"], s)
        check(f"TTL оренди ролі <= 5 с (lease_ttl_s = {s['lease_ttl_s']})", s["lease_ttl_s"] <= 5)
        time.sleep(3)

        # 1. зупинка власника
        owner, gen = s["owner"], s["generation"]
        print(f"\n1. зупинка власника {owner} (покоління {gen})")
        run("stop", owner)
        t0 = time.monotonic()
        took = wait_takeover(c, owner, gen, t0)
        print(f"   роль у {took.get('new_owner')} (покоління {took.get('new_generation')}) за {took['seconds']} с")
        check("після зупинки роль перейшла до іншого координатора", took["seconds"] is not None, took)
        summary["stop"] = {"old_owner": owner, "old_generation": gen, **took}
        run("start", owner)
        time.sleep(3)

        # 2. пауза власника довше за TTL (--repeats разів; щоразу власник – той, хто зараз має роль)
        summary["pause"] = []
        for n in range(1, a.repeats + 1):
            s = coordinator(c)
            owner, gen = s["registered_owner"], s["registered_generation"]
            hist_before = c.get("/v1/history", params={"limit": 1000}).json()["next_after"]
            while True:  # останній id історії
                page = c.get("/v1/history", params={"after": hist_before, "limit": 1000}).json()
                if not page["items"]:
                    break
                hist_before = page["next_after"]
            pause_s = a.ttl + a.pause_extra
            print(f"\n2.{n} пауза власника {owner} (покоління {gen}) на {pause_s} с")
            run("pause", owner)
            t0 = time.monotonic()
            took = wait_takeover(c, owner, gen, t0)
            print(f"   роль у {took.get('new_owner')} (покоління {took.get('new_generation')}) за {took['seconds']} с "
                  f"(ключ у etcd змінився через {took.get('etcd_key_changed_s')} с)")
            check("під час паузи роль перейшла й нове покоління зареєстровано на ресурсі", took["seconds"] is not None, took)
            rest = pause_s - (time.monotonic() - t0)
            if rest > 0:
                time.sleep(rest)
            run("unpause", owner)
            print(f"   {owner} відновлено")
            time.sleep(4)
            items = c.get("/v1/history", params={"after": hist_before, "limit": 1000}).json()["items"]
            old_writes = [i for i in items if i["op"] == "lock" and i["owner"] == owner and i["generation"] == gen]
            after_new = [i for i in old_writes if i["registered_generation"] and i["registered_generation"] > gen]
            rejected = [i for i in after_new if not i["accepted"]]
            print(f"   записів старого власника зі старим поколінням після реєстрації нового: {len(after_new)}, "
                  f"відхилено: {len(rejected)}")
            check("жоден запис старого покоління після реєстрації нового не прийнято",
                  all(not i["accepted"] for i in after_new), after_new)
            summary["pause"].append({"run": n, "owner": owner, "generation": gen, "pause_s": pause_s, **took,
                                     "old_writes_after_new_registration": len(after_new), "rejected": len(rejected),
                                     "rejected_rows": rejected})
        stop.set()
        th.join(10)
        time.sleep(1)
        chk = c.get("/v1/history/check").json()
        check("GET /v1/history/check: ok", chk["ok"], chk)
        summary["history_check"] = chk
        summary["feeder"] = stats
        s = coordinator(c)
        summary["final"] = s
    out = ROOT / "results/dpc-coordinator"
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    print(f"\n{'OK' if not failures else f'FAILURES: {failures}'} – results/dpc-coordinator/summary.json")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
