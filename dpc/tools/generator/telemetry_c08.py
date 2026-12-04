"""Генератор подій потоку telemetry для C08 (ЛР5 DPC, О5.1) – власний, за правилами комплекту.

    python dpc/tools/generator/telemetry_c08.py --scenario normal --out data/telemetry/normal.jsonl

Подія: {event_id, car_id, zone, power_kw, event_time}. Стабільний ідентифікатор – event_id
(«t-<авто>-<номер виміру>»), час події – event_time (UTC, ISO 8601 з мілісекундами).
Картка: «для контрольного набору вимірювання надходять через однакові проміжки часу» – кожне з
20 авто демоданих надсилає вимір кожні PERIOD_S = 60 с від START протягом MINUTES хвилин
(авто зсунуті на n секунд, щоб виміри різних авто не збігались у часі). power_kw – потужність
(кВт, один знак після коми): рух 5–60 кВт, рекуперація – від’ємна, стоянка – 0.

Сценарії (базові події однакові в усіх, змінюється лише доставка):
  normal      – за часом події;
  late        – LATE_SHARE подій затримано на 1–LATE_MAX хв (картка: блок у підземному паркінгу
                надсилає дані до 5 хв пізніше; частина – пізніше за 5 хв, щоб було що відкидати);
  duplicates  – DUP_SHARE подій отримують точну копію з тим самим event_id (через 0–2 хв доставки);
  boundary    – додаються події точно на межах хвилин від START і за 1 мс до них (префікс boundary-).
Останньою йде службова подія tick (car_id = "tick") з часом START + MINUTES + TICK_AFTER хв: вона
просуває межу часу подій (watermark), але в показник не входить.
Відтворюваність: seed фіксований, затримки й повтори мають власні генератори випадкових чисел.
"""

import argparse
import hashlib
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

START = datetime(2026, 10, 12, 6, 0, tzinfo=UTC)   # 06:00 UTC – «години від 6:00» картки
MINUTES = 120
PERIOD_S = 60
TICK_AFTER = 30
LATE_SHARE, LATE_MAX = 0.1, 8
DUP_SHARE = 0.05

CARS = ([(f"car-air-{n:03d}", "airport") for n in range(1, 11)]
        + [(f"car-cen-{n:03d}", "center") for n in range(1, 7)]
        + [(f"car-pod-{n:03d}", "podil") for n in range(1, 5)])


def rng(seed: int, purpose: str) -> random.Random:
    return random.Random(int.from_bytes(hashlib.blake2b(f"{seed}/{purpose}".encode(), digest_size=8).digest()))


def iso(t: datetime) -> str:
    return t.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def base(seed: int) -> list[dict]:
    rnd = rng(seed, "power")
    events = []
    for idx, (car, zone) in enumerate(CARS):
        for k in range(MINUTES * 60 // PERIOD_S):
            t = START + timedelta(seconds=k * PERIOD_S + idx)
            mode = rnd.random()
            power = 0.0 if mode < 0.2 else (-round(rnd.uniform(1, 15), 1) if mode < 0.3 else round(rnd.uniform(5, 60), 1))
            events.append({"event_id": f"t-{car}-{k:04d}", "car_id": car, "zone": zone,
                           "power_kw": power, "event_time": iso(t), "_t": t})
    events.sort(key=lambda e: e["_t"])
    return events


def tick(minutes_after: int = TICK_AFTER) -> dict:
    t = START + timedelta(minutes=MINUTES + minutes_after)
    return {"event_id": "tick-end", "car_id": "tick", "zone": "tick", "power_kw": 0.0, "event_time": iso(t), "_t": t}


def scenario(name: str, seed: int) -> tuple[list[dict], dict]:
    events = base(seed)
    stats = {"base": len(events)}
    if name == "late":
        rnd = rng(seed, "late")
        delivered = []
        late = 0
        for e in events:
            delay = timedelta(0)
            if rnd.random() < LATE_SHARE:
                delay = timedelta(seconds=rnd.uniform(60, LATE_MAX * 60))
                late += 1
            delivered.append((e["_t"] + delay, e))
        delivered.sort(key=lambda p: p[0])
        events = [e for _, e in delivered]
        stats["late"] = late
    elif name == "duplicates":
        rnd = rng(seed, "duplicates")
        delivered = []
        dups = 0
        for e in events:
            delivered.append((e["_t"], e))
            if rnd.random() < DUP_SHARE:
                delivered.append((e["_t"] + timedelta(seconds=rnd.uniform(0, 120)), dict(e)))
                dups += 1
        delivered.sort(key=lambda p: p[0])
        events = [e for _, e in delivered]
        stats["duplicates"] = dups
    elif name == "boundary":
        rnd = rng(seed, "boundary")
        extra = []
        for m in range(0, MINUTES + 1, 15):
            for delta, tag in ((timedelta(0), "at"), (timedelta(milliseconds=-1), "before")):
                car, zone = CARS[m % len(CARS)]
                t = START + timedelta(minutes=m) + delta
                extra.append({"event_id": f"boundary-{tag}-{m:03d}", "car_id": car, "zone": zone,
                              "power_kw": round(rnd.uniform(5, 60), 1), "event_time": iso(t), "_t": t})
        events = sorted(events + extra, key=lambda e: e["_t"])
        stats["boundary"] = len(extra)
    elif name != "normal":
        raise SystemExit(f"unknown scenario {name}")
    events.append(tick())
    stats["total"] = len(events)
    return events, stats


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenario", default="normal", choices=["normal", "late", "duplicates", "boundary"])
    ap.add_argument("--seed", type=int, default=8)
    ap.add_argument("--out", required=True)
    args = ap.parse_args()
    events, stats = scenario(args.scenario, args.seed)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w") as f:
        for e in events:
            f.write(json.dumps({k: v for k, v in e.items() if k != "_t"}) + "\n")
    print(json.dumps({"scenario": args.scenario, **stats, "out": str(out)}))


if __name__ == "__main__":
    main()
