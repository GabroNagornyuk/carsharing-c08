# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12"]
# ///
"""Досліди ЛР5 DPC: потік telemetry, дублі, запізнення, відновлення, порівняння з пакетним розрахунком.

    uv run experiments/dpc_stream.py all          # усе підряд (~10 хв)
    uv run experiments/dpc_stream.py dedup        # О5.1: дублі з усуненням і без, порівняння з normal
    uv run experiments/dpc_stream.py late         # О5.3: допустиме запізнення 2 і 6 хв на тій самій послідовності
    uv run experiments/dpc_stream.py recovery     # О5.4: kill -9 драйвера й повтор мікропакета після COMMIT
    uv run experiments/dpc_stream.py compare      # О5.5 і межі вікон: потік = пакетний розрахунок
    uv run experiments/dpc_stream.py profile      # Д5.1: другий профіль вікна (5 хв без перекриття)

Кожен запуск потокової задачі має власне ім'я run, власну тему Kafka з ОДНІЄЮ партицією (порядок
доставки = порядок файлу) і власну контрольну точку. Події надсилає сам сценарій (aiokafka, acks=all)
з однаковою паузою між подіями й запам'ятовує момент надсилання кожної – для затримки результату.
Запуск і зупинка задачі – шаблони команд (типово docker compose; поза Docker – змінні STREAM_START /
STREAM_KILL, див. results/README-stand.md):
  STREAM_START="docker compose run -d --rm --name stream-{run} -e STREAM_RUN={run} -e TELEMETRY_TOPIC={topic}
                -e WATERMARK_MINUTES={wm} -e WINDOW_MINUTES={win} -e SLIDE_MINUTES={slide} -e DEDUP={dedup}
                -e MAX_OFFSETS_PER_TRIGGER={max_offsets} -e TRIGGER_S={trigger} stream"
  STREAM_KILL="docker kill stream-{run}"
"""

import argparse
import asyncio
import json
import os
import shlex
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

import httpx
import psycopg
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "dpc/tools/generator"))
import telemetry_c08 as gen  # noqa: E402

sys.path.insert(0, str(Path(__file__).parent))
from common import DB, DPC, DPC_AUTH  # noqa: E402

KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
FAULT_DIR = os.environ.get("FAULT_DIR_LOCAL")
START_CMD = os.environ.get("STREAM_START", (
    "docker compose run -d --rm --name stream-{run} -e STREAM_RUN={run} -e TELEMETRY_TOPIC={topic}"
    " -e WATERMARK_MINUTES={wm} -e WINDOW_MINUTES={win} -e SLIDE_MINUTES={slide} -e DEDUP={dedup}"
    " -e MAX_OFFSETS_PER_TRIGGER={max_offsets} -e TRIGGER_S={trigger} stream"))
KILL_CMD = os.environ.get("STREAM_KILL", "docker kill stream-{run}")
LAST_END = gen.START + timedelta(minutes=gen.MINUTES + 15)  # кінець останнього вікна 15 хв


def sh(template: str, **kw: object) -> None:
    subprocess.run(shlex.split(template.format(**kw)), check=True, cwd=ROOT, stdout=subprocess.DEVNULL)


CHECKPOINTS = os.environ.get("STREAM_CHECKPOINTS")  # поза Docker – каталог контрольних точок


def reset(run: str) -> None:
    """Новий запуск з нуля: рядки run і контрольна точка (відновлення О5.4 її, навпаки, зберігає)."""
    if CHECKPOINTS:
        subprocess.run(["rm", "-rf", f"{CHECKPOINTS}/stream-{run}"], check=True)
    else:
        subprocess.run(["docker", "compose", "run", "--rm", "--entrypoint", "rm", "stream", "-rf",
                        f"/data/checkpoints/stream-{run}"], cwd=ROOT, check=True, capture_output=True)
    with psycopg.connect(DB) as conn:
        for t in ("panel_window", "panel_batch", "stream_progress", "panel_run"):
            conn.execute(f"DELETE FROM {t} WHERE run = %s", (run,))


async def make_topic(topic: str) -> None:
    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA)
    await admin.start()
    try:
        if topic in await admin.list_topics():
            await admin.delete_topics([topic])
            await asyncio.sleep(2)
        await admin.create_topics([NewTopic(topic, num_partitions=1, replication_factor=1)])
    finally:
        await admin.close()


async def send(topic: str, events: list[dict], pace_ms: float) -> list[float]:
    """Події по одній у порядку файлу; повертає момент підтвердження брокером кожної (unix-час)."""
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA, acks="all")
    await producer.start()
    sent = []
    try:
        for e in events:
            await producer.send_and_wait(topic, key=e["car_id"].encode(), value=json.dumps(e).encode())
            sent.append(time.time())
            await asyncio.sleep(pace_ms / 1000)
    finally:
        await producer.stop()
    return sent


def start(run: str, topic: str, *, wm: int = 5, win: int = 15, slide: int = 1, dedup: str = "on",
          max_offsets: int = 50, trigger: int = 1) -> None:
    sh(START_CMD, run=run, topic=topic, wm=wm, win=win, slide=slide, dedup=dedup, max_offsets=max_offsets,
       trigger=trigger)


def kill(run: str) -> None:
    sh(KILL_CMD, run=run)


def panel(run: str) -> dict:
    return httpx.get(f"{DPC}/v1/panel", params={"run": run}, headers=DPC_AUTH, timeout=30).json()


def batch(run: str) -> dict:
    return httpx.get(f"{DPC}/v1/panel/batch", params={"run": run}, headers=DPC_AUTH, timeout=120).json()


def wait_ready(run: str, limit_s: float = 120) -> None:
    """Задача запущена й зареєструвала run (панель відповідає 200)."""
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit_s:
        r = httpx.get(f"{DPC}/v1/panel", params={"run": run}, headers=DPC_AUTH, timeout=30)
        if r.status_code == 200:
            time.sleep(3)
            return
        time.sleep(1)
    raise SystemExit(f"stream {run} did not start")


def wait_final(run: str, end: datetime = LAST_END, limit_s: float = 300) -> dict:
    """Межа часу подій пройшла кінець останнього вікна і кількість вікон не змінюється 2 опитування."""
    t0, prev, stable = time.monotonic(), -1, 0
    while time.monotonic() - t0 < limit_s:
        p = panel(run)
        wm = p.get("watermark")
        if wm and datetime.fromisoformat(wm) >= end and p["count"] == prev:
            stable += 1
            if stable >= 2:
                return p
        else:
            stable = 0
        prev = p.get("count", -1)
        time.sleep(2)
    raise SystemExit(f"stream {run} did not finalize")


def strip(w: dict) -> dict:
    return {k: v for k, v in w.items() if k not in ("batch_id", "written_at")}


def compare(a: list[dict], b: list[dict]) -> dict:
    key = lambda w: (w["car_id"], w["window_start"])  # noqa: E731
    A, B = {key(w): strip(w) for w in a}, {key(w): strip(w) for w in b}
    common = A.keys() & B.keys()
    return {"windows_a": len(A), "windows_b": len(B), "only_a": len(A.keys() - B.keys()),
            "only_b": len(B.keys() - A.keys()), "different_values": sum(1 for k in common if A[k] != B[k]),
            "equal": A == B}


async def run_once(run: str, scenario: str, *, pace_ms: float = 20, **opts: object) -> dict:
    events, stats = gen.scenario(scenario, 8)
    topic = f"telemetry-{run}"
    reset(run)
    await make_topic(topic)
    start(run, topic, **opts)
    wait_ready(run)
    sent = await send(topic, [{k: v for k, v in e.items() if k != "_t"} for e in events], pace_ms)
    p = wait_final(run)
    kill(run)  # результат зафіксовано; задача далі не потрібна (звільняє пам'ять для наступного запуску)
    return {"run": run, "scenario": scenario, "generator": stats, "topic": topic, "options": opts,
            "pace_ms": pace_ms, "events": events, "sent": sent, "panel": p}


def save(name: str, data: dict) -> None:
    out = ROOT / "results" / name
    out.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str))
    print(f"-> {out.relative_to(ROOT)}")


# ---------------------------------------------------------------- досліди


async def exp_dedup() -> dict:
    normal = await run_once("normal", "normal")
    dup = await run_once("dup", "duplicates")
    nodup = await run_once("dup-off", "duplicates", dedup="off")
    res = {
        "duplicates_sent": dup["generator"]["duplicates"],
        "dedup_on_vs_normal": compare(dup["panel"]["windows"], normal["panel"]["windows"]),
        "dedup_off_vs_normal": compare(nodup["panel"]["windows"], normal["panel"]["windows"]),
        "events_counted": {r["run"]: sum(w["events"] for w in r["panel"]["windows"]) // 15
                           for r in (normal, dup, nodup)},
        "horizon": "dropDuplicatesWithinWatermark(event_id), горизонт = допустиме запізнення 5 хв;"
                   " копії надходять через 0–2 хв після оригіналу",
    }
    print(json.dumps(res, ensure_ascii=False, indent=1))
    save("dpc-o5.1-duplicates.json", res)
    return res


def lateness(events: list[dict], wm_min: int) -> dict:
    """Оцінка за порядком доставки: подія «позаду межі», якщо її час < max(часу подій до неї) − wm."""
    mx, behind, late = None, 0, 0
    for e in events:
        if e["car_id"] == "tick":
            continue
        t = e["_t"]
        if mx is not None and t < mx:
            late += 1
            if t < mx - timedelta(minutes=wm_min):
                behind += 1
        mx = t if mx is None or t > mx else mx
    return {"out_of_order": late, "behind_watermark_estimate": behind}


def latency(res: dict, wm_min: int) -> dict:
    """Затримка вікна: written_at − момент надсилання першої події з часом >= кінець вікна + запізнення."""
    events, sent = res["events"], res["sent"]
    times = [e["_t"] for e in events]
    lat = []
    for w in res["panel"]["windows"]:
        end = datetime.fromisoformat(w["window_end"].replace("Z", "+00:00")) + timedelta(minutes=wm_min)
        idx = next((i for i, t in enumerate(times) if t >= end), None)
        if idx is None:
            continue
        lat.append(datetime.fromisoformat(w["written_at"]).timestamp() - sent[idx])
    lat.sort()
    # окремо: від моменту, коли в потоці з'явився кінець вікна (без запізнення), – повна затримка результату
    full = []
    for w in res["panel"]["windows"]:
        end = datetime.fromisoformat(w["window_end"].replace("Z", "+00:00"))
        idx = next((i for i, t in enumerate(times) if t >= end), None)
        if idx is not None:
            full.append(datetime.fromisoformat(w["written_at"]).timestamp() - sent[idx])
    full.sort()
    q = lambda v, p: round(v[min(len(v) - 1, int(p * len(v)))], 2) if v else None  # noqa: E731
    return {"from_window_end_p50_s": q(full, 0.5), "from_window_end_p95_s": q(full, 0.95),
            "after_watermark_passed_p50_s": q(lat, 0.5)}


async def exp_late() -> dict:
    out = {"expectation": "менше запізнення (2 хв) -> більше відкинутих внесків запізнілих подій, але вікна"
                          " фіналізуються раніше; 6 хв -> майже все враховано, результат пізніше на ~4 хв часу подій",
           "runs": []}
    for wm in (2, 6):
        res = await run_once(f"late-wm{wm}", "late", wm=wm, pace_ms=25)
        ref = batch(res["run"])
        expected = sum(w["events"] for w in ref["windows"])
        counted = sum(w["events"] for w in res["panel"]["windows"])
        with psycopg.connect(DB) as conn:
            dropped_rows = conn.execute("SELECT coalesce(sum(dropped_late), 0) FROM stream_progress WHERE run = %s",
                                        (res["run"],)).fetchone()[0]
        cmp = compare(res["panel"]["windows"], ref["windows"])
        row = {"watermark_minutes": wm, "late_events_generated": res["generator"]["late"],
               **lateness(res["events"], wm),
               "contributions_expected": expected, "contributions_counted": counted,
               "contributions_dropped": expected - counted,
               "dropped_share": round((expected - counted) / expected, 4),
               "spark_rows_dropped_by_watermark": int(dropped_rows),
               "windows_differ_from_batch": cmp["different_values"] + cmp["only_b"],
               **latency(res, wm)}
        print(json.dumps(row, ensure_ascii=False))
        out["runs"].append(row)
    out["same_conditions"] = "той самий файл late.jsonl (seed 8), одна партиція, пауза 25 мс, maxOffsetsPerTrigger 50, тригер 1 с"
    save("dpc-o5.3-late.json", out)
    return out


async def exp_recovery() -> dict:
    """Еталон без відмови й запуск із двома відмовами на тій самій послідовності normal."""
    ref = await run_once("rec-ref", "normal")
    events, _ = gen.scenario("normal", 8)
    run, topic = "rec", "telemetry-rec"
    reset(run)
    await make_topic(topic)
    start(run, topic)
    wait_ready(run)
    payload = [{k: v for k, v in e.items() if k != "_t"} for e in events]
    sender = asyncio.create_task(send(topic, payload, 20))
    # 1) kill -9 драйвера посеред обробки
    while True:
        await asyncio.sleep(1)
        with psycopg.connect(DB) as conn:
            n = conn.execute("SELECT count(*) FROM panel_batch WHERE run = %s", (run,)).fetchone()[0]
        if n >= 8:
            break
    kill(run)
    killed_after = n
    print(f"kill -9 after {n} committed micro-batches")
    await asyncio.sleep(3)
    # 2) повтор мікропакета: перший мікропакет після відновлення гине після COMMIT, до позначки в контрольній точці
    flag = Path(FAULT_DIR or "/faults") / "stream_after_sink_before_commit"
    if FAULT_DIR:
        flag.touch()
    else:
        subprocess.run(["docker", "compose", "run", "--rm", "--entrypoint", "touch", "stream",
                        "/faults/stream_after_sink_before_commit"], cwd=ROOT, check=True)
    start(run, topic)   # той самий run -> та сама контрольна точка
    # драйвер загине на прапорці; чекаємо, поки прапорець зникне, і запускаємо втретє
    t0 = time.monotonic()
    while flag.exists() and time.monotonic() - t0 < 120:
        await asyncio.sleep(1)
    await asyncio.sleep(3)
    start(run, topic)
    await sender
    p = wait_final(run)
    kill(run)
    with psycopg.connect(DB) as conn:
        replays = conn.execute("SELECT batch_id, deliveries, rows_written FROM panel_batch WHERE run = %s AND deliveries > 1",
                               (run,)).fetchall()
        restarts = conn.execute("SELECT restarts FROM panel_run WHERE run = %s", (run,)).fetchone()[0]
        dup_rows = conn.execute("SELECT count(*) - count(DISTINCT (car_id, window_start)) FROM panel_window WHERE run = %s",
                                (run,)).fetchone()[0]
    res = {"killed_after_batches": killed_after, "restarts_from_checkpoint": restarts,
           "replayed_batches": [{"batch_id": b, "deliveries": d, "rows": r} for b, d, r in replays],
           "duplicate_window_rows": dup_rows,
           "vs_run_without_failure": compare(p["windows"], ref["panel"]["windows"]),
           "vs_batch": compare(p["windows"], batch(run)["windows"])}
    print(json.dumps(res, ensure_ascii=False, indent=1))
    save("dpc-o5.4-recovery.json", res)
    return res


async def exp_compare() -> dict:
    res = await run_once("boundary", "boundary")
    ref = batch("boundary")
    # подія точно на межі 06:15:00.000 належить вікну [06:15, 06:30), а за 1 мс до межі – [06:00, 06:15)
    car = gen.CARS[15 % len(gen.CARS)][0]
    w = {x["window_start"]: x for x in res["panel"]["windows"] if x["car_id"] == car}
    boundary = {"car_id": car, "events_[06:00,06:15)": w["2026-10-12T06:00:00Z"]["events"],
                "events_[06:15,06:30)": w["2026-10-12T06:15:00Z"]["events"],
                "base_events_per_15_min": 15}
    out = {"boundary": boundary, "stream_vs_batch": compare(res["panel"]["windows"], ref["windows"]),
           "finalizing_event": "tick-end (event_time 08:30) -> watermark 08:25 >= кінець останнього вікна 08:15",
           "watermark": res["panel"]["watermark"]}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    save("dpc-o5.5-compare.json", out)
    return out


async def exp_profile() -> dict:
    res = await run_once("tumble5", "normal", win=5, slide=5)
    ref = batch("tumble5")
    out = {"profile": "вікно 5 хв без перекриття (крок 5 хв)", "windows": res["panel"]["count"],
           "stream_vs_batch": compare(res["panel"]["windows"], ref["windows"]),
           "events_per_window": sorted({w["events"] for w in res["panel"]["windows"]})}
    print(json.dumps(out, ensure_ascii=False, indent=1))
    save("dpc-d5.1-profile.json", out)
    return out


EXPERIMENTS = {"dedup": exp_dedup, "late": exp_late, "recovery": exp_recovery, "compare": exp_compare,
               "profile": exp_profile}


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("what", choices=[*EXPERIMENTS, "all"])
    args = ap.parse_args()
    for name in (EXPERIMENTS if args.what == "all" else [args.what]):
        print(f"== {name} ({datetime.now(UTC):%H:%M:%S})")
        await EXPERIMENTS[name]()


if __name__ == "__main__":
    asyncio.run(main())
