"""ЛР5 DPC: панель потокового розрахунку й пакетний розрахунок для порівняння.

GET /v1/panel?run=main – лише фіналізовані вікна: потокова задача (spark/jobs/stream.py) пише вікно в
panel_window тоді, коли межа часу подій пройшла його кінець (режим append), і більше його не змінює.
Відповідь містить також поточну межу часу подій (watermark) з останнього мікропакета.

GET /v1/panel/batch?run=main (О5.5) – той самий набір подій (уся тема запуску з panel_run) і ті
самі правила без Spark: усунення дублів за event_id, службова подія tick не входить у показник,
ковзні вікна [початок, кінець) тривалістю WINDOW із кроком SLIDE, вирівняні від початку епохи
(як у Spark), подія точно на межі належить наступному вікну; кількість, точна сума decimal і
середнє з тим самим округленням. Межа запізнення тут не застосовується – тому порівнюють на
сценарії, де всі події надходять у межах допустимого запізнення.
"""

import asyncio
import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Annotated, Any

from aiokafka import AIOKafkaConsumer, TopicPartition
from fastapi import APIRouter, Depends, Query

from . import config, db
from .auth import require_token
from .problems import Problem

router = APIRouter(prefix="/v1", dependencies=[Depends(require_token)])

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def average(total: Decimal, count: int) -> Decimal:
    return (total / count).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)


def window_json(car_id: str, start: datetime, end: datetime, events: int, total: Decimal) -> dict[str, Any]:
    return {
        "car_id": car_id,
        "window_start": start.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "window_end": end.astimezone(UTC).isoformat().replace("+00:00", "Z"),
        "events": events,
        "sum_power_kw": float(total),
        "avg_power_kw": float(average(total, events)),
    }


async def _run(conn: Any, run: str) -> dict[str, Any]:
    cur = await conn.execute("SELECT * FROM panel_run WHERE run = %s", (run,))
    row = await cur.fetchone()
    if row is None:
        raise Problem(404, "panel-run-not-found", "Stream run not found", f"no stream job has run as {run!r}")
    return row


@router.get("/panel")
async def panel(
    run: str = "main",
    car_id: str | None = None,
    limit: Annotated[int, Query(ge=1, le=20000)] = 10000,
) -> dict[str, Any]:
    async with db.connection() as conn:
        info = await _run(conn, run)
        cur = await conn.execute(
            "SELECT * FROM panel_window WHERE run = %s AND (%s::text IS NULL OR car_id = %s)"
            " ORDER BY car_id, window_start LIMIT %s",
            (run, car_id, car_id, limit),
        )
        rows = await cur.fetchall()
        cur = await conn.execute(
            "SELECT batch_id, watermark FROM stream_progress WHERE run = %s AND watermark IS NOT NULL"
            " ORDER BY batch_id DESC, recorded_at DESC LIMIT 1", (run,))
        progress = await cur.fetchone()
        cur = await conn.execute(
            "SELECT count(*) AS batches, coalesce(sum(deliveries - 1), 0) AS replays FROM panel_batch WHERE run = %s",
            (run,))
        batches = await cur.fetchone()
    windows = []
    for r in rows:
        w = window_json(r["car_id"], r["window_start"], r["window_end"], r["events"], r["sum_power_kw"])
        w["avg_power_kw"] = float(r["avg_power_kw"])  # як записав приймач
        windows.append({**w, "batch_id": r["batch_id"], "written_at": r["written_at"].isoformat()})
    return {
        "run": run,
        "topic": info["topic"],
        "rule": {"window_minutes": info["window_minutes"], "slide_minutes": info["slide_minutes"],
                 "watermark_minutes": info["watermark_minutes"], "dedup": info["dedup"], "key": "car_id",
                 "value": "avg(power_kw)", "finalized_only": True},
        "watermark": progress["watermark"].isoformat() if progress else None,
        "last_batch": progress["batch_id"] if progress else None,
        "batches": batches["batches"],
        "replayed_batches": batches["replays"],
        "count": len(windows),
        "windows": windows,
    }


async def read_topic(topic: str) -> list[dict[str, Any]]:
    """Усі повідомлення теми від початку до поточного кінця кожної партиції."""
    consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, enable_auto_commit=False)
    await consumer.start()
    try:
        partitions = await asyncio.wait_for(_partitions(consumer, topic), 10)
        parts = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(parts)
        ends = await consumer.end_offsets(parts)
        for tp in parts:
            consumer.seek(tp, 0)
        out: list[dict[str, Any]] = []
        for tp in parts:
            while await consumer.position(tp) < ends[tp]:
                batch = await consumer.getmany(tp, timeout_ms=1000, max_records=5000)
                out.extend(json.loads(rec.value) for rec in batch.get(tp, []) if rec.offset < ends[tp])
        return out
    finally:
        await consumer.stop()


async def _partitions(consumer: AIOKafkaConsumer, topic: str) -> set[int]:
    while True:
        metadata = await consumer._client.fetch_all_metadata()  # список партицій будь-якої теми (внутрішній клієнт)
        parts = metadata.partitions_for_topic(topic)
        if parts:
            return parts
        await asyncio.sleep(0.2)


def aggregate(events: list[dict[str, Any]], window_min: int, slide_min: int, dedup: bool) -> list[dict[str, Any]]:
    seen: set[str] = set()
    acc: dict[tuple[str, datetime], list] = defaultdict(lambda: [0, Decimal(0)])
    window, slide = timedelta(minutes=window_min), timedelta(minutes=slide_min)
    for e in events:
        if dedup:
            if e["event_id"] in seen:
                continue
            seen.add(e["event_id"])
        if e["car_id"] == "tick":
            continue
        t = datetime.fromisoformat(e["event_time"])
        power = Decimal(str(e["power_kw"])).quantize(Decimal("0.1"))
        # останнє вікно, що містить t, починається в найближчій межі кроку <= t
        last_start = EPOCH + ((t - EPOCH) // slide) * slide
        start = last_start
        while start > t - window:
            cell = acc[(e["car_id"], start)]
            cell[0] += 1
            cell[1] += power
            start -= slide
    return [window_json(car, start, start + window, n, total)
            for (car, start), (n, total) in sorted(acc.items())]


@router.get("/panel/batch")
async def panel_batch(run: str = "main") -> dict[str, Any]:
    async with db.connection() as conn:
        info = await _run(conn, run)
    events = await read_topic(info["topic"])
    windows = await asyncio.to_thread(
        aggregate, events, info["window_minutes"], info["slide_minutes"], info["dedup"])
    unique = len({e["event_id"] for e in events})
    return {
        "run": run,
        "topic": info["topic"],
        "rule": {"window_minutes": info["window_minutes"], "slide_minutes": info["slide_minutes"],
                 "dedup": info["dedup"], "key": "car_id", "value": "avg(power_kw)", "late_events": "all counted"},
        "events_read": len(events),
        "events_unique": unique,
        "count": len(windows),
        "windows": windows,
    }
