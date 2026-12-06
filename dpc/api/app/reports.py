"""Пакетний звіт C08 (ЛР4 DPC): запуск задачі Spark, стан, результат і незалежний еталон.

  POST /v1/reports/main/refresh    запустити spark/jobs/report.py через spark-runner -> 202
  GET  /v1/reports/main            останній запуск, опублікований звіт і його звірка з еталоном
  GET  /v1/reports/main/reference  еталон без Spark (О4.3)
  GET  /v1/reports/main/plan       фізичний план і метрики стадій опублікованого запуску (О4.4)

Звіт: за зонами й днями тижня (місцевий час зони) – кількість оренд, сума хвилин, сума копійок,
середня тривалість і середня виручка. Опублікований звіт – той, на який указує
<REPORTS_DIR>/CURRENT (Д4.3): задача пише новий каталог runs/<run> і лише потім атомарно
замінює вказівник, тож читач ніколи не бачить напівзаписаного звіту.

Еталон рахується звичайним Python без Spark: Parquet читається порціями (pyarrow – лише як
читач файлів), з'єднання з довідником – словником, день тижня – через zoneinfo за зміщенням
зони в момент початку, суми – цілі числа Python (без округлень), середнє – сума / кількість.
Звірка – за ключами (zone_id, dow), а не за порядком рядків: кількості й суми мають збігтися
точно, середні – з відносним допуском REPORT_TOLERANCE.
"""

import asyncio
import json
import re
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Annotated, Any, Literal
from zoneinfo import ZoneInfo

import httpx
import pyarrow.parquet as pq
from fastapi import APIRouter, Body, Depends, Response
from psycopg.types.json import Jsonb
from pydantic import BaseModel, ConfigDict, Field

from . import auth, config, db
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1/reports", dependencies=[Depends(auth.require_token)])

_DATASET = re.compile(r"^[a-z0-9_-]{1,40}$")


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    dataset: str = Field("history", description="каталог історії в DATA_DIR (великий набір О4.1 – інша назва)")
    partitions: int = Field(16, ge=1, le=512, description="spark.sql.shuffle.partitions")
    broadcast: Literal["on", "off"] = "on"
    skew: Literal["none", "aqe", "salt"] = "none"
    salts: int = Field(16, ge=2, le=64)


def _facts_path(dataset: str) -> str:
    if not _DATASET.match(dataset):
        raise Problem(422, "bad-dataset", "Invalid dataset name", "letters, digits, '-' and '_' only")
    path = Path(config.DATA_DIR) / dataset
    if not path.is_dir():
        raise Problem(404, "dataset-not-found", "Dataset not found", f"{path} does not exist; run the generator")
    return str(path)


@router.post("/main/refresh", status_code=202)
async def refresh(response: Response, body: Annotated[RefreshRequest | None, Body()] = None) -> dict[str, Any]:
    req = body or RefreshRequest()
    facts = _facts_path(req.dataset)
    args = [
        "--facts", facts, "--dim", config.REPORT_DIM, "--out", f"{config.REPORTS_DIR}/runs/{{run}}",
        "--publish", config.REPORTS_DIR, "--partitions", str(req.partitions), "--broadcast", req.broadcast,
        "--skew", req.skew, "--salts", str(req.salts),
    ]
    async with httpx.AsyncClient(timeout=10) as client:
        try:
            r = await client.post(f"{config.RUNNER_URL}/jobs", json={"script": "report.py", "args": args})
        except httpx.TransportError as exc:
            raise Problem(503, "runner-unavailable", "Spark runner is unavailable", str(exc),
                          headers={"Retry-After": "5"}) from None
    if r.status_code == 409:
        raise Problem(409, "report-running", "The report is already being computed",
                      "wait for the running job", headers={"Retry-After": "5"})
    if r.status_code != 202:
        raise Problem(502, "runner-error", "Spark runner refused the job", r.text[:300])
    job = r.json()
    options = req.model_dump()
    async with db.connection() as conn:
        await conn.execute("INSERT INTO report_run (run, state, options) VALUES (%s, 'running', %s)",
                           (job["run"], Jsonb(options)))
    log("report.refresh", run=job["run"], **options)
    response.headers["Location"] = "/v1/reports/main"
    response.headers["Retry-After"] = "5"
    return {"run": job["run"], "state": "running", "options": options}


async def _sync_running() -> None:
    """Стан незавершених запусків – у spark-runner; кінцевий стан записуємо в базу."""
    async with db.connection() as conn:
        cur = await conn.execute("SELECT run FROM report_run WHERE state = 'running'")
        running = [row["run"] for row in await cur.fetchall()]
    if not running:
        return
    async with httpx.AsyncClient(timeout=5) as client:
        for run in running:
            try:
                r = await client.get(f"{config.RUNNER_URL}/jobs/{run}")
            except httpx.TransportError:
                return
            if r.status_code == 404:  # runner перезапустився й забув запуск
                job = {"state": "failed", "log": ["runner lost the job (restarted)"], "seconds": None}
            elif r.status_code == 200:
                job = r.json()
            else:
                continue
            if job["state"] == "running":
                continue
            async with db.connection() as conn:
                await conn.execute(
                    "UPDATE report_run SET state = %s, finished_at = now(), seconds = %s, log_tail = %s WHERE run = %s",
                    (job["state"], job.get("seconds"), "\n".join(job.get("log", [])[-15:]), run))


def _published() -> dict[str, Any] | None:
    pointer = Path(config.REPORTS_DIR) / "CURRENT"
    if not pointer.exists():
        return None
    folder = Path(pointer.read_text(encoding="utf-8").strip())
    meta = json.loads((folder / "_meta.json").read_text(encoding="utf-8"))
    rows = json.loads((folder / "_result.json").read_text(encoding="utf-8"))
    return {**meta, "folder": str(folder), "rows": rows}


# ---------------------------------------------------------------- еталон без Spark (О4.3)

_reference_cache: dict[tuple[str, str, float], dict[str, Any]] = {}


def _mtime(path: str) -> float:
    return max((p.stat().st_mtime for p in Path(path).rglob("*.parquet")), default=0.0)


def compute_reference(facts: str, dim: str) -> dict[str, Any]:
    key = (facts, dim, _mtime(facts) + _mtime(dim))
    if key in _reference_cache:
        return _reference_cache[key]
    t0 = time.perf_counter()
    zones = {row["zone_id"]: row for row in pq.read_table(dim, columns=["zone_id", "zone_name", "time_zone"]).to_pylist()}
    tz = {zone: ZoneInfo(row["time_zone"]) for zone, row in zones.items()}
    offsets: dict[tuple[str, int], int] = {}  # (зона, година від епохи) -> зміщення, с
    groups: dict[tuple[str, int], list[int]] = {}  # (зона, день) -> [кількість, хвилини, копійки]
    rows = 0
    for batch in _batches(facts):
        zone_ids = batch.column("zone_id").to_pylist()
        starts = batch.column("start").cast("int64").to_pylist()  # мікросекунди від епохи, UTC
        minutes = batch.column("minutes").to_pylist()
        amounts = batch.column("amount_minor").to_pylist()
        for zone, start_us, mins, amount in zip(zone_ids, starts, minutes, amounts, strict=True):
            if zone not in zones:  # внутрішнє з'єднання: рядок без зони в довіднику не входить у звіт
                continue
            seconds = start_us // 1_000_000
            hour = seconds // 3600
            offset = offsets.get((zone, hour))
            if offset is None:
                local = datetime.fromtimestamp(hour * 3600, UTC).astimezone(tz[zone])
                offset = offsets[(zone, hour)] = int(local.utcoffset().total_seconds())
            dow = ((seconds + offset) // 86400 + 3) % 7 + 1  # 1970-01-01 – четвер; ISO: 1 – понеділок
            acc = groups.setdefault((zone, dow), [0, 0, 0])
            acc[0] += 1
            acc[1] += mins
            acc[2] += amount
            rows += 1
    result = [
        {"zone_id": zone, "zone_name": zones[zone]["zone_name"], "dow": dow, "rentals": n, "minutes_total": m,
         "revenue_minor": a, "avg_minutes": m / n, "avg_revenue_minor": a / n}
        for (zone, dow), (n, m, a) in sorted(groups.items())
    ]
    reference = {"facts": facts, "dim": dim, "rows_read": rows, "groups": len(result),
                 "seconds": round(time.perf_counter() - t0, 3), "engine": "python (без Spark)", "rows": result}
    _reference_cache.clear()
    _reference_cache[key] = reference
    return reference


def _batches(folder: str) -> Any:
    for path in sorted(Path(folder).glob("*.parquet")):
        yield from pq.ParquetFile(path).iter_batches(batch_size=65536,
                                                     columns=["zone_id", "start", "minutes", "amount_minor"])


def compare(report: list[dict[str, Any]], reference: list[dict[str, Any]], tolerance: float) -> dict[str, Any]:
    """Звірка за ключами груп; точні величини – рівність, середні – відносний допуск."""
    key = lambda r: (r["zone_id"], r["dow"])
    got, want = {key(r): r for r in report}, {key(r): r for r in reference}
    problems: list[dict[str, Any]] = []
    for k in sorted(set(got) | set(want)):
        if k not in got or k not in want:
            problems.append({"key": list(k), "issue": "missing in report" if k not in got else "extra in report"})
            continue
        for field in ("rentals", "minutes_total", "revenue_minor", "zone_name"):
            if got[k][field] != want[k][field]:
                problems.append({"key": list(k), "field": field, "report": got[k][field], "reference": want[k][field]})
        for field in ("avg_minutes", "avg_revenue_minor"):
            a, b = got[k][field], want[k][field]
            if abs(a - b) > tolerance * max(1.0, abs(b)):
                problems.append({"key": list(k), "field": field, "report": a, "reference": b})
    return {"matches": not problems, "groups_report": len(got), "groups_reference": len(want),
            "tolerance": tolerance, "exact_fields": ["rentals", "minutes_total", "revenue_minor"],
            "mismatches": problems[:20]}


@router.get("/main")
async def get_report(response: Response) -> dict[str, Any]:
    await _sync_running()
    async with db.connection() as conn:
        cur = await conn.execute("SELECT * FROM report_run WHERE report = 'main' ORDER BY requested_at DESC LIMIT 1")
        last = await cur.fetchone()
    latest = None
    if last is not None:
        latest = {k: (v.isoformat() if isinstance(v, datetime) else v) for k, v in last.items() if k != "log_tail"}
        if last["state"] == "failed":
            latest["log_tail"] = last["log_tail"]
        if last["state"] == "running":
            response.headers["Retry-After"] = "5"
    published = await asyncio.to_thread(_published)
    check = None
    if published is not None:
        reference = await asyncio.to_thread(compute_reference, published["facts"], published["dim"])
        check = compare(published["rows"], reference["rows"], config.REPORT_TOLERANCE)
    # rows – на верхньому рівні, як і в еталоні GET /main/reference: засіб перевірки бере обидва
    # набори з того самого поля (reports.field: rows) і порівнює за ключами (zone_id, dow)
    return {"state": last["state"] if last else "never-run", "rows": published["rows"] if published else [],
            "latest_run": latest, "published": published, "check": check}


@router.get("/main/reference")
async def get_reference(dataset: str | None = None) -> dict[str, Any]:
    if dataset is not None:
        facts = _facts_path(dataset)
    else:
        published = await asyncio.to_thread(_published)
        facts = published["facts"] if published else config.REPORT_FACTS
    if not Path(facts).exists():
        raise Problem(404, "dataset-not-found", "Dataset not found", f"{facts} does not exist; run the generator")
    return await asyncio.to_thread(compute_reference, facts, config.REPORT_DIM)


@router.get("/main/plan")
async def get_plan() -> dict[str, Any]:
    published = await asyncio.to_thread(_published)
    if published is None:
        raise Problem(404, "report-not-found", "No published report yet")
    folder = Path(published["folder"])
    stages = json.loads((folder / "_stages.json").read_text(encoding="utf-8")) if (folder / "_stages.json").exists() else []
    return {"run": published["run"], "options": published["options"], "seconds": published["seconds"],
            "plan": (folder / "_plan.txt").read_text(encoding="utf-8"), "stages": stages}
