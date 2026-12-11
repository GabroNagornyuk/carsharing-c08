# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12"]
# ///
"""ЛР6 Web, О6.2 – сумісність версій: uv run experiments/web_compat.py

1. Повтор збережених запитів клієнта попередньої версії (web/docs/client-v1.json) до нової версії
   сервера від імені звичайного користувача – формат і правила кроків такі самі, як у `check --replay`
   засобу перевірки (status, fields, save, same_key_as, same_id_as, if_match_from).
2. Події попередньої схеми: фікстура rental.finished v1 (без dataschema, insured, insurance_minor) і v2
   надсилаються в тему domain-events; новий обробник (worker) має створити сповіщення для обох,
   v1 – «без страхування». Повторна доставка тієї самої події – без другого сповіщення.
3. --old-url http://localhost:8003 (необов'язково): запит клієнта НОВОЇ версії (insurance: true) до сервера
   ПОПЕРЕДНЬОЇ версії відхиляється 422 – тому спочатку оновлюються всі сервери, потім клієнт.

Результат – у results/web-compat/summary.json.
"""

import argparse
import asyncio
import json
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx
import psycopg
from aiokafka import AIOKafkaProducer

sys.path.insert(0, str(Path(__file__).parent))
from common import DB, WEB, login  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
KAFKA = "localhost:9094"
failures = 0
summary: dict[str, Any] = {}


def check(name: str, ok: bool, info: object = "") -> bool:
    global failures
    failures += 0 if ok else 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({info})" if info and not ok else ""))
    return ok


def field(data: Any, path: str) -> tuple[bool, Any]:
    """Поле через крапку: items.0.id."""
    for part in path.split("."):
        if isinstance(data, list) and part.isdigit() and int(part) < len(data):
            data = data[int(part)]
        elif isinstance(data, dict) and part in data:
            data = data[part]
        else:
            return False, None
    return True, data


def replay(base: str, cookie: dict[str, str], file: Path) -> list[dict[str, Any]]:
    spec = json.loads(file.read_text())
    keys: dict[str, str] = {}
    saved: dict[str, str] = {}
    etags: dict[str, str] = {}
    results = []
    with httpx.Client(base_url=base, headers=cookie, timeout=10) as c:
        for step in spec["steps"]:
            path = step["path"].format(**saved)
            headers: dict[str, str] = {}
            if step.get("idempotent"):
                keys[step["name"]] = f"k-{uuid.uuid4()}"
                headers["Idempotency-Key"] = keys[step["name"]]
            if step.get("same_key_as"):
                headers["Idempotency-Key"] = keys[step["same_key_as"]]
                keys[step["name"]] = headers["Idempotency-Key"]
            if step.get("if_match_from"):
                headers["If-Match"] = etags[step["if_match_from"]]
            r = c.request(step["method"], path, json=step.get("body"), headers=headers)
            if "etag" in r.headers:
                etags[step["name"]] = r.headers["etag"]
            body = r.json() if r.headers.get("content-type", "").startswith(("application/json", "application/problem")) else {}
            problems = []
            if r.status_code != step["status"]:
                problems.append(f"status {r.status_code} != {step['status']}: {r.text[:200]}")
            missing = [f for f in step.get("fields", []) if not field(body, f)[0]]
            if missing:
                problems.append(f"no fields {missing}")
            if step.get("save") and "id" in body:
                saved[step["save"]] = body["id"]
            if step.get("same_id_as") and body.get("id") != saved.get(step["same_id_as"]):
                problems.append(f"id {body.get('id')} != saved {saved.get(step['same_id_as'])}")
            check(f"повтор клієнта {spec['client_version']}: {step['name']} {step['method']} {step['path']}",
                  not problems, "; ".join(problems))
            results.append({"step": step["name"], "status": r.status_code, "ok": not problems,
                            "instance": r.headers.get("x-instance")})
    return results


async def send_events(events: list[dict[str, Any]]) -> None:
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA, acks="all")
    await producer.start()
    try:
        for e in events:
            await producer.send_and_wait("domain-events", key=e["entityid"].encode(), value=json.dumps(e).encode(),
                                         headers=[("content-type", b"application/cloudevents+json; charset=utf-8")])
    finally:
        await producer.stop()


def notifications_for(event_ids: list[str]) -> dict[str, list[dict[str, Any]]]:
    with psycopg.connect(DB) as conn:
        rows = conn.execute("SELECT source_event, data FROM notification WHERE type = 'rental.finished'"
                            " AND source_event = ANY(%s)", (event_ids,)).fetchall()
    found: dict[str, list[dict[str, Any]]] = {}
    for source, data in rows:
        found.setdefault(str(source), []).append(data)
    return found


def events_check(kafka: str) -> None:
    global KAFKA
    KAFKA = kafka
    fixtures = {}
    for version in ("v1", "v2"):
        event = json.loads((ROOT / f"web/docs/events/rental.finished.{version}.json").read_text())
        event["id"] = str(uuid.uuid4())  # новий id – кожен запуск дає нову подію; повтор нижче – той самий id
        fixtures[version] = event
    batch = [fixtures["v1"], fixtures["v2"], fixtures["v1"]]  # v1 двічі – повторна доставка
    asyncio.run(send_events(batch))
    ids = [fixtures["v1"]["id"], fixtures["v2"]["id"]]
    found: dict[str, list[dict[str, Any]]] = {}
    for _ in range(60):
        found = notifications_for(ids)
        if len(found) == 2:
            break
        time.sleep(0.5)
    v1 = found.get(fixtures["v1"]["id"], [])
    v2 = found.get(fixtures["v2"]["id"], [])
    check("подія rental.finished v1 (попередня схема) оброблена новим обробником – одне сповіщення",
          len(v1) == 1, f"сповіщень {len(v1)}")
    check("v1: без страхування (insured=false, insurance_minor=0, schema_version=1)",
          bool(v1) and v1[0]["insured"] is False and v1[0]["insurance_minor"] == 0 and v1[0]["schema_version"] == 1,
          v1)
    check("подія rental.finished v2: insured і insurance_minor передано",
          len(v2) == 1 and v2[0]["insured"] is True and v2[0]["insurance_minor"] == 1000 and v2[0]["schema_version"] == 2,
          v2)
    summary["events"] = {"v1": v1, "v2": v2, "v1_deliveries": 2}


def old_server_check(old_url: str, cookie: dict[str, str]) -> None:
    r = httpx.post(f"{old_url}/v1/rentals", json={"car_id": "car-compat-001", "insurance": True},
                   headers={**cookie, "Idempotency-Key": f"k-{uuid.uuid4()}"})
    check("клієнт нової версії (insurance: true) -> сервер попередньої версії: 422, оренди немає",
          r.status_code == 422, f"{r.status_code} {r.text[:200]}")
    summary["new_client_old_server"] = r.status_code


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--web", default=WEB)
    parser.add_argument("--file", default=str(ROOT / "web/docs/client-v1.json"))
    parser.add_argument("--kafka", default=KAFKA)
    parser.add_argument("--old-url", default=None, help="сервер попередньої версії (app-a/app-b до оновлення)")
    parser.add_argument("--no-events", action="store_true")
    args = parser.parse_args()

    cookie = {"Cookie": f"session={login('driver2', base=args.web)}"}
    summary["replay"] = replay(args.web, cookie, Path(args.file))
    if not args.no_events:
        events_check(args.kafka)
    if args.old_url:
        old_server_check(args.old_url, {"Cookie": f"session={login('driver2', base=args.old_url)}"})
    out = ROOT / "results/web-compat"
    out.mkdir(parents=True, exist_ok=True)
    (out / "summary.json").write_text(json.dumps(summary, ensure_ascii=False, indent=2, default=str))
    print(f"\n{'OK' if not failures else f'FAILURES: {failures}'} – results/web-compat/summary.json")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
