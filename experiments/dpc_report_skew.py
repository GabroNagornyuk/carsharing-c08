# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28"]
# ///
"""DPC О4.4, Д4.1, Д4.2: план виконання й перекіс даних у звіті Spark.

Великий набір О4.1 (history_big, 10^7 рядків, гарячий ключ airport – 42 %) генерує сервіс datagen
(`docker compose run --rm datagen-big`). Кожен варіант звіту запускається через API
(POST /v1/reports/main/refresh), дані й інші параметри однакові (16 частин, 2 виконавці × 2 ядра):

  broadcast=off skew=none   з'єднання з перетасуванням (SortMergeJoin) – початковий варіант
  broadcast=off skew=aqe    AQE з поділом перекошених частин з'єднання
  broadcast=off skew=salt   соління гарячого ключа (Д4.1)
  broadcast=on  skew=none   з'єднання з розсиланням довідника (Д4.2)

Для кожного запуску: час задачі, стадія з'єднання (найбільше записів в одній задачі) – кількість
задач, максимум і медіана тривалості й записів, а також звірка з еталоном (GET /v1/reports/main).

    uv run experiments/dpc_report_skew.py --repeats 3
"""

import argparse
import json
import statistics
import time
from pathlib import Path

import httpx

from common import DPC, DPC_AUTH

VARIANTS = [
    {"broadcast": "off", "skew": "none"},
    {"broadcast": "off", "skew": "aqe"},
    {"broadcast": "off", "skew": "salt"},
    {"broadcast": "on", "skew": "none"},
]


def run(c: httpx.Client, body: dict) -> dict:
    r = c.post("/v1/reports/main/refresh", json=body)
    assert r.status_code == 202, r.text
    run_id = r.json()["run"]
    while True:
        report = c.get("/v1/reports/main").json()
        if report["latest_run"]["run"] == run_id and report["state"] != "running":
            break
        time.sleep(2)
    assert report["state"] == "done", report["latest_run"]
    plan = c.get("/v1/reports/main/plan").json()
    joins = [s for s in plan["stages"] if s["tasks"] >= body["partitions"]]
    join = max(joins, key=lambda s: s["max_records"])
    return {
        "run": run_id, "job_seconds": plan["seconds"], "matches_reference": report["check"]["matches"],
        "join_stage": {k: join[k] for k in ("tasks", "max_ms", "median_ms", "max_records", "median_records")},
        "skew_ratio_records": round(join["max_records"] / join["median_records"], 2),
        "skew_ratio_ms": round(join["max_ms"] / join["median_ms"], 2),
        "plan_operators": sorted({line.split("(")[0].strip(" +-*:") for line in plan["plan"].splitlines()
                                  if any(op in line for op in ("Join", "Exchange", "HashAggregate", "AQEShuffleRead"))}),
        "plan": plan["plan"],
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="history_big")
    ap.add_argument("--partitions", type=int, default=16)
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--out", default="results/dpc-o4.4-skew.json")
    args = ap.parse_args()

    results = []
    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=120) as c:
        for repeat in range(args.repeats):
            for variant in VARIANTS:  # варіанти чергуються: фон машини впливає на всіх однаково
                body = {"dataset": args.dataset, "partitions": args.partitions, **variant}
                one = run(c, body)
                results.append({**variant, "repeat": repeat + 1, **one})
                print(f"{variant} #{repeat + 1}: {one['job_seconds']} s, join stage {one['join_stage']},"
                      f" matches={one['matches_reference']}")

    summary = []
    for variant in VARIANTS:
        runs = [r for r in results if r["broadcast"] == variant["broadcast"] and r["skew"] == variant["skew"]]
        summary.append({
            **variant,
            "job_seconds_median": statistics.median(r["job_seconds"] for r in runs),
            "join_tasks": runs[0]["join_stage"]["tasks"],
            "join_max_ms_median": statistics.median(r["join_stage"]["max_ms"] for r in runs),
            "join_median_ms_median": statistics.median(r["join_stage"]["median_ms"] for r in runs),
            "join_max_records": runs[0]["join_stage"]["max_records"],
            "join_median_records": runs[0]["join_stage"]["median_records"],
            "all_match_reference": all(r["matches_reference"] for r in runs),
        })
    for row in summary:
        print(row)
    Path(args.out).write_text(json.dumps({"dataset": args.dataset, "partitions": args.partitions,
                                          "summary": summary, "runs": results}, ensure_ascii=False, indent=1),
                              encoding="utf-8")
    for r in results[: len(VARIANTS)]:  # плани першого повтору – окремими файлами
        name = f"results/dpc-o4.4-plan-{r['broadcast']}-{r['skew']}.txt".replace("broadcast", "")
        Path(name).write_text(r["plan"], encoding="utf-8")


if __name__ == "__main__":
    main()
