# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28"]
# ///
"""DPC О4.5: втрата виконавця Spark під час обчислення звіту.

1. Запускає звіт на великому наборі (broadcast=off – стадія з'єднання триває кілька секунд).
2. Коли стадія з'єднання виконується (інтерфейс координатора :4040), завершує один виконавець:
   типово `docker compose kill spark-worker-2` (весь вузол разом із виконавцем); поза Docker –
   команда з --kill, напр. "pkill -9 -n -f CoarseGrainedExecutorBackend".
3. Чекає завершення задачі й перевіряє: стан done, звіт збігається з еталоном, у журналі
   застосунку є вилучений виконавець і повторені задачі (сервер історії :18080).

    uv run experiments/dpc_executor_loss.py
    docker compose start spark-worker-2      # повернути вузол після досліду
"""

import argparse
import json
import shlex
import subprocess
import time
from pathlib import Path

import httpx

from common import DPC, DPC_AUTH


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="history_big")
    ap.add_argument("--kill", default="docker compose kill spark-worker-2")
    ap.add_argument("--ui", default="http://localhost:4040")
    ap.add_argument("--history", default="http://localhost:18080")
    ap.add_argument("--out", default="results/dpc-o4.5-executor-loss.json")
    args = ap.parse_args()

    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=120) as c:
        r = c.post("/v1/reports/main/refresh", json={"dataset": args.dataset, "broadcast": "off", "skew": "none"})
        assert r.status_code == 202, r.text
        run_id = r.json()["run"]
        t0 = time.monotonic()

        # чекаємо, доки запрацює стадія з'єднання: активна стадія з >= 16 задачами
        killed_at = None
        active: list = []
        while time.monotonic() - t0 < 120:
            try:
                apps = httpx.get(f"{args.ui}/api/v1/applications", timeout=2).json()
                active = httpx.get(f"{args.ui}/api/v1/applications/{apps[0]['id']}/stages?status=active",
                                   timeout=2).json()
            except (httpx.HTTPError, IndexError, ValueError):
                active = []
            if any(s["numTasks"] >= 16 and s["numActiveTasks"] > 0 for s in active):
                time.sleep(1.0)
                subprocess.run(shlex.split(args.kill), check=False)
                killed_at = round(time.monotonic() - t0, 2)
                print(f"executor killed at {killed_at} s: {args.kill}")
                break
            time.sleep(0.3)
        assert killed_at is not None, "join stage did not start"

        while True:
            report = c.get("/v1/reports/main").json()
            if report["latest_run"]["run"] == run_id and report["state"] != "running":
                break
            time.sleep(2)
        plan = c.get("/v1/reports/main/plan").json() if report["state"] == "done" else {}

    app_id = (report.get("published") or {}).get("app_id")
    executors, retried = [], []
    if app_id and report["published"]["run"] == run_id:
        time.sleep(3)
        try:
            raw = httpx.get(f"{args.history}/api/v1/applications/{app_id}/allexecutors", timeout=10).json()
            executors = [{"id": e["id"], "active": e["isActive"], "remove_reason": e.get("removeReason"),
                          "completed_tasks": e["completedTasks"], "failed_tasks": e["failedTasks"]}
                         for e in raw if e["id"] != "driver"]
        except httpx.HTTPError:
            pass
    retried = [s for s in plan.get("stages", []) if s["attempt"] > 0 or s["failed_tasks"] > 0]
    result = {
        "run": run_id, "state": report["state"], "killed_at_s": killed_at, "kill": args.kill,
        "job_seconds": (report.get("published") or {}).get("seconds"),
        "matches_reference": (report.get("check") or {}).get("matches"),
        "published_is_this_run": (report.get("published") or {}).get("run") == run_id,
        "executors": executors, "stages_with_retries": retried,
    }
    print(json.dumps(result, ensure_ascii=False, indent=1))
    Path(args.out).write_text(json.dumps(result, ensure_ascii=False, indent=1), encoding="utf-8")


if __name__ == "__main__":
    main()
