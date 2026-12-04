"""Пакетний звіт C08 (ЛР4 DPC, О4.2): середня тривалість і виручка за зонами й днями тижня.

api запускає задачу через spark-runner:
    POST http://spark-runner:8000/jobs
    {"script": "report.py", "args": ["--facts", "/data/history", "--dim", "/data/zones",
                                     "--out", "/data/reports/runs/{run}", "--publish", "/data/reports"]}

Обчислення – лише засобами DataFrame на виконавцях (без collect сирих рядків у координаторі):
  history ⋈ zones за zone_id (з довідника – назва зони й часовий пояс),
  день тижня – за місцевим часом зони (ISO: 1 – понеділок … 7 – неділя),
  групування (zone_id, zone_name, dow): кількість, сума хвилин, сума копійок – цілі (long),
  середні – загальна сума / кількість (а не середнє частинних середніх).

Варіанти для О4.4 і Д4.1, Д4.2 (дані й інші параметри однакові):
  --broadcast on|off   з'єднання з розсиланням довідника або з перетасуванням (Д4.2)
  --skew none|aqe|salt без усунення перекосу; AQE з поділом перекошених частин з'єднання;
                       соління гарячого ключа з дублюванням рядка довідника (Д4.1)
Д4.3: результат пишеться в новий каталог runs/<run>; після успішного запису вказівник
<publish>/CURRENT атомарно замінюється (запис у тимчасовий файл + os.replace).
"""

import argparse
import json
import os
import statistics
import time
import urllib.request
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

HOT_KEY = "airport"


def session(broadcast: bool, skew: str, partitions: int) -> SparkSession:
    builder = (
        SparkSession.builder.appName(f"report broadcast={'on' if broadcast else 'off'} skew={skew}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", partitions)
        # broadcast off: і статичне, і адаптивне перетворення на розсилання вимкнено
        .config("spark.sql.autoBroadcastJoinThreshold", "10m" if broadcast else "-1")
        .config("spark.sql.adaptive.autoBroadcastJoinThreshold", "10m" if broadcast else "-1")
        # AQE лише у варіанті aqe: інакше кількість частин після перетасування фіксована
        .config("spark.sql.adaptive.enabled", skew == "aqe")
        .config("spark.sql.adaptive.coalescePartitions.enabled", False)
        .config("spark.sql.adaptive.skewJoin.enabled", skew == "aqe")
        # з'єднання за zone_id уже розподіляє дані так, як потрібно групуванню (zone_id, …), і Spark не
        # ставить друге перетасування; поділ перекошеної частини цей розподіл ламає, тому без «force»
        # AQE відмовляється ділити. force дозволяє поділ ціною додаткового Exchange перед агрегуванням.
        .config("spark.sql.adaptive.forceOptimizeSkewedJoin", skew == "aqe")
        # навчальний обсяг: частина перекошена, якщо вона > 5 × медіани і > 1 МБ (типово 256 МБ)
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor", "5")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "1m")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", "1m")
    )
    return builder.getOrCreate()


def join(facts: DataFrame, dim: DataFrame, skew: str, salts: int) -> DataFrame:
    dim = dim.select("zone_id", "zone_name", "time_zone")
    if skew != "salt":
        return facts.join(dim, "zone_id")
    # Д4.1: сіль лише для гарячого ключа; рядок довідника гарячого ключа дублюється для кожної солі
    salted = facts.withColumn(
        "salt", F.when(F.col("zone_id") == HOT_KEY, F.pmod(F.xxhash64("rental_id"), F.lit(salts))).otherwise(0)
    )
    dim_salted = dim.withColumn(
        "salt", F.explode(F.when(F.col("zone_id") == HOT_KEY, F.sequence(F.lit(0), F.lit(salts - 1))).otherwise(F.array(F.lit(0))))
    )
    return salted.join(dim_salted, ["zone_id", "salt"]).drop("salt")


def build(facts: DataFrame, dim: DataFrame, skew: str = "none", salts: int = 16) -> DataFrame:
    joined = join(facts.select("rental_id", "zone_id", "start", "minutes", "amount_minor"), dim, skew, salts)
    local = F.from_utc_timestamp(F.col("start"), F.col("time_zone"))  # місцевий час зони
    dow = ((F.dayofweek(local) + 5) % 7 + 1).alias("dow")  # Spark: 1 – неділя; ISO: 1 – понеділок
    grouped = joined.groupBy("zone_id", "zone_name", dow).agg(
        F.count(F.lit(1)).alias("rentals"),
        F.sum(F.col("minutes").cast("long")).alias("minutes_total"),
        F.sum(F.col("amount_minor").cast("long")).alias("revenue_minor"),
    )
    return grouped.select(
        "zone_id", "zone_name", "dow", "rentals", "minutes_total", "revenue_minor",
        (F.col("minutes_total") / F.col("rentals")).alias("avg_minutes"),
        (F.col("revenue_minor") / F.col("rentals")).alias("avg_revenue_minor"),
    )


def publish(out: Path, root: Path) -> None:
    """Д4.3: вказівник CURRENT змінюється однією операцією rename – читач бачить старий або новий звіт."""
    root.mkdir(parents=True, exist_ok=True)
    tmp = root / f".CURRENT.{os.getpid()}.tmp"
    tmp.write_text(str(out), encoding="utf-8")
    os.replace(tmp, root / "CURRENT")


def _get(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.load(response)


def ui_metrics(spark: SparkSession) -> tuple[str, list[dict[str, Any]]]:
    """Фізичний план ВИКОНАНОГО запиту (з AQE – остаточний) і метрики задач кожної стадії з
    REST API інтерфейсу координатора: тривалість і прочитані записи – медіана й максимум (О4.4)."""
    base = spark.sparkContext.uiWebUrl
    if not base:
        return "", []
    app = spark.sparkContext.applicationId
    time.sleep(1.5)  # події слухачів доходять до сховища інтерфейсу асинхронно
    plan = ""
    try:
        executions = _get(f"{base}/api/v1/applications/{app}/sql?details=true&planDescription=true&length=100")
        writes = [e for e in executions if "InsertIntoHadoopFsRelationCommand" in e.get("planDescription", "")]
        plan = (writes or executions)[0]["planDescription"] if executions else ""
    except OSError:
        pass
    stages = []
    for stage in _get(f"{base}/api/v1/applications/{app}/stages?status=complete"):
        path = f"{base}/api/v1/applications/{app}/stages/{stage['stageId']}/{stage['attemptId']}/taskList?length=10000"
        tasks = [t for t in _get(path) if t.get("status") == "SUCCESS"]
        if not tasks:
            continue
        durations = [t["duration"] for t in tasks]
        records = [t["taskMetrics"]["shuffleReadMetrics"]["recordsRead"] + t["taskMetrics"]["inputMetrics"]["recordsRead"]
                   for t in tasks]
        stages.append({
            "stage": stage["stageId"], "attempt": stage["attemptId"], "name": stage["name"][:60], "tasks": len(tasks),
            "max_ms": max(durations), "median_ms": statistics.median(durations),
            "max_records": max(records), "median_records": statistics.median(records),
            "failed_tasks": stage.get("numFailedTasks", 0), "shuffle_read_records": stage.get("shuffleReadRecords", 0),
        })
    return plan, sorted(stages, key=lambda s: (s["stage"], s["attempt"]))


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--facts", required=True)
    parser.add_argument("--dim", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--publish", help="каталог вказівника CURRENT (Д4.3); без нього – не публікувати")
    parser.add_argument("--partitions", type=int, default=16)
    parser.add_argument("--broadcast", choices=["on", "off"], default="on")
    parser.add_argument("--skew", choices=["none", "aqe", "salt"], default="none")
    parser.add_argument("--salts", type=int, default=16)
    args = parser.parse_args()

    started = time.time()
    spark = session(args.broadcast == "on", args.skew, args.partitions)
    report = build(spark.read.parquet(args.facts), spark.read.parquet(args.dim), args.skew, args.salts)
    out = Path(args.out)
    report.write.mode("error").parquet(str(out / "data"))  # пишуть виконавці

    # підсумок невеликий (зони × 7 днів): читаємо вже записаний результат, щоб api не потребував Spark
    rows = [row.asDict() for row in spark.read.parquet(str(out / "data")).orderBy("zone_id", "dow").collect()]
    (out / "_result.json").write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
    plan, stages = ui_metrics(spark)
    (out / "_plan.txt").write_text(plan or report._jdf.queryExecution().executedPlan().toString(), encoding="utf-8")
    (out / "_stages.json").write_text(json.dumps(stages, ensure_ascii=False, indent=1), encoding="utf-8")
    meta = {
        "run": out.name, "app_id": spark.sparkContext.applicationId, "seconds": round(time.time() - started, 2),
        "groups": len(rows), "rentals": sum(r["rentals"] for r in rows),
        "options": {"partitions": args.partitions, "broadcast": args.broadcast, "skew": args.skew, "salts": args.salts},
        "facts": args.facts, "dim": args.dim, "finished_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    (out / "_meta.json").write_text(json.dumps(meta, ensure_ascii=False), encoding="utf-8")
    if args.publish:
        publish(out, Path(args.publish))
    print(f"report written to {out}: {meta}")
    spark.stop()


if __name__ == "__main__":
    main()
