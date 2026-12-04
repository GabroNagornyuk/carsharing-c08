"""Потокова задача ЛР5 DPC (C08): топік telemetry -> ковзні вікна 15 хв із кроком 1 хв -> середнє power_kw за car_id.

Сервіс stream у compose.yaml; контрольна точка – у томі data, тож перезапуск продовжує з неї (О5.4):
    docker compose kill stream && docker compose up -d stream

Подія (О5.1): {event_id, car_id, zone, power_kw, event_time}; event_id – стабільний ідентифікатор,
event_time – час події (UTC). Службова подія car_id = "tick" просуває межу часу подій, у показник
не входить (її вікна відкидає приймач).

Правила (О5.2):
  * час події, а не час надходження: withWatermark("event_time", WATERMARK_MINUTES);
  * дублі (О5.1): dropDuplicatesWithinWatermark(event_id) – стан дублів обмежений тим самим
    горизонтом, що й запізнення, тому не росте безмежно;
  * вікно [початок, кінець): window(event_time, 15 хв, 1 хв) – подія точно на межі належить
    наступному вікну; ключ car_id; показник – кількість, точна сума (decimal з одним знаком)
    і середнє power_kw;
  * режим append: Spark віддає вікно один раз, коли межа часу подій пройшла його кінець, і
    більше його не змінює – це й є фіналізовані результати для GET /v1/panel.

Приймач (О5.4) – foreachBatch, одна транзакція PostgreSQL на мікропакет:
  1) INSERT panel_batch (run, batch_id) ON CONFLICT -> deliveries + 1. Якщо мікропакет уже був
     застосований (повторна доставка після відновлення з контрольної точки), рядки не пишуться;
  2) інакше INSERT panel_window ... ON CONFLICT (run, car_id, window_start) DO UPDATE – той самий
     ключ вікна дає той самий рядок, а не другий запис.
Spark позначає мікропакет завершеним у контрольній точці лише ПІСЛЯ повернення foreachBatch, тож
загибель між COMMIT і цією позначкою (керована відмова stream_after_sink_before_commit) дає
повторну доставку того самого batch_id з тими самими даними.

Змінні: TELEMETRY_TOPIC (telemetry), STREAM_RUN (main), WATERMARK_MINUTES (5), WINDOW_MINUTES (15),
SLIDE_MINUTES (1), DEDUP (on), MAX_OFFSETS_PER_TRIGGER (500), TRIGGER_S (2), CHECKPOINT_DIR.
"""

import os
import sys
from decimal import ROUND_HALF_EVEN, Decimal
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import DecimalType, DoubleType, StringType, StructField, StructType

DB = os.environ.get("DATABASE_URL", "postgresql://app:app@postgres:5432/app")
TOPIC = os.environ.get("TELEMETRY_TOPIC", "telemetry")
RUN = os.environ.get("STREAM_RUN", "main")
WATERMARK_MINUTES = int(os.environ.get("WATERMARK_MINUTES", "5"))
WINDOW_MINUTES = int(os.environ.get("WINDOW_MINUTES", "15"))
SLIDE_MINUTES = int(os.environ.get("SLIDE_MINUTES", "1"))
DEDUP = os.environ.get("DEDUP", "on") == "on"
MAX_OFFSETS = os.environ.get("MAX_OFFSETS_PER_TRIGGER", "500")
TRIGGER_S = int(os.environ.get("TRIGGER_S", "2"))
CHECKPOINT = os.environ.get("CHECKPOINT_DIR", f"/data/checkpoints/stream-{RUN}")
FAULT_DIR = Path(os.environ.get("FAULT_DIR", "/faults"))

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("car_id", StringType()),
        StructField("zone", StringType()),
        StructField("power_kw", DoubleType()),
        StructField("event_time", StringType()),
    ]
)


def average(total: Decimal, count: int) -> Decimal:
    """Те саме правило округлення, що й у пакетному розрахунку (dpc/api/app/panel.py)."""
    return (total / count).quantize(Decimal("0.0001"), rounding=ROUND_HALF_EVEN)


def fault(name: str) -> None:
    """Керована відмова: файл-прапорець у FAULT_DIR спрацьовує один раз і завершує драйвер."""
    flag = FAULT_DIR / name
    if flag.exists():
        flag.unlink()
        print(f"fault.hit {name}", flush=True)
        os._exit(137)


def write_batch(batch: DataFrame, batch_id: int) -> None:
    rows = batch.where(F.col("car_id") != "tick").select(
        F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
        "car_id", "events", "sum_power_kw",
    ).collect()
    with psycopg.connect(DB) as conn, conn.transaction():
        cur = conn.execute(
            """
            INSERT INTO panel_batch (run, batch_id, rows_written) VALUES (%s, %s, %s)
            ON CONFLICT (run, batch_id) DO UPDATE SET deliveries = panel_batch.deliveries + 1
            RETURNING deliveries
            """,
            (RUN, batch_id, len(rows)),
        )
        deliveries = cur.fetchone()[0]
        if deliveries == 1:
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO panel_window (run, car_id, window_start, window_end, events, sum_power_kw,
                                              avg_power_kw, batch_id)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (run, car_id, window_start) DO UPDATE
                      SET window_end = EXCLUDED.window_end, events = EXCLUDED.events,
                          sum_power_kw = EXCLUDED.sum_power_kw, avg_power_kw = EXCLUDED.avg_power_kw,
                          batch_id = EXCLUDED.batch_id, written_at = now()
                    """,
                    (RUN, r["car_id"], r["window_start"], r["window_end"], r["events"], r["sum_power_kw"],
                     average(r["sum_power_kw"], r["events"]), batch_id),
                )
    print(f"batch {batch_id}: {len(rows)} windows, delivery {deliveries}"
          + ("" if deliveries == 1 else " (replay: already applied, skipped)"), flush=True)
    fault("stream_after_sink_before_commit")  # О5.4: результат зафіксовано, мікропакет ще не позначено


class Progress(StreamingQueryListener):
    """Межа часу подій і відкинуті запізнілі рядки кожного мікропакета -> stream_progress."""

    def onQueryStarted(self, event) -> None:  # noqa: N802, ANN001
        pass

    def onQueryIdle(self, event) -> None:  # noqa: N802, ANN001
        pass

    def onQueryTerminated(self, event) -> None:  # noqa: N802, ANN001
        pass

    def onQueryProgress(self, event) -> None:  # noqa: N802, ANN001
        p = event.progress
        ops = p.stateOperators or []
        watermark = (p.eventTime or {}).get("watermark")
        try:
            with psycopg.connect(DB) as conn:
                conn.execute(
                    "INSERT INTO stream_progress (run, batch_id, watermark, input_rows, dropped_late, state_rows)"
                    " VALUES (%s, %s, %s, %s, %s, %s)",
                    (RUN, p.batchId, watermark, p.numInputRows, sum(o.numRowsDroppedByWatermark for o in ops),
                     sum(o.numRowsTotal for o in ops)),
                )
        except psycopg.Error as exc:
            print(f"progress not recorded: {exc}", file=sys.stderr, flush=True)


def register_run() -> None:
    restarted = Path(CHECKPOINT, "commits").exists()
    with psycopg.connect(DB) as conn:
        conn.execute(
            """
            INSERT INTO panel_run (run, topic, window_minutes, slide_minutes, watermark_minutes, dedup, checkpoint)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (run) DO UPDATE SET restarts = panel_run.restarts + %s
            """,
            (RUN, TOPIC, WINDOW_MINUTES, SLIDE_MINUTES, WATERMARK_MINUTES, DEDUP, CHECKPOINT, int(restarted)),
        )
    print(f"run {RUN}: topic {TOPIC}, window {WINDOW_MINUTES}/{SLIDE_MINUTES} min, watermark {WATERMARK_MINUTES} min,"
          f" dedup {DEDUP}, checkpoint {CHECKPOINT} ({'restart' if restarted else 'new'})", flush=True)


def build(spark: SparkSession) -> DataFrame:
    events = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", MAX_OFFSETS)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("power_kw", F.col("power_kw").cast(DecimalType(10, 1)))
        .withWatermark("event_time", f"{WATERMARK_MINUTES} minutes")
    )
    if DEDUP:
        events = events.dropDuplicatesWithinWatermark(["event_id"])
    # tick НЕ відфільтровується тут: оптимізатор Spark переносить такий фільтр нижче за withWatermark,
    # і тоді tick не просуває межу часу подій (перевірено: з DEDUP=off межа зупинялась на 07:54:19).
    # Вікна tick відкидає приймач write_batch.
    return events.groupBy(
        F.window("event_time", f"{WINDOW_MINUTES} minutes", f"{SLIDE_MINUTES} minute").alias("w"), "car_id"
    ).agg(F.count(F.lit(1)).alias("events"), F.sum("power_kw").alias("sum_power_kw"))


def main() -> None:
    spark = (SparkSession.builder.appName(f"stream-{RUN}")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", os.environ.get("SHUFFLE_PARTITIONS", "4"))
             .getOrCreate())
    register_run()
    spark.streams.addListener(Progress())
    query = (
        build(spark).writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime=f"{TRIGGER_S} seconds")
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
