-- Частина DPC, ЛР4: запуски пакетного звіту Spark (POST /v1/reports/main/refresh).
-- Стан запуску береться в spark-runner і зберігається тут, щоб GET /v1/reports/main знав
-- останній запуск і після перезапуску api. Сам результат – файли в /data/reports (Д4.3).
CREATE TABLE report_run (
  run          text PRIMARY KEY,                    -- id запуску spark-runner = каталог runs/<run>
  report       text NOT NULL DEFAULT 'main',
  state        text NOT NULL CHECK (state IN ('running', 'done', 'failed')),
  options      jsonb NOT NULL,                      -- partitions, broadcast, skew, salts
  requested_at timestamptz NOT NULL DEFAULT now(),
  finished_at  timestamptz,
  seconds      double precision,
  log_tail     text
);

CREATE INDEX report_run_recent ON report_run (report, requested_at DESC);
