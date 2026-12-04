-- Частина DPC, ЛР5: результати потокової задачі (топік telemetry) – фіналізовані вікна.

-- О5.2, О5.4: одне ковзне вікно 15 хв (крок 1 хв) одного авто – один рядок. Ключ – (run, car_id,
-- window_start): приймач foreachBatch пише INSERT ... ON CONFLICT DO UPDATE, тож повтор мікропакета
-- не створює другого запису. run відокремлює досліди (різні теми, запізнення, контрольні точки).
CREATE TABLE panel_window (
  run           text NOT NULL,
  car_id        text NOT NULL,
  window_start  timestamptz NOT NULL,
  window_end    timestamptz NOT NULL,
  events        integer NOT NULL CHECK (events > 0),
  sum_power_kw  numeric(14, 1) NOT NULL,                 -- точна сума (power_kw з одним знаком)
  avg_power_kw  numeric(12, 4) NOT NULL,                 -- середнє, округлене до 4 знаків
  batch_id      bigint NOT NULL,                         -- мікропакет, що записав рядок
  written_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run, car_id, window_start),
  CHECK (window_end > window_start)
);

-- Облік мікропакетів у тій самій транзакції, що й рядки вікон: повторна доставка того самого
-- batch_id (після відновлення з контрольної точки) упізнається й не застосовується вдруге.
CREATE TABLE panel_batch (
  run          text NOT NULL,
  batch_id     bigint NOT NULL,
  rows_written integer NOT NULL,
  deliveries   integer NOT NULL DEFAULT 1,               -- скільки разів Spark передав цей мікропакет
  committed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run, batch_id)
);

-- Хід потокової задачі (слухач StreamingQueryListener): межа часу подій і відкинуті рядки.
CREATE TABLE stream_progress (
  run            text NOT NULL,
  batch_id       bigint NOT NULL,
  watermark      timestamptz,
  input_rows     bigint NOT NULL,
  dropped_late   bigint NOT NULL,                        -- numRowsDroppedByWatermark
  state_rows     bigint NOT NULL,
  recorded_at    timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (run, batch_id, recorded_at)
);

-- Параметри запуску потокової задачі (пише задача під час старту): тема, вікно, запізнення,
-- усунення дублів. За ними GET /v1/panel/batch рахує той самий набір подій тими самими правилами.
CREATE TABLE panel_run (
  run               text PRIMARY KEY,
  topic             text NOT NULL,
  window_minutes    integer NOT NULL,
  slide_minutes     integer NOT NULL,
  watermark_minutes integer NOT NULL,
  dedup             boolean NOT NULL,
  checkpoint        text NOT NULL,
  started_at        timestamptz NOT NULL DEFAULT now(),
  restarts          integer NOT NULL DEFAULT 0              -- запусків з тієї самої контрольної точки
);
