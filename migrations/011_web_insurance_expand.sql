-- Web ЛР6, О6.1, крок 1 – розширення схеми (expand). Зміна картки C08: страхування оренди за окрему плату.
--
-- Лише додавання: нова таблиця тарифів, нові стовпці без NOT NULL і без DEFAULT, прапорець функції.
-- Сервер попередньої версії (ЛР5) цих стовпців не знає й працює далі: його INSERT лишає їх NULL.
-- NULL у rental.insured означає «оренду записала попередня версія, вибору страхування не було» –
-- рахується як «без страхування». Тому DEFAULT тут навмисно немає: за кількістю нових рядків із NULL
-- видно, чи ще пишуть екземпляри попередньої версії (умова для заповнення й увімкнення прапорця).
-- ALTER TABLE ... ADD COLUMN без DEFAULT не переписує таблицю: блокування – миттєве.

-- Ціна страхування – копійки за хвилину за класом авто (навчальне припущення).
CREATE TABLE insurance_tariff (
  class            text PRIMARY KEY CHECK (class IN ('economy', 'comfort', 'business')),
  price_min_minor  integer NOT NULL CHECK (price_min_minor >= 0),
  currency         char(3) NOT NULL DEFAULT 'UAH'
);

INSERT INTO insurance_tariff (class, price_min_minor) VALUES
  ('economy', 50),
  ('comfort', 80),
  ('business', 120);

ALTER TABLE rental
  ADD COLUMN insured             boolean,   -- NULL – записано попередньою версією (без вибору)
  ADD COLUMN insurance_min_minor integer CHECK (insurance_min_minor >= 0),  -- ціна, зафіксована під час бронювання
  ADD COLUMN insurance_minor     bigint  CHECK (insurance_minor >= 0),      -- частина суми за страхування (finished)
  ADD CONSTRAINT rental_insured_has_price CHECK (insured IS NOT TRUE OR insurance_min_minor IS NOT NULL);

-- Версія схеми даних події (CloudEvents dataschema). NULL – подію записала попередня версія (v1).
ALTER TABLE outbox ADD COLUMN data_version smallint;

-- Прапорець функції: спільний для app-a і app-b, перемикається без перезапуску (python -m app.flags).
CREATE TABLE feature_flag (
  name        text PRIMARY KEY,
  enabled     boolean NOT NULL DEFAULT false,
  updated_at  timestamptz NOT NULL DEFAULT now(),
  updated_by  text
);

INSERT INTO feature_flag (name, enabled) VALUES ('rental-insurance', false);
