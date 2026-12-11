-- Web ЛР6, О6.1, крок 4 – скорочення (contract). Виконується ОКРЕМО, коли:
--   * усі екземпляри app-a, app-b, worker – нової версії (попередня не задає insured та insurance_minor);
--   * заповнення порціями завершено (python -m app.backfill_insurance показує 0 рядків із NULL) – на великій
--     таблиці, щоб тут не блокувати її одним UPDATE;
-- Поки ці умови не виконано, у .env задано MIGRATE_TO=012 і migrate зупиняється перед цим файлом.
-- На новій порожній базі (docker compose up з нуля) попередньої версії немає – файл застосовується одразу.
--
-- Залишок незаповнених рядків (оновлення бази ЛР5 одним `docker compose up`, без окремого кроку заповнення)
-- дозаповнюється тут тим самим правилом, що й app.backfill_insurance: NULL – оренда попередньої версії,
-- тобто без страхування. Після поетапного заповнення таких рядків 0 і цей UPDATE нічого не змінює.

DO $$
DECLARE
  left_rows bigint;
BEGIN
  UPDATE rental
     SET insured = coalesce(insured, false),
         insurance_minor = CASE WHEN status = 'finished' THEN coalesce(insurance_minor, 0) ELSE insurance_minor END
   WHERE insured IS NULL OR (status = 'finished' AND insurance_minor IS NULL);
  GET DIAGNOSTICS left_rows = ROW_COUNT;
  IF left_rows > 0 THEN
    RAISE NOTICE 'contract: % rental rows were not backfilled yet – filled here as "without insurance"', left_rows;
  END IF;
END $$;

-- Після цього кроку попередня версія НЕ може завершити оренду (CHECK нижче), тож повернення до неї –
-- лише до цього файла (README, «Web · ЛР6»). DEFAULT false лишає можливим INSERT без вибору страхування.
ALTER TABLE rental ALTER COLUMN insured SET DEFAULT false;
ALTER TABLE rental ALTER COLUMN insured SET NOT NULL;
ALTER TABLE rental ADD CONSTRAINT rental_finished_has_insurance_part
  CHECK (status <> 'finished' OR insurance_minor IS NOT NULL);
