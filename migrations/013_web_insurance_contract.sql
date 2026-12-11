-- Web ЛР6, О6.1, крок 4 – скорочення (contract). Виконується ОКРЕМО, коли:
--   * усі екземпляри app-a, app-b, worker – нової версії (попередня не задає insured та insurance_minor);
--   * заповнення порціями завершено (python -m app.backfill_insurance показує 0 рядків із NULL);
-- Поки ці умови не виконано, у .env задано MIGRATE_TO=012 і migrate зупиняється перед цим файлом.
-- На новій порожній базі (docker compose up з нуля) попередньої версії немає – файл застосовується одразу.
--
-- Якщо рядки з NULL ще є, міграція падає й нічого не змінює (один файл – одна транзакція).

DO $$
DECLARE
  left_rows bigint;
BEGIN
  SELECT count(*) INTO left_rows FROM rental
   WHERE insured IS NULL OR (status = 'finished' AND insurance_minor IS NULL);
  IF left_rows > 0 THEN
    RAISE EXCEPTION 'contract: % rental rows are not backfilled yet; run python -m app.backfill_insurance', left_rows;
  END IF;
END $$;

-- Після цього кроку попередня версія НЕ може завершити оренду (CHECK нижче), тож повернення до неї –
-- лише до цього файла (README, «Web · ЛР6»). DEFAULT false лишає можливим INSERT без вибору страхування.
ALTER TABLE rental ALTER COLUMN insured SET DEFAULT false;
ALTER TABLE rental ALTER COLUMN insured SET NOT NULL;
ALTER TABLE rental ADD CONSTRAINT rental_finished_has_insurance_part
  CHECK (status <> 'finished' OR insurance_minor IS NOT NULL);
