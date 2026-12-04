-- Частина DPC (спільний проєкт, ЛР5): завершення оренди звільняє авто зони.
-- Web передає в DPC і старт (command_id = rental_id), і завершення тієї самої оренди; лічильник
-- zone_cars.rented змінює тільки DPC. Ефект старту не видаляється – позначається завершеним,
-- тож інваріант зони тепер: rented = кількість НЕзавершених ефектів <= cars_total.
ALTER TABLE rental_start_effect ADD COLUMN ended_at timestamptz;
CREATE INDEX rental_start_effect_open ON rental_start_effect (zone_id) WHERE ended_at IS NULL;
