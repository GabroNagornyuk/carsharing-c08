-- Демодані ЛР6.
-- Web О6.2: окреме авто для повтору збережених запитів клієнта попередньої версії (web/docs/client-v1.json):
-- повтор бронює й скасовує саме його, не заважаючи іншим перевіркам. Парк зони center у DPC – на одне авто більше.
INSERT INTO car (id, zone_id, plate, class, charge_pct, price_min_minor, price_km_minor)
VALUES ('car-compat-001', 'center', 'AA9001KC', 'economy', 90, 450, 300);
UPDATE zone_cars SET cars_total = cars_total + 1 WHERE zone_id = 'center';

-- DPC О6.3: окрема тестова зона для сценарію старого власника з вимкненою перевіркою покоління
-- (experiments/dpc_fencing.py) – порушення інваріанта не зачіпає основних даних.
INSERT INTO zone (id, name) VALUES ('fence-test', 'Тестова зона досліду О6.3 DPC');
INSERT INTO zone_cars (zone_id, cars_total) VALUES ('fence-test', 5);
