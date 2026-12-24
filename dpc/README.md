# Частина DPC

Каталог починається з комплекту курсу «Розподілені та паралельні обчислення»
([a-kovt/distributed-parallel-computing-course](https://github.com/a-kovt/distributed-parallel-computing-course), MIT).
Опис платформи, запуск і результати – у [кореневому README](../README.md).

| Шлях | Що це |
|---|---|
| `api/app/rental_starts.py` | наш код: приймання команд, обмежена черга, пул обробників, ресурс зони; диспетчер задач Ray з `IN_FLIGHT_LIMIT` і `Idempotency-Key` (ЛР3) |
| `api/app/ray_tasks.py`, `effects.py` | наш код (ЛР3): задача Ray `start_rental` (виконавець) і приймач ефекту в одній транзакції |
| `api/app/compute.py`, `integral.py` | наш код (ЛР2): `POST /v1/compute`, пул процесів, поділ і об'єднання, методи й сумування, режими спільної суми |
| `api/app/reports.py` | наш код (ЛР4): запуск звіту через spark-runner, опублікований звіт, еталон без Spark і звірка, план |
| `spark/jobs/report.py` | наш код (ЛР4): задача Spark звіту, варіанти з'єднання й усунення перекосу, атомарна публікація |
| `tools/generator/spec.c08.json`, `columns.c08.py` | наш опис історії оренд і довідника зон для генератора комплекту (ЛР4) |
| `spark/jobs/stream.py`, `api/app/panel.py`, `tools/generator/telemetry_c08.py` | наш код (ЛР5): потокова задача telemetry, панель фіналізованих вікон і пакетний розрахунок, генератор подій і сценаріїв |
| `api/app/*` (інші модулі) | каркас комплекту: токен, журнал, Problem Details, /health, /metrics |
| `openapi.yaml` | контракт сервісу `api` |
| `client/` | вебклієнт платформи |
| `spark/runner.py`, `spark/Dockerfile`, `tools/generator/generate_history.py` | засоби комплекту, використані в ЛР4 |
| `coordinator/main.py` | наш код (ЛР6): координатор ролі; `etcd.py` – клієнт etcd з комплекту |
| `tools/jsonl_to_kafka.py`, `configs/spark/` | надсилання подій у Kafka й налаштування Spark |
