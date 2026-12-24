# Частина Web

Каталог починається з комплекту курсу «Обмін даними у Web-застосунках»
([a-kovt/web-interactions-course](https://github.com/a-kovt/web-interactions-course), MIT).
Опис системи, запуск і результати – у [кореневому README](../README.md).

| Шлях | Що це |
|---|---|
| `server/app/rentals.py`, `cars.py`, `users.py` | наш код: головна операція, продовження з If-Match, скасування, мої оренди, вільні авто, функція персоналу (ЛР3), вхід, вихід, сесії й обмеження спроб входу (ЛР3) |
| `server/app/browser.py` | наш код (ЛР3): перевірка `Origin` / `Sec-Fetch-Site` змінювальних запитів до виконання дії |
| `server/app/idempotency.py` | наш код (ЛР2): ключі ідемпотентності в одній транзакції з орендою, прибирання прострочених |
| `server/app/operations.py`, `events.py` | наш код (ЛР4): довга операція розблокування (`202`, стан операції), запис подій у `outbox` у форматі CloudEvents 1.0 |
| `server/app/publisher.py`, `worker.py` | наш код (ЛР4): публікатор outbox і обробник `unlock.requested` (окремі процеси); `broker.py`, `background.py` – каркас |
| `server/app/notifications.py`, `gateway.py`, `dpc_bridge.py` | наш код (ЛР5): квиток WebSocket, стрічка й межа, запис сповіщення з позицією; шлюз (квиток, Origin, доставка, 1008); передавання старту й завершення оренди в DPC |
| `tools/external-sim/` | симулятор комплекту, налаштований як «сервіс авто» (`compose.yaml`) |
| `server/app/*` (інші модулі) | каркас комплекту: журнал, X-Request-ID, Problem Details, /health, пул БД |
| `openapi.yaml` | контракт частини Web |
| `client/` | вебклієнт; `api.js` – повтори з тим самим ключем і «результат невідомий» (ЛР2), вхід і cookie сесії (ЛР3), запуск і опитування довгої операції (ЛР4); `notifications.js` – сповіщення наживо, стрічка й дочитування (ЛР5) |
| `tools/evil-origin/` | сторінка «стороннього сайту» для О3.3 (комплект; адресу й тіло змінено на бронювання) |
| `configs/nginx/nginx.conf` | балансувальник (ЛР1 – лише app-a, app-b) |
| `configs/migrate/migrate.sh` | застосування SQL-міграцій з кореневого `migrations/` |
| `configs/broker/kafka/topics.sh` | створення тем Kafka |
| `tools/rolling-update.sh`, `rolling-update.ps1` | поступове оновлення екземплярів (ЛР6) для Linux і Windows |
| `docs/client-v1.json`, `docs/events/` | збережені запити клієнта ЛР5 і приклади подій v1, v2 для перевірки сумісності (ЛР6) |
