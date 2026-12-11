# C08. Каршеринг – спільний проєкт курсів «Обмін даними у Web-застосунках» і «Розподілені та паралельні обчислення»

Опис реалізованого проєкту та його результатів за шаблонами `README-template.md` обох курсів.
Частина Web обслуговує водіїв, частина DPC веде облік оренд зон; спільні PostgreSQL і предметна модель.

## 1. Курс і тема

| | |
|---|---|
| Курси | «Обмін даними у Web-застосунках» (Web) · «Розподілені та паралельні обчислення» (DPC) |
| Тема | C08. Каршеринг |
| Автори | Володимир Нагорнюк, Владислав Даценко |
| Стан | виконано ЛР1–ЛР6 обох курсів |

## 2. Проєкт

Водій бронює автомобіль на 15 хвилин, розблоковує його після перевірки посвідчення, їде й завершує
оренду. Головна складність – двоє на один автомобіль біля аеропорту.

**Ролі.** Водій (`user`) бронює й бачить лише свої оренди; оператор (`staff`) переводить авто на обслуговування
(`POST /v1/cars/{id}/service`). З ЛР3 користувач входить логіном і паролем, сесія – у cookie.

**Головна операція.** Web – `POST /v1/rentals`, бронювання автомобіля (стан `held`). DPC – `POST /v1/rental-starts`,
команда «старт оренди» в обмежену чергу; з ЛР3 її виконує задача Ray, а ресурс змінює приймач результату.
**Довга операція (Web ЛР4).** `POST /v1/rentals/{id}/unlocks` – перевірка посвідчення й розблокування авто сервісом
авто (2–8 с) – виконується асинхронно: `202` + операція `pending → running → succeeded | failed`. Завершення активної
оренди – `POST /v1/rentals/{id}/cancel` з пробігом. **Пакетний звіт (DPC ЛР4)** – середня тривалість і виручка за
зонами й днями тижня в Spark, звірений із незалежним еталоном.

**Стани й переходи.** Оренда (Web): `held → active → finished`; `held → expired | cancelled`.
Операція розблокування (Web ЛР4): `pending → running → succeeded | failed`.
Команда старту (DPC): `queued → processing → done | rejected | failed`.

```mermaid
stateDiagram-v2
    [*] --> held: POST /v1/rentals
    held --> active: розблокування succeeded (ЛР4)
    held --> expired: минуло 15 хв
    held --> cancelled: скасування
    active --> finished: завершення
```

**Ресурс та інваріанти.**

| # | Інваріант | Частина | Як забезпечено |
|---|---|---|---|
| 1 | Автомобіль не більше ніж в одній незавершеній оренді (`held` або `active`) | Web | `SELECT … FOR UPDATE` рядка `car` у транзакції бронювання + частковий унікальний індекс `rental_one_open_per_car` |
| 2 | Автомобіль на обслуговуванні не бронюється | Web | перевірка `car.status` під тим самим блокуванням |
| 3 | Орендованих авто зони не більше, ніж є (`zone_cars`): `rented` = кількість ефектів ≤ `cars_total` | DPC | `SELECT … FOR UPDATE` рядка `zone_cars`; перевірка, зміна й запис ефекту – одна транзакція |
| 4 | Повтор бронювання з тим самим `Idempotency-Key` не створює другої оренди | Web | ключ, відбиток тіла й відповідь записуються в тій самій транзакції, що й оренда (ЛР2) |
| 5 | Старт оренди за одним `command_id` змінює ресурс не більше одного разу, хоч скільки разів задачу повторено | DPC | рішення приймача з первинним ключем `command_id`; перевірка повтору, зміна `zone_cars` і запис рішення – одна транзакція (ЛР3) |
| 6 | Одна команда розблокування – не більше одного розблокування авто в сервісі авто й одне сповіщення | Web | ключ постачальника = id операції; позначка «обробник – подія», стан операції, оренда й сповіщення – одна транзакція; зміщення Kafka – після `COMMIT` (ЛР4) |
| 7 | Почати оренду можна лише за чинним бронюванням | Web | `held` і `expires_at > now()` перевіряються під `FOR UPDATE` оренди під час створення операції; поки операція не завершена, бронювання не спливає й не скасовується (ЛР4) |

**Повільний виклик (DPC).** Перевірка посвідчення водія, 300–900 мс; посвідчення водіїв з id на `nolicense` не
підтверджується (навчальне правило).

**Точні величини й час.** Тариф – копійки за хвилину й за кілометр (`integer`), суми – `bigint` копійок + валюта `UAH`.
Моменти – `timestamptz`, у клієнті показуються в зоні `Europe/Kyiv` (назва зони зберігається окремо в `zone.time_zone`).
Заряд – цілі відсотки 0–100. Бронювання – 15 хв (`HOLD_MINUTES`).

**Розрахунок ЛР2 (DPC).** n(t) = N(1 − e^(−t/τ)) – скільки авто зони в оренді через t годин від 6:00: зранку попит
«розганяється» до всього парку N зі сталою τ. Інтеграл на [a; b] – машино-години оренди, за якими рахують виручку
(тариф – копійки за хвилину). Еталон – через первісну F(t) = N(t + τe^(−t/τ)). Навчальні значення: N = 10 (парк
аеропорту), τ = 1.5 год, [0; 12] (6:00–18:00) → 105.005 машино-години. Кількість частин n задає навантаження.

**Зовнішня система й події (Web ЛР4).** Симулятор «сервіс авто» `POST /unlock` відповідає за 2–8 с; 10 % –
«посвідчення не підтверджено», 5 % – тимчасова `503`; ефект – одна оренда на команду. Події в темі `domain-events`
(CloudEvents 1.0): `rental.created`, `unlock.requested`, `rental.started`, `rental.finished`; ключ повідомлення – id
оренди. Сповіщення користувачу (`car.unlocked`, `unlock.rejected`) записуються в таблицю `notification` з позицією в
стрічці користувача й доставляються наживо через WebSocket (ЛР5).

**Сповіщення наживо (Web ЛР5).** Клієнт бере одноразовий квиток `POST /v1/ws-tickets` (30 с) і підключається до
`/v1/ws?ticket=` через nginx до одного з двох шлюзів. Обробник ЛР4 у тій самій транзакції, що й результат
розблокування, пише сповіщення й вихідну подію в тему `notifications` (ключ – id користувача); кожен шлюз читає всю
тему власною групою споживачів і надсилає сповіщення з'єднанням адресата. Пропущене клієнт дочитує зі стрічки
`GET /v1/me/notifications?after=` до межі `/head`.

**Потік DPC (ЛР5).** Тема `telemetry` (одна партиція): подія `{event_id, car_id, zone, power_kw, event_time}` –
вимір потужності авто (кВт, один знак; рекуперація від'ємна). Генератор [telemetry_c08.py](dpc/tools/generator/telemetry_c08.py):
20 авто демоданих, кожне раз на 60 с з 06:00 протягом 120 хв (2 400 подій, однакові проміжки – як вимагає картка
для контрольного набору). Показник – середнє `power_kw` за `car_id` у ковзному вікні 15 хв із кроком 1 хв;
допустиме запізнення 5 хв (картка: блок у підземному паркінгу надсилає дані до 5 хв пізніше).

**Звіт DPC (ЛР4).** Історія оренд у Parquet (`rental_id, zone_id, car_class, car_id, start, minutes, km,
amount_minor`) і довідник зон (`zone_id, zone_name, city, time_zone`); гарячий ключ – аеропорт (42 % рядків).
День тижня береться за місцевим часом зони з довідника.

**Зміна системи (Web ЛР6).** Страхування оренди за окрему плату: `POST /v1/rentals` приймає необов'язкове
`insurance: true`, ціна за хвилину – за класом авто (економ 0.50, комфорт 0.80, бізнес 1.20 грн/хв), фіксується в
оренді під час бронювання й додається до суми завершення (`amount.insurance_minor`). Наявні оренди й запити клієнта
попередньої версії без цього поля – без страхування, як раніше. Нову поведінку вмикає прапорець `rental-insurance`.

**Координована роль (DPC ЛР6).** Служба віддаленого блокування авто після оренди: два координатори, власник ролі – через
оренду etcd (TTL 5 с); захищений запис – команда блокування авто, яку ресурс приймає лише з поточним зареєстрованим
поколінням (`create_revision` ключа ролі).

## 3. Архітектура

```mermaid
flowchart LR
    WC[вебклієнт Web<br/>:8081] -->|HTTP, cookie сесії| N[nginx :8080<br/>least_conn]
    N --> A[app-a]
    N --> B[app-b]
    A --> PG[(PostgreSQL)]
    B --> PG
    PG -->|outbox, SKIP LOCKED| PUB[publisher]
    PUB -->|CloudEvents| K[[Kafka<br/>domain-events]]
    K --> WK[worker<br/>група worker]
    WK -->|POST /unlock<br/>Idempotency-Key = op| SIM[external-sim<br/>«сервіс авто»]
    WK -->|одна транзакція:<br/>результат + сповіщення| PG
    PUB -->|notifications<br/>ключ = користувач| K2[[Kafka<br/>notifications]]
    K2 --> GA[gateway-a]
    K2 --> GB[gateway-b]
    WC -->|WebSocket /v1/ws?ticket=| N
    N -->|"= /v1/ws"| GA
    N --> GB
    K --> BR[dpc-bridge<br/>група dpc-bridge]
    BR -->|POST /v1/rental-starts<br/>command_id = rental_id| API
    DC[клієнт DPC / сценарії<br/>:8083] -->|HTTP, Bearer| API[api :8000]
    API --> Q[[обмежена черга]] --> D[диспетчер<br/>≤ IN_FLIGHT_LIMIT задач]
    D -->|ray://ray-head:10001| RAY[ray-head + ray-worker<br/>задача start_rental]
    RAY -->|POST /v1/rental-start-effects| API
    API -->|приймач: одна транзакція| PG
    API -->|POST /v1/compute| PP[пул процесів<br/>workers = 1, 2, 4]
    API -->|POST /jobs| SR[spark-runner<br/>координатор Spark]
    SR --> SM[spark-master] --> SW[spark-worker-1, 2<br/>виконавці]
    SW -->|Parquet| DATA[(том data:<br/>history, zones, reports)]
    API -->|еталон, звіт| DATA
    TEL[[Kafka telemetry]] --> ST[stream<br/>Structured Streaming]
    ST -->|foreachBatch, upsert| PG
    API -->|/v1/panel/batch| TEL
    CA[coordinator-a] -->|lease TTL 5 с<br/>/roles/car-lock| ETCD[(etcd)]
    CB[coordinator-b] --> ETCD
    CA -->|покоління + POST /v1/car-locks| API
    CB --> API
```

| Компонент | Технологія | Роль |
|---|---|---|
| `nginx` | nginx 1.31 | балансувальник `least_conn` перед `app-a`, `app-b` і шлюзами; передає `X-Request-ID`; адреси екземплярів перечитує з DNS Docker кожні 5 с (`resolve`), тож після `docker compose stop/start` перезапуск nginx не потрібен |
| `app-a`, `app-b` | Python 3.14, FastAPI, psycopg 3 | сервер Web; стану в процесі немає, усе в базі |
| `api` | Python 3.14, FastAPI, asyncio, `concurrent.futures.ProcessPoolExecutor`, клієнт Ray | сервіс DPC: приймання, черга, диспетчер задач Ray, приймач результатів і ресурс зони; паралельний розрахунок ЛР2 у процесах |
| `ray-head`, `ray-worker` | Ray 2.59 (той самий образ, що й `api`) | вузли кластера: виконують задачі `start_rental` (перевірка посвідчення й доставка результату приймачу); панель – :8265 |
| `publisher` | той самий образ, що й `app-a` | ЛР4: читає порції `outbox` (`FOR UPDATE SKIP LOCKED`), публікує в Kafka, позначає після підтвердження брокера |
| `worker` | той самий образ | ЛР4: обробник `unlock.requested` – звернення до сервісу авто й фіксація результату |
| `broker`, `broker-init`, `kafka-ui` | Apache Kafka 4.3 (KRaft), kafbat UI | теми `domain-events` (3 частини), `domain-events.dlq`, `notifications` (3), `telemetry` (1); друге ім'я брокера `kafka` – для комплекту DPC; перегляд – :8085 |
| `gateway-a`, `gateway-b` | той самий образ, `python -m app.serve app.gateway:app --ws-ping 20` | ЛР5: шлюзи WebSocket за nginx (`location = /v1/ws`, `least_conn`); квиток і Origin, з'єднання користувачів, читання `notifications` власною групою |
| `dpc-bridge` | той самий образ | ЛР5, спільний проєкт: `rental.started` → `POST /v1/rental-starts` DPC, `rental.finished` → `…/end`; повтори з тим самим `command_id` |
| `stream` | Spark 4.2 Structured Streaming (PySpark), конектор Kafka | ЛР5 DPC: тема `telemetry` → ковзні вікна → `panel_window`; контрольна точка в томі `data`, інтерфейс – :4041 |
| `external-sim` | симулятор із комплекту курсу | «сервіс авто» `POST /unlock`: 2–8 с, 10 % відмов, 5 % `503`; результат за ключем пам'ятає на томі |
| `spark-master`, `spark-worker-1`, `spark-worker-2` | Spark 4.2 standalone (PySpark) | кластер: 2 вузли × 2 ядра; інтерфейс майстра – :8280 |
| `spark-runner`, `spark-history` | запускач задач комплекту, сервер історії Spark | `spark-submit` задачі `report.py` на запит api (інтерфейс координатора – :4040); журнали задач – :18080 |
| `datagen`, `datagen-big` | генератор історії комплекту + стовпці C08 | невеликий набір О4.2 (2·10^5 рядків) під час запуску; великий набір О4.1 (10^7) – окремою командою |
| `postgres` | PostgreSQL 17 | спільна база обох частин |
| `migrate` | `psql` + SQL-файли | застосовує `migrations/NNN_*.sql` по порядку під час запуску; `MIGRATE_TO=012` – зупинка перед скороченням схеми (ЛР6) |
| `etcd` | etcd 3.7 | ЛР6 DPC: ключ ролі `/roles/car-lock` з орендою (lease) |
| `coordinator-a`, `coordinator-b` | Python 3.14, лише стандартна бібліотека | ЛР6 DPC: координатори ролі «служба віддаленого блокування після оренди»; власник реєструє покоління й надсилає команди блокування в api |

На схемі – реалізовані компоненти ЛР1–ЛР6. З ЛР6 `app-a`, `app-b` і шлюзи запускаються через `app.serve` – uvicorn із
коректним завершенням після `SIGTERM` (О6.3).

**Шлях запиту Web.** Клієнт (cookie сесії, новий `Idempotency-Key` на бронювання, той самий у повторах) → nginx →
перевірка Origin / Sec-Fetch-Site для змінювальних запитів → сесія з бази → один з
екземплярів → одна транзакція: блокування ключа (`pg_try_advisory_xact_lock`), запис ключа, блокування авто,
перевірка інваріантів 1–2, позначення простроченого `held` як `expired`, вставка `rental`, запис відповіді в рядок
ключа → фіксація → `201` з `Location`. Повтор з тим самим ключем на будь-якому екземплярі отримує збережену відповідь.

**Шлях довгої операції Web (ЛР4).** `POST /v1/rentals/{id}/unlocks` з `Idempotency-Key` → одна транзакція: ключ
ідемпотентності (ЛР2), `FOR UPDATE` оренди, перевірка «held і строк не минув», рядок `operation` (`pending`), рядок
`outbox` `unlock.requested` → `COMMIT` → `202`, `Location: /v1/operations/{op}`, `Retry-After: 2`. Публікатор
бере неопубліковані рядки порцією `FOR UPDATE SKIP LOCKED`, надсилає їх у `domain-events` з `acks=all` і лише після
підтвердження ставить `published_at`. Обробник (`worker`) читає подію, переводить операцію в `running`, звертається до
`POST /unlock` симулятора з ключем = id операції й тайм-аутом 12 с; `503` чи тайм-аут – повтор із паузою. Остаточний
результат фіксується однією транзакцією: позначка `(unlock-handler, id події)`, оренда `held → active`, операція
`succeeded` + подія `rental.started` + сповіщення `car.unlocked` (або `failed` з причиною + `unlock.rejected`). Лише після
`COMMIT` зміщення підтверджується брокеру. Клієнт опитує `GET /v1/operations/{op}` з паузою `Retry-After`.

**Шлях сповіщення Web (ЛР5).** Обробник ЛР4 у транзакції результату викликає `notifications.notify`: `UPDATE
notification_feed … RETURNING last_position` (рядок стрічки користувача під блокуванням – наступна транзакція того
самого користувача чекає `COMMIT`, тож зафіксовані позиції завжди суцільні 1..N) → рядок `notification` з позицією →
рядок `outbox` з темою `notifications` і ключем id користувача. Публікатор надсилає його в `notifications`; gateway-a і
gateway-b читають тему групами `gateway-a` / `gateway-b` (кожен – усі повідомлення) і кладуть сповіщення в обмежену
чергу кожного з'єднання адресата; окреме завдання з'єднання пише в сокет. Клієнт: квиток → підключення (живі
накопичуються) → `/head` → історія від останньої застосованої позиції до межі → накопичені без повторів; позиція ≤
застосованої – повтор, більша за наступну – прогалина, дочитування історії. Вихід пише `session.revoked` у ту саму тему;
шлюзи закривають з'єднання цієї сесії кодом 1008 (запасний шлях – перевірка сесій раз на 15 с).

**Шлях потоку DPC (ЛР5).** `stream.py`: Kafka `telemetry` → JSON → `event_time` (UTC) → `withWatermark(5 хв)` →
`dropDuplicatesWithinWatermark(event_id)` → `groupBy(window(15 хв, 1 хв), car_id)`: кількість і точна сума
`decimal(10,1)` → режим `append` (вікно віддається один раз, коли межа часу подій пройшла його кінець) →
`foreachBatch`: одна транзакція – облік `(run, batch_id)` у `panel_batch` і `INSERT … ON CONFLICT (run, car_id,
window_start) DO UPDATE` у `panel_window`. Хід кожного мікропакета (межа, відкинуті рядки) пише слухач
`StreamingQueryListener` у `stream_progress`. `GET /v1/panel` читає лише ці фіналізовані вікна; `/v1/panel/batch`
рахує ті самі вікна з усієї теми звичайним Python.

**Шлях звіту DPC (ЛР4).** `POST /v1/reports/main/refresh` → api записує запуск у `report_run` і просить `spark-runner`
виконати `report.py` → координатор Spark будує план, виконавці читають Parquet, з'єднують історію з довідником зон,
групують і пишуть результат у новий каталог `/data/reports/runs/<run>` → координатор атомарно замінює вказівник
`/data/reports/CURRENT` (Д4.3). `GET /v1/reports/main` показує стан останнього запуску й опублікований звіт разом зі
звіркою з еталоном; еталон (`/reference`) api рахує звичайним Python без Spark.

**Шлях запиту DPC.** `POST` резервує місце в черзі (без `await` між перевіркою й резервуванням) → рядок `rental_start`
у стані `queued` → `202` з `Location`. Повна черга – одразу `429` з `Retry-After: 1`, запит не записується.
З ЛР3 (`EXECUTION=ray`, типово) диспетчер бере id з черги, лише коли незавершених задач менше за `IN_FLIGHT_LIMIT`
→ `processing` → задача Ray `start_rental(command_id, …)`: повільний виклик → `POST /v1/rental-start-effects` →
приймач в одній транзакції: блокування рядка запиту, перевірка «рішення вже є?», `zone_cars` під `FOR UPDATE`,
рядок ефекту, рішення `done`/`rejected` → задача повертає результат → api позначає підтвердження (`acked_at`).
Загибель процесу виконавця – системна відмова: Ray повторює задачу (до `RAY_MAX_RETRIES`) з тим самим `command_id`,
повторна доставка отримує збережене рішення. `EXECUTION=local` – пул обробників ЛР1 у процесі api.

**Шлях зміни схеми Web (ЛР6).** `011` (розширення) → оновлення `app-a`, `app-b`, `worker`, шлюзів по черзі
(версії N і N+1 працюють разом: N пише `insured = NULL`, N+1 читає це як «без страхування») → заповнення порціями
`python -m app.backfill_insurance` → `python -m app.flags on` (лише коли `NULL` немає) → оновлення клієнта →
`013` (скорочення: `NOT NULL`, `CHECK`). Порядок і межу повернення описано в розділі 6, «Web · ЛР6».

**Шлях ролі DPC (ЛР6).** Координатор: `lease/grant(5)` → транзакція etcd «створити `/roles/car-lock` з цією орендою,
якщо ключа немає» → покоління = `create_revision` → `POST /v1/coordinator/generations` (ресурс приймає лише більше за
зареєстроване) → цикл: завершені оренди без блокування (`GET /v1/car-locks/pending`) → «команда авто» (0,5 с) →
`POST /v1/car-locks` з поколінням → api в одній транзакції: зареєстроване покоління `FOR SHARE` → порівняння →
`car_lock` → рядок `role_history`. Продовження оренди – кожні 5/3 с в окремому потоці; `SIGTERM` – `revoke`.

**Шлях розрахунку DPC (ЛР2).** `POST /v1/compute` → потік поза циклом подій (api відповідає й під час розрахунку) →
пул процесів → локальні суми частин → об'єднання → `200` зі значенням, еталоном, похибкою, часом і кількістю процесів.

```mermaid
flowchart LR
    P[параметри a, b, n, workers] --> S[поділ вузлів 0..m−1 на p<br/>суцільних відрізків]
    S --> Pool[запуск пулу з p процесів]
    Pool --> W1[процес 1: локальна сума]
    Pool --> W2[процес 2: локальна сума]
    Pool --> Wp[процес p: локальна сума]
    W1 --> M[об'єднання в порядку номерів<br/>× h]
    W2 --> M
    Wp --> M
    M --> R[значення, еталон F b − F a,<br/>похибка, час]
```

Послідовна частина – перевірка параметрів і поділ, запуск і зупинка пулу, передавання завдань, об'єднання p сум,
еталон. Паралельна – лише обчислення f у вузлах. Відрізок частини k – вузли [k·m/p; (k+1)·m/p): без пропусків і
перекриття, розміри відрізняються не більше ніж на 1. Суми додаються в порядку номерів частин, а не завершення,
тому результат при тих самих p і n щоразу однаковий.

**Навчальні припущення.** Демопарк: аеропорт 10 авто, центр 6, Поділ 4 (одне на обслуговуванні). Ресурс DPC
`zone_cars` для цих зон дорівнює парку Web; окремі зони `loadtest` (100 000) і `test-unprotected` (5) – для перевірок DPC.
`QUEUE_CAPACITY=50`, `WORKERS=4`.

### Спільний проєкт

- **Хто змінює стан.** Web змінює лише оренди (`rental`). Лічильник орендованих авто зони (`zone_cars.rented`) і ефекти
  старту змінює тільки DPC. Команду блокування авто після оренди надсилає лише служба DPC – власник ролі `car-lock` (ЛР6 DPC), для завершених
  оренд, які Web передав у DPC (`…/end`); Web показує водію стан авто.
- **Спільні ідентифікатори й ключі повтору.** `car_id`, `rental_id`; `rental_id` Web – це `command_id` старту оренди в DPC
  і ключ його ефекту.
- **Контракт взаємодії (з ЛР5).** Web → DPC: `POST /v1/rental-starts` (`command_id` = `rental_id`, `car_id`,
  `driver_id`, `zone`; `Idempotency-Key` = `rental_id`) після успішного розблокування і `POST
  /v1/rental-starts/{rental_id}/end` після завершення оренди, `Authorization: Bearer` – [dpc/openapi.yaml](dpc/openapi.yaml).
  Надсилає окремий процес Web [dpc_bridge.py](web/server/app/dpc_bridge.py) за подіями `rental.started` і
  `rental.finished` з теми `domain-events` (група `dpc-bridge`), тобто через ту саму таблицю вихідних подій ЛР4.
  Web лише читає зафіксований результат DPC: `GET /v1/rentals/{id}` має поле `start_registration` (стан команди старту).
- **Повтори й недоступність.** Повтор з тим самим `command_id` і тими самими полями повертає поточний стан (`200`) без
  другого запису, з іншими полями – `409`. На `429`, `5xx`, обрив і `409 rental-start-pending` dpc-bridge повторює з
  тим самим `command_id` з паузою (експонента з випадковістю, не менша за `Retry-After`); зміщення Kafka підтверджує
  лише після остаточної відповіді. Повторне завершення – `replayed: true`, лічильник не змінюється.
- **Події Web для DPC.** З ЛР4 Web публікує `rental.started` і `rental.finished` (CloudEvents, ключ – `rental_id`) у
  `domain-events`; рядок історії DPC (`rental_id, zone_id, start, minutes, km, amount_minor`) має ті самі поля й
  одиниці, що й завершена оренда Web (хвилини, цілі копійки). Пакетний звіт ЛР4 DPC рахується на згенерованій
  історії тієї самої структури.
- **Наскрізний сценарій** (розділ `scenario` у [checks.yaml](checks.yaml), перевірка – `check_lab5.py`, «Спільний»):
  бронювання авто у Web → розблокування (довга операція) → `active` і сповіщення `car.unlocked` наживо → DPC отримує
  команду старту з `command_id = rental_id` → `done`, `zone_cars.rented + 1` → завершення у Web з сумою в копійках →
  DPC звільняє авто зони (`rented − 1`), `invariant_ok`. Інваріант зони DPC з ЛР5: `rented` = кількість незавершених
  ефектів старту ([009_dpc_rental_end.sql](migrations/009_dpc_rental_end.sql)).

У розділі 6 результати зіставлено окремо з пунктами Web і DPC.

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `compose.yaml`, `.env.example` | запуск усієї системи однією командою |
| `migrations/` | спільна схема (`001` – Web, `002` – DPC, `003` – ключі ідемпотентності Web, `004` – користувачі з паролями й сесії Web, `005` – рішення приймача й ключі ідемпотентності DPC, `006` – операції, outbox, позначки обробника й сповіщення Web, `007` – запуски звіту DPC, `008` – квитки WebSocket, позиції стрічки сповіщень і тема outbox Web, `009` – завершення ефекту старту DPC, `010` – вікна, мікропакети й хід потокової задачі DPC, `011` – розширення схеми для страхування Web, `012` – роль,
покоління, команди блокування й історія DPC, `013` – скорочення схеми страхування Web) і демодані `900_seed.sql`,
`901_seed_auth.sql`, `902_seed_lab6.sql` |
| `web/server/app/` | сервер Web; код проєкту – `rentals.py`, `idempotency.py`, `cars.py`, `users.py`, `browser.py`, `operations.py`, `events.py`, `publisher.py`, `worker.py`, `notifications.py`, `gateway.py`, `dpc_bridge.py`, з ЛР6 – `flags.py`,
`backfill_insurance.py`, `serve.py`, `lifecycle.py` ([web/README.md](web/README.md)) |
| `web/docs/client-v1.json`, `web/docs/events/` | ЛР6: збережені запити клієнта попередньої версії (формат `check --replay`) і фікстури подій `rental.finished` v1, v2 |
| `docs/adr/` | ЛР6: записи архітектурних рішень (Web Д6.1, DPC Д6.3) |
| `web/tools/external-sim/` | симулятор зовнішньої системи з комплекту курсу (налаштовується змінними `SIM_*` у `compose.yaml`) |
| `web/openapi.yaml`, `web/client/` | контракт і клієнт Web (`notifications.js` – стрічка сповіщень, ЛР5) |
| `dpc/api/app/` | сервіс DPC; код проєкту – `rental_starts.py`, `ray_tasks.py`, `effects.py`, `compute.py`, `integral.py`, `reports.py`, `panel.py`, з ЛР6 – `coordination.py` ([dpc/README.md](dpc/README.md)) |
| `dpc/coordinator/` | ЛР6: координатор ролі `car-lock` (`main.py`) і клієнт etcd комплекту (`etcd.py`) |
| `dpc/spark/jobs/report.py` | задача Spark пакетного звіту (варіанти з'єднання й усунення перекосу) |
| `dpc/spark/jobs/stream.py` | потокова задача ЛР5: `telemetry` → ковзні вікна → `panel_window` |
| `dpc/tools/generator/telemetry_c08.py` | генератор подій `telemetry` і сценаріїв `normal`, `late`, `duplicates`, `boundary` |
| `dpc/tools/generator/spec.c08.json`, `columns.c08.py` | опис історії оренд і довідника зон для генератора комплекту |
| `dpc/openapi.yaml`, `dpc/client/` | контракт і клієнт DPC |
| `experiments/` | сценарії перевірки й дослідів |
| `results/` | збережені результати дослідів |
| `checks.yaml`, `redocly.yaml`, `.redocly.lint-ignore.yaml` | налаштування засобу check і лінтера контрактів |

Каталоги `web/` і `dpc/` починаються з комплектів курсів (MIT); готові модулі каркаса перелічено в їхніх README.

## 5. Збирання й запуск

**Вимоги до середовища.**

| Що | Вимога |
|---|---|
| Docker | Docker Engine 24+ або Docker Desktop 4.x (Windows – бекенд WSL 2), Compose v2.20+ (`docker compose`) |
| Пам'ять і ядра для Docker | від 8 ГБ і 4 ядер (дослід прискорення ЛР2 DPC – 4 процеси; вузли Ray ЛР3 – ~1,5 ГБ; Kafka ~1 ГБ; Spark ЛР4: майстер, 2 вузли по 2 ГБ, координатор задачі) |
| Диск | ~1 ГБ для образів даних; великий набір ЛР4 (10^7 рядків) – ще ~200 МБ у томі `data` |
| Вільні порти | 2379 (etcd), 8080 (nginx), 8001, 8002 (app-a, app-b), 8091, 8092 (шлюзи WebSocket), 4041 (потокова задача), 8000 (api), 8265 (панель Ray), 5432 (PostgreSQL), 8081, 8082, 8083 (клієнти й сторонній сайт О3.3), 9094 (Kafka), 8085 (Kafka UI), 8090 (симулятор), 8280, 4040, 18080 (Spark) |
| Сценарії й клієнти | [uv](https://docs.astral.sh/uv/) (сам завантажує потрібний Python); Node.js 20+ – лише для сценарію повторів клієнта О2.4 (без нього – SKIP) |

Усі команди виконуються з кореня репозиторію.

```sh
docker compose build                # образи carsharing-web, carsharing-dpc-api, carsharing-dpc-spark, external-sim
docker compose up -d                # postgres, migrate, app-a, app-b, nginx, broker, publisher, worker, external-sim,
                                    # ray-head, ray-worker, api, spark-master, spark-worker-1/2, spark-runner, spark-history, datagen
docker compose ps
curl -i http://localhost:8080/health
curl -i http://localhost:8000/health
uv run experiments/check_lab6.py    # сценарії перевірки всіх виконаних пунктів (ЛР1–ЛР6); --only-lab6 – лише ЛР6
docker compose run --rm datagen-big # великий набір ЛР4 DPC для дослідів О4.4, О4.5 (10^7 рядків, ~15 с)
# ЛР5 DPC: базовий набір у тему telemetry (сервіс stream уже читає її, панель – GET /v1/panel)
uv run dpc/tools/generator/telemetry_c08.py --scenario normal --out data/telemetry/normal.jsonl
uv run dpc/tools/jsonl_to_kafka.py data/telemetry/normal.jsonl telemetry --key car_id --bootstrap localhost:9094 --pace-ms 5
uv run experiments/dpc_stream.py all  # досліди ЛР5 DPC (окремі запуски задачі з власними темами, ~12 хв)
```

**Міграції.** SQL-файли `migrations/NNN_*.sql` застосовує сервіс `migrate` під час `docker compose up`, по черзі й кожен
один раз (список: `docker compose run --rm migrate sh /migrate/migrate.sh --list`). `docker compose down -v` видаляє
базу; наступний запуск створить її заново з демоданими.

**Параметри з типовими значеннями** (змінюються в `.env`, приклад – [.env.example](.env.example)):

| Параметр | Типово | Що задає |
|---|---|---|
| `NGINX_PORT`, `APP_A_PORT`, `APP_B_PORT`, `API_PORT`, `POSTGRES_PORT` | 8080, 8001, 8002, 8000, 5432 | порти на хості |
| `HOLD_MINUTES` | 15 | тривалість бронювання (Web) |
| `SESSION_TTL_MIN` | 60 | строк дії сесії, хв (Web ЛР3) |
| `LOGIN_MAX_FAILURES`, `LOGIN_WINDOW_MIN` | 5, 15 | невдалих спроб входу на логін за вікно, хв; далі `429` (Web Д3.3) |
| `WEB_CLIENT_ORIGIN` | `http://localhost:8081,http://127.0.0.1:8081` | дозволені походження клієнта Web: CORS і перевірка Origin |
| `IDEMPOTENCY_TTL_H`, `IDEMPOTENCY_CLEANUP_S` | 24, 60 | строк дії ключа ідемпотентності, год; період прибирання прострочених ключів порціями по 500, с (Web) |
| `API_TOKEN` | `dev-token` | токен API DPC |
| `QUEUE_CAPACITY`, `WORKERS` | 50, 4 | місткість черги й кількість обробників (DPC) |
| `RESOURCE_MODE` | `locked` | `unprotected` – режим без синхронізації для досліду О1.4, лише на зоні `test-unprotected` і з `EXECUTION=local` |
| `EXECUTION` | `ray` | `ray` – команди старту виконують задачі Ray (ЛР3); `local` – пул обробників ЛР1 |
| `IN_FLIGHT_LIMIT`, `RAY_MAX_RETRIES` | 8, 3 | межа незавершених задач Ray; повтори задачі після загибелі виконавця |
| `LICENSE_CHECK_MS` | `300-900` | тривалість повільного виклику, мс |
| `COMPUTE_TOLERANCE` | `1e-6` | допустима відносна похибка розрахунку ЛР2 (DPC) |
| `COMPUTE_POOL` | `fresh` | пул процесів розрахунку: `fresh` – новий на кожен запит (запуск входить у час), `warm` – один на весь час роботи |
| `SIM_DELAY_MS`, `SIM_REJECT_SHARE`, `SIM_ERROR_SHARE`, `SIM_SEED` | `2000-8000`, 0.1, 0.05, порожньо | симулятор «сервіс авто» (Web ЛР4): затримка, частка відмов «посвідчення не підтверджено», частка `503`, відтворюваність |
| `EXTERNAL_TIMEOUT_S`, `OPERATION_RETRY_AFTER_S` | 12, 2 | тайм-аут звернення обробника до симулятора, с; `Retry-After` операції, с (Web ЛР4) |
| `BIG_ROWS` | 10000000 | рядків великого набору `datagen-big` (DPC О4.1) |
| `WS_TICKET_TTL_S`, `HEARTBEAT_S` | 30, 20 | строк дії квитка WebSocket, с; період ping шлюзу і час очікування pong, с (Web ЛР5) |
| `GATEWAY_A_PORT`, `GATEWAY_B_PORT` | 8091, 8092 | прямі порти шлюзів (дослід двох шлюзів) |
| `TELEMETRY_TOPIC`, `STREAM_RUN`, `WATERMARK_MINUTES`, `WINDOW_MINUTES`, `SLIDE_MINUTES`, `DEDUP` | `telemetry`, `main`, 5, 15, 1, `on` | потокова задача DPC ЛР5: тема, ім'я запуску (ключ у `panel_window`), допустиме запізнення, вікно й крок, усунення дублів |
| `MAX_OFFSETS_PER_TRIGGER`, `TRIGGER_S` | 500, 2 | подій на мікропакет і період тригера потокової задачі |
| `MIGRATE_TO` | порожньо | ЛР6 Web: `012` – migrate зупиняється перед скороченням схеми `013` (поки працює попередня версія) |
| `DRAIN_DELAY_S`, `GRACEFUL_TIMEOUT_S`, `GATEWAY_DRAIN_S` | 2, 20, 5 | ЛР6 Web О6.3: після `SIGTERM` – стільки секунд `/ready = 503` до закриття сокета; найдовше очікування розпочатих запитів; за скільки секунд шлюз закриває з'єднання кодом 1012 |
| `LEASE_TTL_S`, `LOCK_DELAY_MS`, `FENCING` | 5, 500, `on` | ЛР6 DPC: TTL оренди ролі, с; тривалість «команди авто» координатора, мс; `off` – ресурс не перевіряє покоління (лише дослід О6.3 на тестовій зоні `fence-test`) |

**Поступове оновлення (Web ЛР6).** Перед оновленням зберегти образ попередньої версії, щоб до нього можна було
повернутися, а потім замінювати екземпляри по одному (наступний – лише коли попередній відповів `GET /ready`):

```sh
docker tag carsharing-web:dev carsharing-web:lab5           # образ попередньої версії (до git pull)
echo MIGRATE_TO=012 >> .env && docker compose run --rm migrate   # розширення 011 (і роль DPC 012), без скорочення
sh web/tools/rolling-update.sh app-a app-b worker publisher gateway-a gateway-b
docker compose exec app-a python -m app.backfill_insurance  # заповнення порціями; 0 рядків із NULL
docker compose exec app-a python -m app.flags on rental-insurance
sed -i '/MIGRATE_TO/d' .env && docker compose run --rm migrate  # скорочення 013 і демодані 902 – коли попередньої версії вже немає
APP_TAG=lab5 docker compose up -d --no-deps app-b           # повернення попередньої версії (лише до межі, розділ 6)
```

**Клієнти** (поза Compose, кожен в окремому терміналі). Генераторів даних ЛР1 не потребує: демодані входять у міграцію
`900_seed.sql` і збігаються з прикладами `openapi.yaml`.

```sh
uv run python -m http.server 8081 --bind 127.0.0.1 --directory web/client   # http://localhost:8081
uv run python -m http.server 8083 --bind 127.0.0.1 --directory dpc/client   # http://localhost:8083
uv run python -m http.server 8082 --bind 127.0.0.1 --directory web/tools/evil-origin   # сторонній сайт (О3.3)
```

Клієнт Web відкривайте як `http://localhost:8081`: адресу API він бере з того самого хоста (`localhost:8080`), тож
cookie сесії `SameSite=Lax` надсилається. Облікові записи з демоданих: Web – логін / пароль `driver1` / `driver1-pass`,
`driver2` / `driver2-pass` (водії), `operator` / `operator-pass` (оператор); DPC – токен `dev-token`.

## 6. Лабораторні роботи

### Web · ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1 Ядро. Модель області | розд. 2 цього README | сутності, стани з діаграмою, інваріанти, числові параметри як навчальні припущення |
| О1.2 Ядро. Схема БД | [migrations/001_carsharing_core.sql](migrations/001_carsharing_core.sql) | PK/FK, `NOT NULL`, `CHECK` станів і величин, `UNIQUE` номера, частковий `UNIQUE` для інваріанта 1; гроші – цілі копійки + `currency`; час – `timestamptz` |
| О1.3 Ядро. Контракт API | [web/openapi.yaml](web/openapi.yaml) | OpenAPI 3.1, приклади запитів (`normal`, `scarce`, `missing`, `in-service`) і відповідей, помилки – Problem Details. Кожна відповідь має свій код у контракті: `403` для змінювальних запитів зі стороннього сайту, `400` для If-Match не у форматі ETag, `422` для тіла не за схемою (`"7"` чи `true` замість цілого, `null` замість об'єкта) і недопустимих символів у параметрах; `zone` – за шаблоном `^[a-z0-9-]{1,64}$`. Перевірено schemathesis (`st run web/openapi.yaml`): без `5xx` і незадокументованих кодів. `npx @redocly/cli@1.34.5 lint web/openapi.yaml` – без помилок і попереджень |
| О1.4 Ядро. Головна операція | [web/server/app/rentals.py](web/server/app/rentals.py) | одна транзакція, `201` + `Location` після фіксації; 400/401/404/409/422; id – рядки. Дослід «Двоє на одне авто» в розділі 7: один `201` і дев'ять `409` |
| О1.6 Система, /health, журнал | `compose.yaml`, [nginx.conf](web/configs/nginx/nginx.conf), каркас `middleware.py` | одна команда запускає nginx, app-a, app-b, postgres; `/health` без бази; кожна відповідь має `X-Request-ID`; рядок журналу JSON: `time`, `instance`, `route` (шаблон), `status`, `duration_ms`. `check_lab1.py`: `/health` через nginx відповідають обидва екземпляри |
| О1.7 Ядро. Клієнт | [web/client/](web/client/index.html) | зона → вільні авто → бронювання → картка результату або Problem Details (`status`, `title`, `detail`, `errors`); невідомі поля відповіді не заважають. Знімок – [results/web-client-lr1.png](results/web-client-lr1.png) |

### Web · ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1 Ядро. Інваріант за одночасних запитів | [rentals.py](web/server/app/rentals.py) `create_rental`: `SELECT … FOR UPDATE` рядка `car` + частковий `UNIQUE` | дослід «Двоє на одне авто через обидва екземпляри» (розд. 7): 5 раундів × 20 запитів на app-a і app-b – щоразу один `201`, 19 `409`, у базі одна незавершена оренда |
| О2.2 Ядро. Механізм ідемпотентності | [idempotency.py](web/server/app/idempotency.py), [003_web_idempotency.sql](migrations/003_web_idempotency.sql) | `check_lab2.py`: без ключа – `400`; повтор (і через інший екземпляр) – той самий `201`, id і `Location`; інше тіло – `422`; ключ обробляється – `409` з `Retry-After`; 10 одночасних запитів з одним ключем – одна оренда; прострочений ключ знову вільний |
| О2.3 Повтор після втраченої відповіді | `fault("after_commit_before_response")` в `idempotency.run` після `COMMIT` | дослід «Втрачена відповідь» (розд. 7): app-a гине після фіксації, повтор через app-b – збережений `201`, оренда одна |
| О2.4 Повторні спроби в клієнті | [web/client/api.js](web/client/api.js) `mutate` | той самий ключ у всіх спробах; пауза `random(0, min(4 с, 0.4 с·2^(k−1)))`, не менша за `Retry-After`; до 5 спроб і 15 с очікування; далі – «Результат невідомий». `node experiments/web_client_retry.mjs` – 10 перевірок. Знімок: [results/web-client-lr2.png](results/web-client-lr2.png) (перша спроба – `503`, друга – `201`) |
| Д2.4 Умовна зміна | `extend_rental`: `PATCH /v1/rentals/{id}` | `UPDATE … WHERE version = :if_match` – перевірка й запис однією інструкцією. `check_lab2.py`: без `If-Match` – `428`, застарілий ETag – `412`, актуальний – `200` і новий ETag, зміна стану – `422` |
| Д2.5 Повторне скасування | `cancel_rental`: `POST /v1/rentals/{id}/cancel` | `UPDATE … WHERE status = 'held'`; повтор повертає той самий `cancelled` без зміни версії. `check_lab2.py`: після скасування авто бронює інший водій, повторне скасування першої оренди не чіпає нову |

**Чому блокування рядка.** Інваріант стосується одного рядка – автомобіля, тож `SELECT … FOR UPDATE` на `car`
серіалізує саме конкурентів за це авто й не заважає бронюванням інших. Усередині блокування можна перевірити кілька
умов (обслуговування, прострочене `held`) і дати точну причину `409`. Умовний запис однією інструкцією тут незручний,
бо оренда – новий рядок в іншій таблиці; `SERIALIZABLE` потребує циклу повторів після помилок серіалізації.
Частковий унікальний індекс `rental_one_open_per_car` – другий рубіж: якщо хтось оминув блокування, вставка дасть `409`.

**Ідемпотентність – як працює.** Область ключа – (користувач, операція, ключ). Відбиток – sha256 канонічного JSON тіла
(ключі впорядковано), тому порядок полів і пробіли його не змінюють. Перший крок транзакції –
`pg_try_advisory_xact_lock` на хеш ключа: якщо ключ зараз обробляє інша транзакція (будь-який екземпляр) – одразу
`409 idempotency-key-in-progress`. Далі `INSERT … ON CONFLICT DO NOTHING`: вставилося – ключ новий, виконуємо
бронювання в точці збереження й записуємо відповідь (і успіх, і предметну відмову `404`/`409`) у той самий рядок;
не вставилося – ключ уже використано, порівнюємо відбиток. Окремої перевірки «чи є ключ» перед вставкою немає.
Відповідь надсилається лише після `COMMIT`. Прострочені ключі видаляє фонове завдання кожного екземпляра порціями
(`DELETE … WHERE ctid IN (SELECT … LIMIT 500 FOR UPDATE SKIP LOCKED)`).

### Web · ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1 Ядро. Вхід | [users.py](web/server/app/users.py), [004_web_auth.sql](migrations/004_web_auth.sql), [901_seed_auth.sql](migrations/901_seed_auth.sql) | сесія в cookie `session` (HttpOnly, SameSite=Lax, 60 хв); у базі – лише sha256 токена; пароль – scrypt із сіллю. `POST /v1/auth/login`, `POST /v1/auth/logout`, `GET /v1/me`. `check_lab3.py`: вхід через app-a діє на app-b; вихід через app-b – старий cookie дає `401`; прострочена сесія – `401`; `X-User-Id` – `401`; невідомий логін і хибний пароль – однаковий `401` |
| О3.2 Ядро. Доступ до об'єктів і функція персоналу | `rentals.py` (`WHERE id = … AND user_id = …`), `GET /v1/rentals`; [cars.py](web/server/app/cars.py) `POST /v1/cars/{id}/service` + `staff_user` | власник – умова самого SQL-запиту в кожному маршруті й у списку. `check_lab3.py`: чужа оренда – `404` з тим самим `type`, що й відсутня; чужого рядка немає в «моїх орендах»; скасування чужої – `404`; зміна `user_id`, `status`, `version` – `422`; функція персоналу водієм – `403`, оператором – `200`; авто в незавершеній оренді – `409` |
| О3.3 Захист браузерних запитів | [browser.py](web/server/app/browser.py), CORS у `main.py` | CORS лише для `WEB_CLIENT_ORIGIN` з `allow_credentials`, без `*` і без віддзеркалення; `OPTIONS` обробляє `CORSMiddleware`. Змінювальний запит з чужим `Origin` або з `Sec-Fetch-Site: cross-site/same-site` без `Origin` – `403` до виконання дії. `check_lab3.py`: оренда не з'являється; той самий запит з `Origin` клієнта – `201`. Сторінка [web/tools/evil-origin](web/tools/evil-origin/index.html) – [results/web-lr3-evil-origin.png](results/web-lr3-evil-origin.png) |
| О3.4 Сценарії в клієнті | [web/client/](web/client/index.html), [api.js](web/client/api.js) | вхід і вихід, «Мої оренди», відкриття чужої оренди за id – `404` ([results/web-lr3-foreign-404.png](results/web-lr3-foreign-404.png)), функція персоналу водієм – `403` ([results/web-client-lr3.png](results/web-client-lr3.png)), посилання на сторонній сайт |
| Д3.3 Обмеження спроб входу | `login` у `users.py`, таблиця `login_failure` | не більше 5 невдалих спроб на логін за 15 хв, далі `429` з `Retry-After`; лічильник у базі – спільний для app-a і app-b; спроби одного логіна впорядковує `pg_advisory_xact_lock`. `check_lab3.py`: 5 × `401` через обидва екземпляри, 6-та – `429`, правильний пароль у вікні – теж `429`, інший логін працює |

**Де живе «токен» (О3.3).** Токен сесії – лише в cookie з `HttpOnly`: JavaScript клієнта (і чужий скрипт при XSS) його
не бачить, у `localStorage` нічого не зберігається, браузер додає cookie сам (`credentials: "include"`). Тому CORS
тут не захист від підробки запиту: чужа сторінка `http://localhost:8082` – той самий «сайт», що й клієнт `:8081`
(порт не враховується), і `SameSite=Lax` не завадить браузеру надіслати cookie. CORS лише не дасть їй прочитати
відповідь. Захищає перевірка `Origin` / `Sec-Fetch-Site` на сервері до виконання дії.

### Web · ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1 Ядро. Асинхронна операція | [operations.py](web/server/app/operations.py), [006_web_operations.sql](migrations/006_web_operations.sql) (таблиці `operation`, `outbox`, `processed_message`, `notification`) | `POST /v1/rentals/{id}/unlocks` → `202`, `Location: /v1/operations/{op}`, `Retry-After: 2` за < 1.5 с, не чекаючи сервісу авто; повтор із тим самим ключем (і через інший екземпляр) – та сама операція; друга операція тієї самої оренди – `409`; `GET /v1/operations/{op}` – лише власнику (чужа – `404`), стан, версія, результат або причина. `check_lab4.py`, розділ «Web ЛР4» |
| О4.2 Ядро. Таблиця вихідних подій і публікатор | [events.py](web/server/app/events.py) `add` – у транзакції предметної зміни; [publisher.py](web/server/app/publisher.py) | події `rental.created`, `unlock.requested`, `rental.started`, `rental.finished` пишуться в `outbox` тим самим з'єднанням; публікатор: порція `FOR UPDATE SKIP LOCKED` → `send` з `acks=all` → `published_at` → `COMMIT`. Подія: стабільний `id` (UUID із рядка), `type`, `entityid`, `entityversion`, `time`; ключ повідомлення – id оренди. `check_lab4.py`: у темі по одному повідомленню на подію з тим самим id, ключ = id оренди |
| О4.3 Ядро. Обробник події | [worker.py](web/server/app/worker.py) | ключ постачальника = id операції, тайм-аут 12 с; позначка `(обробник, подія)`, стан операції, оренда, подія `rental.started` і сповіщення – одна транзакція; зміщення – після `COMMIT`. Три результати: `accepted` → `succeeded`; «посвідчення не підтверджено» → `failed` з причиною, ефекту немає; `503`/тайм-аут → повтор з паузою, операція `running`. `check_lab4.py`: повторне повідомлення з тим самим id – пропущено; симулятор недоступний 6 с – `running`, ≥ 2 звернень, потім кінцевий стан і ≤ 1 ефект |
| О4.4 Відновлення після керованих відмов | `fault("publisher_before_send")`, `fault("after_external_before_commit")` | дослід «Відмови довгої операції» (розд. 7): 3 з 3 і 14 з 14 – подію опубліковано й оброблено, ефект один (13 `succeeded`) або жодного (1 `failed`), одне сповіщення, повторне звернення отримало збережений результат |
| О4.5 Клієнт асинхронної операції | [web/client/api.js](web/client/api.js) `startUnlock`, `pollOperation`; кнопки «Розблокувати», «Завершити» в [index.html](web/client/index.html) | запуск із ключем і повторами О2.4, опитування з паузою `Retry-After`, кінцевий результат або причина, межа очікування 120 с. `node experiments/web_client_poll.mjs` – 7 перевірок. Знімки: [опитування](results/web-client-lr4-polling.png), [результат](results/web-client-lr4.png) |
| Д4.1 Формат подій CloudEvents 1.0 | `events.cloudevent`, перевірка `events.parse` в обробнику | структурований режим, `content-type: application/cloudevents+json`; атрибути `specversion`, `id`, `source`, `type`, `subject`, `time`, `datacontenttype`, `data` і розширення `entitytype`, `entityid`, `entityversion`. `check_lab4.py`: повідомлення в Kafka має всі атрибути |

**Чому подія в таблиці, а не одразу в брокері.** Запит, що надсилає подію в Kafka сам, може зафіксувати оренду й
загинути до надсилання (подія втрачена) або надіслати й не зафіксувати (подія про те, чого немає). Рядок `outbox`
пишеться в тій самій транзакції, тож подія існує тоді й лише тоді, коли існує зміна. Публікатор дає «щонайменше
один раз»: загибель після підтвердження брокера, але до `COMMIT` повторить надсилання з тим самим `id` – тому
обробник веде позначки `(обробник, id події)` у транзакції свого ефекту, а сповіщення ще й мають `UNIQUE (type,
source_event)`. Зовнішню дію транзакція не охоплює: її захищає ключ постачальника – id операції; повтор звернення
отримує збережений результат симулятора.

**Що бачить користувач.** Поки операція `pending`/`running`, бронювання не спливає й не скасовується (`409
unlock-in-progress`). `failed` лишає оренду `held` до кінця строку – можна скасувати. Тимчасова недоступність сервісу
авто не перетворюється на відмову: обробник повторює звернення з тим самим ключем, доки не отримає остаточну відповідь
(без Д4.4 карантину немає, тож несумісне повідомлення лише записується в журнал і пропускається).

### Web · ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1 Ядро. Авторизоване підключення | [notifications.py](web/server/app/notifications.py) `POST /v1/ws-tickets`, [gateway.py](web/server/app/gateway.py) `_accept_ticket`, [008_web_notifications.sql](migrations/008_web_notifications.sql) (`ws_ticket`); вихід – [users.py](web/server/app/users.py) `logout` | квиток – 32 випадкові байти, у базі лише sha256, строк 30 с, прив'язка до сесії. Шлюз до `accept()` перевіряє Origin (лише `CLIENT_ORIGIN`) і атомарно позначає квиток використаним (`UPDATE … WHERE used_at IS NULL AND expires_at - 2 с > clock_timestamp()` і сесія чинна; запас `WS_TICKET_MARGIN_S` = 2 с, щоб квиток, старший за 30 с за годинником клієнта, не пройшов через затримку мережі); користувача бере з квитка. `check_lab5.py`: повторний, прострочений (31 с), без квитка й з чужим Origin – відмова; driver1 не отримує сповіщень driver2; вихід закриває з'єднання цієї сесії кодом 1008 за 0.2 с, інша сесія того самого водія лишається відкритою |
| О5.2 Ядро. Доставка через два шлюзи | `gateway-a`, `gateway-b` у `compose.yaml`; `gateway.on_message`; `notifications.notify` (позиція, сповіщення, outbox у транзакції обробника); `outbox.topic` | кожен шлюз читає всю тему `notifications` своєю групою й надсилає лише з'єднанням адресата. Дослід «Два шлюзи» (розд. 7): два клієнти одного водія на gateway-a і gateway-b отримали кожне справжнє `car.unlocked` обробника наживо; той самий запис Kafka, надісланий удруге, обидва шлюзи доставили, а клієнти не застосували (`duplicates = 1`) |
| О5.3 Стрічка сповіщень і відновлення | `GET /v1/me/notifications?after=`, `GET /v1/me/notifications/head`; `notification_feed` (позиції); клієнт [notifications.js](web/client/notifications.js), сценарний клієнт [ws_feed.py](experiments/ws_feed.py) | позиції 1..N без пропусків (видає рядок стрічки під блокуванням, тому пізніше зафіксований запис не може отримати меншу позицію). `check_lab5.py`: сповіщення, створене між підпискою й читанням межі, застосовано рівно один раз; gateway-a зупинено (`SIGTERM`), 3 сповіщення створено без шлюзу – після повторного підключення клієнт дочитав саме їх з історії, далі живі знову надходять |
| О5.4 Клієнт сповіщень | [web/client/notifications.js](web/client/notifications.js), блок «Сповіщення наживо» в [index.html](web/client/index.html) | після входу – квиток і підключення, таблиця сповіщень з позначкою «наживо» / «історія», кнопка «Розірвати з'єднання»; повторне підключення з паузою, що зростає; 1008 – без повторів. Знімок після зупинки обох шлюзів і відновлення – [results/web-client-lr5.png](results/web-client-lr5.png) |
| Д5.5 Контроль з'єднання | uvicorn `--ws-ping-interval 20 --ws-ping-timeout 20`; [nginx.conf](web/configs/nginx/nginx.conf) `location = /v1/ws` | ping кожні 20 с < `proxy_read_timeout 60s`; `check_lab5.py`: сирий TCP-клієнт без відповіді на ping закрито шлюзом за 40.6 с (ping 20 с + очікування pong 20 с) |

**Сесія й з'єднання.** Кожне з'єднання шлюзу пам'ятає користувача й sha256 сесії, з якої виданий квиток. Видалення
сесії (вихід) і сигнал `session.revoked` у тему `notifications` фіксуються однією транзакцією; кожен шлюз закриває
з'єднання цієї сесії кодом 1008. Запасний шлях – раз на 15 с шлюз перевіряє в базі, чи сесії його з'єднань ще чинні
(так само закриваються з'єднання сесії, строк якої минув). Спільна сесія в базі не дає доступу до сокета іншого
шлюзу: доставку дає лише тема.

**Налаштування nginx (Д5.5).** `location = /v1/ws` (точний збіг, щоб `POST /v1/ws-tickets` ішов до app-a/app-b),
`proxy_http_version 1.1`, `proxy_set_header Upgrade $http_upgrade`, `Connection $connection_upgrade` (`map`: upgrade або
close), `proxy_read_timeout 60s`, `proxy_send_timeout 60s`, `upstream gateways { least_conn; … }`. Ping шлюзу кожні 20 с
не дає тиші понад 60 с, тож проксі не розриває простоюче з'єднання.

**Запис у сокет – не доказ отримання.** Повідомлення в черзі з'єднання губиться, якщо шлюз зупиняється; тому
гарантію «нічого не пропущено» дає стрічка з позиціями, а не доставка наживо.

### Web · ЛР6. Зміна системи та поступове оновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1 Ядро. Запланована зміна та повернення попередньої версії | [011_web_insurance_expand.sql](migrations/011_web_insurance_expand.sql), [013_web_insurance_contract.sql](migrations/013_web_insurance_contract.sql), [rentals.py](web/server/app/rentals.py), [backfill_insurance.py](web/server/app/backfill_insurance.py), [flags.py](web/server/app/flags.py) | розширення без `NOT NULL`/`DEFAULT` → перехідний режим (`insured IS NULL` від версії N читається як «без страхування») → заповнення порціями по 500 (`FOR UPDATE SKIP LOCKED`, короткі транзакції) → прапорець `rental-insurance` (`flags on` відмовляє, поки є `NULL`) → скорочення `013`, яке саме падає, якщо `NULL` лишились. Межа повернення й стан даних – нижче. `web_rollback.py`: етапи A–E, усі PASS |
| О6.2 Сумісність | [web/docs/client-v1.json](web/docs/client-v1.json), [events.py](web/server/app/events.py) `schema_version`, [worker.py](web/server/app/worker.py) `process_finished` | `web_compat.py`: 8 збережених запитів клієнта 1.0 (список, бронювання, повтор із тим самим ключем, читання, `If-Match`, мої оренди, скасування двічі) до нової версії – 8 PASS; фікстура `rental.finished` v1 (без `dataschema`) і v2 – обидві оброблені новим обробником, повтор v1 – одне сповіщення; клієнт 2.0 → сервер N – `422`. Таблиця сумісності – нижче |
| О6.3 Ядро. Готовність і коректне завершення | [serve.py](web/server/app/serve.py), [lifecycle.py](web/server/app/lifecycle.py), [middleware.py](web/server/app/middleware.py), [gateway.py](web/server/app/gateway.py) `drain`, [broker.py](web/server/app/broker.py) `consume(stop)` | `SIGTERM` → `/ready = 503`, відповіді з `Connection: close` → через `DRAIN_DELAY_S` закрито слухаючий сокет (нове з'єднання – відмова, nginx віддає запит іншому екземпляру, бо його ще не надсилали) → розпочаті запити завершуються (≤ 20 с) → зупинка фонових завдань. Шлюз: нові WebSocket – 1012 до `accept`, наявні закриваються кодом 1012 рівномірно за 5 с. Обробник: нових подій не бере, поточну доводить до `COMMIT` і лише тоді підтверджує зміщення. `web_graceful.py`: запит, що чекав на блокування, завершився `201` через 0,4 с після закриття сокета; 20 з 20 запитів через nginx – `200` |
| О6.4 Поступове оновлення під навантаженням | [web/tools/rolling-update.sh](web/tools/rolling-update.sh), [web_rolling_update.py](experiments/web_rolling_update.py) | спочатку сумісність (О6.2), потім заміна `app-a` → `app-b` → `gateway-a` → `gateway-b` під навантаженням 8 віртуальних користувачів: версія ЛР5 → ЛР6 – 18 778 запитів, **0 технічних помилок** (межа 0,5 %), 997 очікуваних `409`; ЛР6 → ЛР6 – 23 482 запити, 0 помилок. Клієнт сповіщень після 1012 підключився до іншого шлюзу й дочитав стрічку: 71 і 91 сповіщення, пропущених 0 |
| Д6.1 Запис архітектурного рішення | [docs/adr/0001-web-rental-insurance.md](docs/adr/0001-web-rental-insurance.md) | варіанти (одним кроком, окрема таблиця, поетапно), рішення, наслідки для порядку оновлення й межі повернення |

**Межа повернення попередньої версії (О6.1).** Кроки й чи можна після них запустити версію ЛР5:

| Крок | Повернення до ЛР5 | Що потрібно і стан даних після повернення |
|---|---|---|
| 1. Міграція `011` | так | нічого: версія ЛР5 нових стовпців не читає; вони лишаються порожніми |
| 2. Сервери й обробник ЛР6 | так | `APP_TAG=lab5 docker compose up -d --no-deps app-a app-b worker`; рядки ЛР6 мають `insured = false` – версії ЛР5 вони не заважають, нові рядки ЛР5 знову мають `NULL` (потім – повторне заповнення) |
| 3. Заповнення порціями | так | те саме; `NULL` → `false`/`0` змінює лише нові стовпці, суми оренд не змінюються |
| 4. Прапорець увімкнено | **лише після** `flags off` і завершення всіх оренд зі страхуванням | інакше версія ЛР5 завершить таку оренду без страхування: дослід D – `insurance_minor = NULL`, сума менша на хвилини × ціну. Виправити це пізніше нічим – нарахування вже зроблено. `flags off` друкує кількість таких оренд |
| 5. Скорочення `013` | **ні** – незворотний крок | `CHECK` не дає версії ЛР5 завершити оренду (дослід E: `500` від ЛР5, `200` від ЛР6). Видалити нові стовпці «для відкату» означало б знищити дані про страхування – це не повернення |

**Таблиця сумісності (О6.2).** N – ЛР5, N+1 – ЛР6.

| Клієнт \ сервер | N | N+1 |
|---|---|---|
| N (без `insurance`) | так | так: поле необов'язкове, нові поля відповіді (`insured`, `insurance_price_min_minor`, `amount.insurance_minor`) старий клієнт пропускає; ключ, збережений сервером N, на N+1 дає той самий відбиток. Тест – `web_compat.py` (повтор `client-v1.json`) |
| N+1 (`insurance: true`) | ні: `422` (невідоме поле) – тест `web_compat.py --old-url`; без вибору страхування – так | так |

| Подія \ обробник | N | N+1 |
|---|---|---|
| `rental.finished` v1 (без `dataschema`) | так (обробник N цю подію лише пропускає; `dpc-bridge` читає `rental_id`) | так: без страхування, `insurance_minor = 0`. Тест – фікстура `web/docs/events/rental.finished.v1.json` |
| `rental.finished` v2 (`…:v2`, `insured`, `insurance_minor`) | так для `dpc-bridge` (нові поля пропускає), для обробника – «–»: v2 видає лише N+1, а обробник оновлюється разом із серверами | так |

Висновки: спочатку `011`, потім усі сервери й обробник, потім клієнт (клієнт 2.0 показує вибір лише коли
`GET /v1/insurance` каже `available`), потім прапорець; розбір v1 не видаляється, доки такі події можуть бути в темі. Клієнт 2.0 зі страхуванням – [results/web-client-lr6.png](results/web-client-lr6.png).

### DPC · ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О1.1 Ядро. Приймання запитів | [rental_starts.py](dpc/api/app/rental_starts.py) `accept`, [002_dpc_rental_starts.sql](migrations/002_dpc_rental_starts.sql) | `202` + `Location` до обробки; стани `queued → processing → done/rejected/failed`; `GET /v1/rental-starts/{id}`, `GET /v1/zone-cars/{id}`. Усі коди відповідей – у [dpc/openapi.yaml](dpc/openapi.yaml), зокрема `400` для неправильних параметрів; `params.parts` у розрахунку – завжди ціле. `check_lab1.py`: команда доходить до `done`, без посвідчення – `rejected` |
| О1.2 Ядро. Обмежена черга й перевантаження | `asyncio.Queue(maxsize=QUEUE_CAPACITY)` + резервування місця в `accept` | повна черга → `429` з `Retry-After: 1`, запит не записується. Обробник чекає `await queue.get()`: корутина спить на Future черги, не займаючи потік, і її будить `put`. `/health` і журнал запитів – у чистому ASGI-шарі [middleware.py](dpc/api/app/middleware.py), без `BaseHTTPMiddleware`, що на кожен запит створював окреме завдання й за тисяч `429` на секунду затримував `/health`. Дослід «Заповнена черга» в розділі 7: p95 `/health` – 26.8 мс |
| О1.3 Ядро. Пул обробників | `_worker` × `WORKERS` | рівно `WORKERS` задач asyncio; повільний виклик `asyncio.sleep` не блокує приймання: у досліді «Заповнена черга» за 30 с сервіс відповів на 13 617 POST |
| О1.4 Ядро. Захист спільного ресурсу | `_apply_locked` / `_apply_unprotected` | дослід «Останні авто зони» в розділі 7: без синхронізації – порушення у 2 з 3 запусків, з блокуванням – 0 з 3 |

### DPC · ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О2.1 Ядро. Паралельне інтегрування | [compute.py](dpc/api/app/compute.py), [integral.py](dpc/api/app/integral.py); схема – розд. 3 | `POST /v1/compute` з `a, b, n, workers, method, order` → значення, еталон, похибка, `wall_s`, `workers`. `check_lab2.py`: n = 2·10^6 для 1, 2, 4 процесів – у межах допуску 1e-6 і між собою. Клієнт: [results/dpc-client-lr2.png](results/dpc-client-lr2.png) |
| О2.2 Дослідження точності | `experiments/dpc_accuracy.py` | дослід «Точність» (розд. 7): похибка не більша за межу; err(n)/err(2n) = 4.00 для середніх прямокутників |
| О2.3 Ядро. Прискорення та причина обмеження | `experiments/dpc_speedup.py`, параметр `parts` | дослід «Прискорення» (розд. 7): S_4 = 3.64, E_4 = 0.91; гіпотеза – нерівномірне завершення частин; 16 частин на процес → S_4 = 3.76 |
| О2.4 Ядро. Спільна сума та локальні результати | `mode`: `none`, `lock`, `local` у `integral.part_shared` / `part_local` | дослід «Спільна сума» (розд. 7): `none` втрачає 25–28 % суми, `lock` і `local` – у межах допуску |
| Д2.1 Інший метод | `method`: `trapezoid`, `simpson` | дослід «Точність»: Сімпсон – порядок 4 (err(n)/err(2n) ≈ 16), при n = 256 похибка 8·10⁻⁸ проти 6·10⁻⁴ у прямокутників |
| Д2.4 Способи сумування | `summation`: `naive`, `pairwise`, `kahan` | дослід «Точність», частина 2: n = 2·10^7 – послідовне 4.0·10⁻¹⁴, попарне й Кехен 9.5·10⁻¹⁶ |

**Межа похибки й допуск.** Для середніх прямокутників |E| ≤ (b − a)h²·M₂/24, трапецій – (b − a)h²·M₂/12, Сімпсона –
(b − a)h⁴·M₄/180, де M_k = max|f^(k)| = N/τ^k (похідні спадають, максимум у t = 0). Функція картки – експонента,
тож жоден метод не інтегрує її точно, і порядок збіжності видно на ній самій. Округлення: n доданків одного знака при
послідовному сумуванні дають відносну похибку не більше (n − 1)·ε ≈ 2·10⁻⁹ для n = 2·10^7 (ε = 1.1·10⁻¹⁶), фактично ~10⁻¹⁴.
Похибка методу при n = 2·10^7 – ~10⁻¹⁵. Допуск 1e-6 (відносний) з великим запасом покриває обидві й водночас помітить
втрату навіть однієї частини (вона змінює результат на відсотки).

### DPC · ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О3.1 Ядро. Виконання задач у Ray | [ray_tasks.py](dpc/api/app/ray_tasks.py) `start_rental`, диспетчер у [rental_starts.py](dpc/api/app/rental_starts.py); `ray-head`, `ray-worker` у `compose.yaml` | `max_retries=3` – повтор після загибелі процесу виконавця. Виконавець лише перевіряє посвідчення й доставляє результат приймачу; базу не змінює. `command_id` – аргумент задачі, тож однаковий у всіх спробах. `check_lab3.py`: команду виконала задача на вузлі Ray, без посвідчення – `rejected` без ефекту |
| О3.2 Обмеження незавершених задач | `IN_FLIGHT_LIMIT` – `asyncio.Semaphore` у диспетчері | дослід «Межа задач Ray» (розд. 7): 100 команд, перевірка 2 с, межа 4 – незавершених задач завжди ≤ 4, черга 50/50, 45 × `429`, подано 4 задачі за 1 с і 11 за 5 с. Графік – [results/dpc-o3.2-in-flight.png](results/dpc-o3.2-in-flight.png) |
| О3.3 Ядро. Атомарне приймання ефекту | [effects.py](dpc/api/app/effects.py) `POST /v1/rental-start-effects`, [005_dpc_ray_effects.sql](migrations/005_dpc_ray_effects.sql) | одна транзакція: блокування рядка запиту, перевірка рішення за `command_id` (первинний ключ `rental_start_decision`), `zone_cars` під `FOR UPDATE`, рядок ефекту, рішення. `check_lab3.py`: повторна доставка – збережене рішення, `rented` не змінився; 10 одночасних доставок – одне приймання, `deliveries = 10`, ефект один |
| О3.4 Ядро. Відмова після запису ефекту | `fault("after_effect_before_ack")` у `start_rental` після відповіді приймача | дослід «Відмова виконавця Ray» (розд. 7): 3 з 3 – процес виконавця гине, Ray повторює задачу в іншому процесі, `deliveries = 2`, ефект один, `rented` +1, `invariant_ok`. Інваріант ЛР1 у режимі Ray – 3 × (5 `done`, 15 `rejected`) на 5 авто |
| Д3.3 Ідемпотентність API | `Idempotency-Key` у `accept`, таблиця `dpc_idempotency_key` | ключ записується першим у транзакції приймання. `check_lab3.py`: той самий ключ і тіло – збережена відповідь `202` з тим самим id і `Idempotent-Replayed: true`, інше тіло – `409`, 10 одночасних дублікатів – усі `202` з одним id, один рядок `rental_start` |

**Хто що змінює (О3.1).** Задача Ray – виконавець: повільний виклик і доставка `{command_id, license_ok, executor}`.
Приймач (маршрут `api`) – єдиний, хто змінює `zone_cars`. Повторна доставка того самого ефекту (повтор задачі)
впізнається за `command_id` і отримує збережене рішення. Результати задач api чекає кожен окремо, тож обробляє їх у
порядку завершення, а не подання. Після повернення результату api записує підтвердження (`acked_at`, `acked_by`).

### DPC · ЛР4. Пакетний звіт у Spark

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О4.1 Дані для дослідження продуктивності | генератор комплекту + [spec.c08.json](dpc/tools/generator/spec.c08.json), [columns.c08.py](dpc/tools/generator/columns.c08.py); сервіси `datagen`, `datagen-big` | історія оренд і довідник 40 зон у Parquet, seed 8. Невеликий набір – 200 000 рядків, 4.1 МБ, частка `airport` 0.4205; великий – 10 000 000 рядків, 200 МБ (49 файлів), частка 0.4201. Тривалість, пробіг і сума – за тарифами класів Web; блоки рядків залежать лише від seed, тож та сама команда дає той самий набір |
| О4.2 Ядро. Пакетний звіт через API | [report.py](dpc/spark/jobs/report.py), [reports.py](dpc/api/app/reports.py), [007_dpc_reports.sql](migrations/007_dpc_reports.sql) | DataFrame: `history ⋈ zones` за `zone_id`, день тижня за місцевим часом зони, `groupBy(zone_id, zone_name, dow)` – кількість, суми хвилин і копійок (`long`), середні = сума / кількість. `POST /v1/reports/main/refresh` – `202`; повторний під час роботи – `409`; `GET /v1/reports/main` – стан і результат (280 груп). `check_lab4.py`, розділ «DPC ЛР4» |
| О4.3 Ядро. Незалежний еталон | `reports.compute_reference`, `compare`; `GET /v1/reports/main/reference` | звичайний Python: Parquet порціями, довідник – словник, день тижня – `zoneinfo`, цілі суми. Звірка за ключами `(zone_id, dow)`: кількості й суми точно, середні – відносний допуск 1e-9. Рядки звіту `GET /v1/reports/main` і еталона – в тому самому полі `rows` (у `checks.yaml`: `reports.wait_field: state`, `reports.field: rows`). `check_lab4.py`: 280 = 280 груп, розбіжностей немає; на великому наборі – збіг у всіх 12 запусках досліду |
| О4.4 План виконання та перекіс даних | збережений план `_plan.txt`, метрики стадій `_stages.json`, `GET /v1/reports/main/plan`; `--skew aqe` | дослід «Перекіс у звіті» (розд. 7): у з'єднанні з перетасуванням одна задача читає 4.65 млн записів проти медіани 0.30 млн і триває 7.9 с проти 1.4 с; AQE ділить її на 5 частин – найдовша задача 2.8 с, задача загалом 28.0 → 25.8 с, звіт збігається з еталоном |
| О4.5 Втрата виконавця Spark | `experiments/dpc_executor_loss.py` | дослід «Втрата виконавця» (розд. 7): виконавець завершено (`SIGKILL`) посеред стадії з'єднання – Spark повторив втрачені стадії на іншому виконавці, задача `done` за 31 с, звіт збігся з еталоном |
| Д4.1 Обидва способи усунення перекосу | `--skew salt`: сіль 0–15 лише для `airport`, рядок довідника `airport` продубльовано 16 разів (`explode(sequence)`) | дослід «Перекіс у звіті»: соління – найдовша задача 4.0 с, найбільше 1.38 млн записів; AQE кращий на цих даних |
| Д4.2 З'єднання з розсиланням довідника й з перетасуванням | `--broadcast on/off` | той самий дослід: `BroadcastHashJoin` прибирає перетасування великої таблиці – 21.8 с проти 28.0 с, перекосу в з'єднанні немає; типовий режим API – `on` |
| Д4.3 Атомарна публікація звіту | `report.publish`: новий каталог `runs/<run>`, потім `os.replace` тимчасового файлу на `CURRENT` | `check_lab4.py`: поки задача працює, `GET /v1/reports/main` показує попередній звіт; після завершення – новий каталог |

**План і часткова агрегація.** Початковий план (`broadcast off`, без AQE): `Scan → Filter → Exchange hashpartitioning(zone_id)`
для обох таблиць → `Sort` → `SortMergeJoin` → `HashAggregate` (часткова) → `HashAggregate` (остаточна) → запис.
`Exchange` – перетасування: рядки з однаковим `zone_id` збираються в одну з 16 частин, тому всі 4.2 млн рядків
аеропорту потрапляють в одну задачу. Другого `Exchange` перед групуванням немає: дані вже розподілені за `zone_id`,
а ключ групування його містить. З розсиланням довідника (і з AQE чи солінням) план інший: `HashAggregate (partial)`
у кожній задачі зводить мільйони рядків до кількох сотень часткових сум ще до `Exchange`, тому перетасування після
з'єднання мале (392 рядки), і групування саме по собі перекосу не створює. Плани – [results/dpc-o4.4-plan-off-none.txt](results/dpc-o4.4-plan-off-none.txt),
[off-aqe](results/dpc-o4.4-plan-off-aqe.txt), [off-salt](results/dpc-o4.4-plan-off-salt.txt), [on-none](results/dpc-o4.4-plan-on-none.txt).

**Чому AQE ділить лише з `forceOptimizeSkewedJoin`.** Поділ перекошеної частини з'єднання ламає розподіл за `zone_id`,
на який розраховує групування, тож AQE без цього прапорця відмовляється ділити (перший запуск показав ту саму одну
задачу на 4.65 млн записів). З прапорцем Spark додає `Exchange` перед остаточним групуванням – дешевий завдяки
частковій агрегації. Пороги для навчального обсягу: частина перекошена, якщо вона > 5 × медіани й > 1 МБ.

### DPC · ЛР5. Потокова обробка, запізнення й відновлення

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О5.1 Сценарії джерела та дублікати | [telemetry_c08.py](dpc/tools/generator/telemetry_c08.py) (`normal`, `late`, `duplicates`, `boundary`), `dropDuplicatesWithinWatermark(event_id)` у [stream.py](dpc/spark/jobs/stream.py) | поля події – розд. 2; стабільний id `t-<авто>-<номер виміру>`, час події `event_time`. Горизонт усунення дублів = допустиме запізнення 5 хв (стан дублів не росте безмежно). Дослід «Дублі» (розд. 7): 101 копія, з усуненням – 2 680 вікон тотожні `normal`; без усунення – 1 171 вікно відрізняється, враховано 2 501 подію замість 2 400 |
| О5.2 Ядро. Агрегування за часом події | `stream.build`: `withWatermark("event_time", "5 minutes")`, `window(event_time, "15 minutes", "1 minute")`, `groupBy(window, car_id)`, режим `append`; [panel.py](dpc/api/app/panel.py) `GET /v1/panel` | лише фіналізовані вікна (кінець ≤ межі часу подій). Останнє перевірюване вікно [08:00, 08:15) фіналізує службова подія `tick-end` з часом 08:30: межа = 08:30 − 5 хв = 08:25 ≥ 08:15. `check_lab5.py`: 20 авто × 134 вікна, один рядок на ключ, кожне вікно ≤ межі |
| О5.3 Вплив допустимого запізнення | `experiments/dpc_stream.py late` | дослід «Запізнення» (розд. 7): та сама послідовність `late` (245 затриманих подій на 1–8 хв), одна партиція. 2 хв: відкинуто 1 605 з 36 000 внесків (4.46 %), 1 199 вікон відрізняються від пакетного розрахунку, результат через 3.0 с після кінця вікна в потоці. 6 хв: відкинуто 0, результат через 5.1 с |
| О5.4 Ядро. Відновлення без повторного результату | контрольна точка `/data/checkpoints/stream-<run>`; приймач `write_batch`: облік `(run, batch_id)` у `panel_batch` + `ON CONFLICT (run, car_id, window_start) DO UPDATE` в одній транзакції; `fault("stream_after_sink_before_commit")` | дослід «Відновлення» (розд. 7): `kill -9` драйвера після 8 мікропакетів, потім загибель після `COMMIT` приймача до позначки мікропакета; два перезапуски з тієї самої контрольної точки, мікропакет 8 доставлено двічі – вдруге пропущено. Результат = запуск без відмови (2 680 вікон, 0 розбіжностей), дублів вікон 0 |
| О5.5 Ядро. Порівняння з пакетним розрахунком | `GET /v1/panel/batch` – `panel.aggregate` (звичайний Python, уся тема запуску) | ті самі правила: дублі за `event_id`, вікна [початок, кінець), крок від початку епохи, точна сума `decimal` і те саме округлення середнього. `check_lab5.py` і дослід «Межі вікон» (розд. 7): `normal` – 2 680 = 2 680 вікон, `boundary` – 2 682 = 2 682, значення тотожні |
| Д5.1 Другий профіль вікна | `WINDOW_MINUTES=5 SLIDE_MINUTES=5` (вікно без перекриття) | дослід «Другий профіль»: 480 вікон по 5 подій, потік = пакетний розрахунок |

**Межа вікна.** Подія точно на межі належить наступному вікну: у сценарії `boundary` подія 06:15:00.000 потрапила у
вікно [06:15, 06:30), а подія 06:14:59.999 – у [06:00, 06:15) (обидва вікна мають 16 замість 15 подій).

**Чому подія поблизу межі ще може бути врахована.** Межа часу подій = найбільший побачений час − запізнення, і Spark
оновлює її лише наприкінці мікропакета; подія, що надійшла в тому самому мікропакеті, що й новіші, ще порівнюється зі
старою межею. Крім того, у ковзному вікні подія належить 15 вікнам; відкидаються лише ті з них, що вже закриті (кінець
≤ межі), а пізніші вікна її приймають. Тому з запізненням 6 хв навіть події, затримані на 6–8 хв (оцінка за порядком
доставки – 62), не втратили жодного внеску.

**Пастка оптимізатора.** Фільтр службової події (`car_id != 'tick'`) Spark переносить нижче за `withWatermark`, і тоді
`tick` не просуває межу: без усунення дублів межа зупинилась на 07:54:19, і останні вікна не фіналізувались. Тому
`tick` проходить агрегування, а його вікна відкидає приймач.

**Повторна доставка мікропакета.** Spark записує позначку завершення мікропакета в контрольну точку лише після повернення
`foreachBatch`. Загибель між `COMMIT` приймача й позначкою дає після відновлення той самий `batch_id` з тими самими
даними. Приймач у транзакції пише `(run, batch_id)` у `panel_batch`; конфлікт → `deliveries + 1`, рядки вікон не
пишуться. Навіть без цього обліку повтор не створив би другого рядка: запис вікна – upsert за `(run, car_id, window_start)`.

### DPC · ЛР6. Координація виконавців

| Пункт | Де реалізовано | Перевірка та свідчення |
|---|---|---|
| О6.1 Ядро. Отримання ролі через оренду | [dpc/coordinator/main.py](dpc/coordinator/main.py), `etcd`, `coordinator-a`, `coordinator-b` у [compose.yaml](compose.yaml); `GET /v1/coordinator` – [coordination.py](dpc/api/app/coordination.py) | оренда TTL 5 с, продовження кожні 5/3 с; ключ ролі створюється транзакцією «ключа немає»; невдале продовження довше за TTL або TTL = 0 – роль утрачено, запис припиняється. `GET /v1/coordinator` – власник і `create_revision` з etcd + зареєстроване покоління. Перехід ролі (`dpc_coordinator.py`) – від повернення команди зупинки/паузи до опитування, у якому ресурс уже має нове покоління іншого координатора: зупинка (`SIGTERM`, `revoke`) – 0,015 с; пауза – 4,29, 4,89, 3,80 с (≤ TTL: оренда спливає через 5 с після ОСТАННЬОГО продовження, яке було 0–1,7 с до паузи) |
| О6.2 Ядро. Захист ресурсу перевіркою покоління | [012_dpc_coordination.sql](migrations/012_dpc_coordination.sql), [coordination.py](dpc/api/app/coordination.py) `register`, `lock_car` | покоління – ревізія etcd, не час і не випадкове число. Реєстрація – лише більше за поточне (`FOR UPDATE` рядка `role_owner`). Запис команди: зареєстроване покоління (`FOR SHARE`) → «покоління = зареєстроване» → `car_lock` → `role_history` – одна транзакція; застаріле чи незареєстроване – `409` і рядок історії `accepted=false`. `check_lab6.py`: менше покоління – `409`, застаріле й незареєстроване в записі – `409` |
| О6.3 Старий власник після паузи та перевірка історії | `GET /v1/history`, `GET /v1/history/check`; [dpc_coordinator.py](experiments/dpc_coordinator.py), [dpc_fencing.py](experiments/dpc_fencing.py) | пауза власника 9 с (TTL 5 с) × 3: роль переходить, нове покоління зареєстровано, після відновлення старий власник у 2 з 3 повторів ще надіслав команду зі старим поколінням – обидві відхилено (`stale-generation`); у 1-му пауза припала між командами, і після відновлення він сам побачив, що оренда не продовжена. `history/check` → `ok`. На окремій зоні `fence-test` із `FENCING=off` той самий сценарій: запис старого власника прийнято, авто заблоковано посеред оренди нового водія – `ok=false`, `stale-accepted` і `locked-car-in-rental` |
| Д6.3 Запис архітектурного рішення | [docs/adr/0002-dpc-lock-role-fencing.md](docs/adr/0002-dpc-lock-role-fencing.md) | чому оренди etcd недостатньо, чому покоління – `create_revision`, чому перевірка на ресурсі, ціна рішення |

**Інваріант історії (`GET /v1/history/check`).** Операції проходяться в порядку `id` (порядок фіксації в одній базі);
для кожного прийнятого запису відоме найбільше покоління, зареєстроване раніше. Порушення: `stale-accepted` – прийнято
запис покоління, меншого за вже зареєстроване; `unregistered-accepted` – покоління ще не реєструвалось;
`locked-car-in-rental` – заблоковано авто, яке на момент запису вже в іншій незавершеній оренді.

## 7. Досліди

Перевірки ЛР6 – `uv run experiments/check_lab6.py` (спершу `check_lab5.py`, далі перевірки ЛР6; `--only-lab6` – лише ЛР6),
вивід – [results/check-lab6-output.txt](results/check-lab6-output.txt) (35 PASS). Перевірки до ЛР5 – одна команда з кореня: `uv run experiments/check_lab5.py`
(спершу `check_lab4.py` – ЛР1–ЛР4, 158 перевірок, далі 37 перевірок ЛР5 і наскрізного сценарію; `--only-lab5` – лише
ЛР5, `--no-faults` пропускає керовані відмови). Вивід ЛР5 – [results/check-lab5-output.txt](results/check-lab5-output.txt)
(37 PASS); повторна перевірка ЛР1–ЛР4 після змін ЛР5 – [results/check-lab1-4-regression-lr5.txt](results/check-lab1-4-regression-lr5.txt)
(139 PASS; задачі Ray О3.x і звіт Spark О4.x на стенді ЛР5 не запускались, їхні файли не змінювались); ЛР4 –
[results/check-lab4-output.txt](results/check-lab4-output.txt) (158 PASS), ЛР3 – [results/check-lab3-output.txt](results/check-lab3-output.txt).
Для засобу check предметні маршрути позначено `x-course` в [web/openapi.yaml](web/openapi.yaml) (`main`, `object`,
`update`, `cancel`, `staff-action`) і [dpc/openapi.yaml](dpc/openapi.yaml) (`receiver`, `request-state`, `resource-state`), налаштування – [checks.yaml](checks.yaml).
Порівняльні режими: без синхронізації ресурсу зони – `RESOURCE_MODE=unprotected` з `EXECUTION=local`, лише на
тестовій зоні `test-unprotected`; спільна сума без синхронізації – параметр запиту `"mode": "none"` (лише результат розрахунку, без
зміни бази).

Спільні умови: ЛР1 – коміт `1ba1ff4`, ЛР2 – коміт `01b528f`, ЛР3 – коміт `0013717`, ЛР4 – коміт `61e48c8`, ЛР5 – коміт `65fd0c8`, ЛР6 – коміт цього README; Linux, 4 vCPU (Intel Xeon 2.1 ГГц, 4 ядра по 1 потоку),
15 ГБ RAM; PostgreSQL 17 (ЛР1 – 17.11 у Docker, ЛР2–ЛР4 – 16 поза Docker), сервіси – той самий код під uvicorn
(Python 3.14, процеси пулу – `forkserver`), два екземпляри Web за nginx; `QUEUE_CAPACITY=50`, `WORKERS=4`,
повільний виклик 300–900 мс. ЛР3: Ray 2.59 на тій самій машині – вузол head (1 CPU) і вузол worker (2 CPU),
задача займає 0.25 CPU, `IN_FLIGHT_LIMIT=8`, `RAY_MAX_RETRIES=3`. ЛР4: Kafka 4.3.1 (KRaft, один вузол), симулятор
«сервіс авто» з налаштуваннями `compose.yaml` (2–8 с, 10 % відмов, 5 % `503`); Spark 4.2.0 standalone на тій самій
машині – майстер і 2 вузли по 2 ядра й 2 ГБ, виконавці по 1 ГБ, `spark.sql.shuffle.partitions=16`; процеси сервісів
запускались поза Docker, перезапуск після `fault.hit` – цикл оболонки замість `restart: unless-stopped`. ЛР5: PostgreSQL 16,
Kafka 4.3.1, nginx 1.24 і шлюзи uvicorn поза Docker; потокова задача – `spark-submit --master local[2]` (Spark 4.2.0,
конектор `spark-sql-kafka-0-10_2.13:4.2.0`), у досліді `maxOffsetsPerTrigger=50`, тригер 1 с, події надсилає сценарій
по одній з паузою 20–25 мс; зупинка шлюзу – `SIGTERM` процесу, `kill -9` драйвера – `SIGKILL` JVM `spark-submit`;
`EXECUTION=local` для api. ЛР6: PostgreSQL 16, Kafka 4.3.1, nginx 1.31.7 і etcd 3.6.6 у Docker (мережа хоста), сервіси Web,
DPC api й координатори – процеси uvicorn/Python поза Docker; версія N – коміт `23cdcdf` (ЛР5) у окремому робочому каталозі git;
зупинка контейнера – `SIGTERM` процесу, `docker compose pause` – `SIGSTOP`/`SIGCONT`; `LEASE_TTL_S=5`, `LOCK_DELAY_MS=500`.

| Дослід | Режим і команда | Дані | Що видно / посилання на результат |
|---|---|---|---|
| Заповнена черга (DPC О1.2, О1.3) | `uv run experiments/dpc_queue_health.py --clients 50 --seconds 30` | зона `loadtest` (100 000 авто), 50 клієнтів, 30 с | черга 50/50, 13 372 відповіді `429`, p95 `/health` – 26.8 мс. [results/dpc-o1.2-health-under-full-queue.json](results/dpc-o1.2-health-under-full-queue.json) |
| Останні авто зони, без синхронізації (DPC О1.4) | `RESOURCE_MODE=unprotected docker compose up -d api`, потім `uv run experiments/dpc_invariant.py --label unprotected` | зона `test-unprotected` (5 авто), 20 одночасних команд, 3 запуски | у 2 з 3 запусків 7 стартів на 5 авто, `invariant_ok=false`. [results/dpc-o1.4-unprotected.json](results/dpc-o1.4-unprotected.json) |
| Останні авто зони, робочий режим (DPC О1.4) | `docker compose up -d api`, потім `uv run experiments/dpc_invariant.py --label locked` | ті самі | щоразу рівно 5 стартів, `invariant_ok=true`. [results/dpc-o1.4-locked.json](results/dpc-o1.4-locked.json) |
| Двоє на одне авто (Web О1.4) | `uv run experiments/check_lab1.py` | перше вільне авто аеропорту, 10 одночасних запитів двох водіїв | 10 одночасних бронювань одного авто через nginx → один `201`, дев'ять `409` |
| Двоє на одне авто через обидва екземпляри (Web О2.1) | `uv run experiments/web_race.py --rounds 5 --clients 20` | 5 вільних авто аеропорту; 20 запитів на раунд, порівну на app-a і app-b, два водії, кожен запит зі своїм ключем | щоразу 1 × `201`, 19 × `409`, у базі одна незавершена оренда. [results/web-o2.1-race.json](results/web-o2.1-race.json) |
| Втрачена відповідь (Web О2.3) | `uv run experiments/web_lost_response.py` | вільне авто центру, водій `u-driver-1`, один ключ | app-a: `fault.hit` після `COMMIT`, клієнт – обрив; повтор через app-b – `201`, `Idempotent-Replayed: true`, оренда в базі одна. [results/web-o2.3-lost-response.json](results/web-o2.3-lost-response.json) |
| Повтори клієнта (Web О2.4) | `node experiments/web_client_retry.mjs` | підставлений `fetch`: обрив, `503` з `Retry-After: 2`, `409` in-progress, `201` | той самий ключ у 4 спробах, паузи ≥ `Retry-After`, 5 спроб і бюджет 15 с, далі «Результат невідомий» |
| Прискорення (DPC О2.3) | `uv run experiments/dpc_speedup.py --n 40000000 --runs 5`, потім те саме з `--parts-per-worker 16 --label parts16` | n = 4·10^7, [0; 12], midpoint, 5 запусків на p | S_4 = 3.64 → 3.76. [results/dpc-o2.3-speedup-fresh.json](results/dpc-o2.3-speedup-fresh.json), [results/dpc-o2.3-speedup-parts16.json](results/dpc-o2.3-speedup-parts16.json) |
| Спільна сума (DPC О2.4) | `uv run experiments/dpc_shared_sum.py --n 400000 --workers 4 --runs 3` | n = 4·10^5, 4 процеси, додавання до спільної змінної після кожного вузла | `none`: 75.5–78.4 замість 105.0, `lock` і `local`: відносна похибка 2.4·10⁻¹². [results/dpc-o2.4-shared-sum.json](results/dpc-o2.4-shared-sum.json) |
| Межа задач Ray (DPC О3.2) | `EXECUTION=ray IN_FLIGHT_LIMIT=4 LICENSE_CHECK_MS=2000 docker compose up -d api`, потім `uv run experiments/dpc_in_flight.py --requests 100` | зона `loadtest`, 100 одночасних команд, перевірка посвідчення 2 с, знімок `/metrics` кожні 100 мс 15 с | незавершених задач ≤ 4 у всіх знімках, черга 50, 55 × `202`, 45 × `429`, подано 32 задачі за 15 с. [results/dpc-o3.2-in-flight-slow.json](results/dpc-o3.2-in-flight-slow.json), [графік](results/dpc-o3.2-in-flight.png) |
| Відмова виконавця Ray (DPC О3.4) | `uv run experiments/dpc_ray_fault.py --repeats 3` | зона `loadtest`, одна команда на повтор, прапорець `after_effect_before_ack` перед кожною | 3 з 3: `deliveries = 2`, ефект 1, `rented` +1, `invariant_ok`, перша доставка й підтвердження – різні процеси. [results/dpc-o3.4-after-effect-before-ack.json](results/dpc-o3.4-after-effect-before-ack.json) |
| Останні авто зони в режимі Ray (DPC О3.4, інваріант ЛР1) | `uv run experiments/dpc_invariant.py --label ray` | зона `test-unprotected` (5 авто), 20 одночасних команд, 3 запуски, `EXECUTION=ray` | щоразу 5 `done`, 15 `rejected`, `rented = effects = 5`. [results/dpc-o1.4-ray.json](results/dpc-o1.4-ray.json) |
| Вхід, доступ, сторонній сайт (Web О3.1–О3.3, Д3.3) | `uv run experiments/check_lab3.py` | облікові записи демоданих, обидва екземпляри напряму й через nginx | усі перевірки ЛР3 – PASS. [results/check-lab3-output.txt](results/check-lab3-output.txt), сторонній сайт у браузері – [results/web-lr3-evil-origin.png](results/web-lr3-evil-origin.png) |
| Відмови довгої операції (Web О4.4) | `uv run experiments/web_unlock_faults.py --repeats 3` | вільні авто, водій `u-driver-2`; 3 повтори `publisher_before_send`, далі `after_external_before_commit`, доки не трапляться обидва результати постачальника | 3 з 3 і 14 з 14 – подію опубліковано й оброблено; 13 `succeeded` (рівно 1 ефект і 1 `car.unlocked`), 1 `failed` (0 ефектів, оренда `held`, 1 `unlock.rejected`). [results/web-o4.4-faults.json](results/web-o4.4-faults.json) |
| Клієнт довгої операції (Web О4.5) | `node experiments/web_client_poll.mjs` | підставлений виклик: `pending` (`Retry-After: 3`), `running` (2), `running` без заголовка, `succeeded` | паузи 3, 2 і 1.5 с, після кінцевого стану запитів немає; `failed` повертає причину; вичерпаний бюджет – «ще виконується» |
| Перекіс у звіті (DPC О4.4, Д4.1, Д4.2) | `docker compose run --rm datagen-big`, потім `uv run experiments/dpc_report_skew.py --repeats 3` | 10^7 рядків, `airport` – 42 %; 4 варіанти по 3 запуски почергово, 16 частин | з'єднання з перетасуванням: найдовша задача 7.9 с / медіана 1.4 с; AQE – 2.8 с, соління – 4.0 с, розсилання – без перетасування. Усі 12 звітів = еталон. [results/dpc-o4.4-skew.json](results/dpc-o4.4-skew.json) |
| Втрата виконавця (DPC О4.5) | `uv run experiments/dpc_executor_loss.py` (типово `docker compose kill spark-worker-2`) | 10^7 рядків, `broadcast off` | виконавець 1 завершено на 21 с (`exit 137`), стадії 2 і 4 повторено (спроба 1), задача `done` за 31.1 с, звіт = еталон. [results/dpc-o4.5-executor-loss.json](results/dpc-o4.5-executor-loss.json) |
| Два шлюзи (Web О5.2) | `uv run experiments/web_ws_delivery.py --rounds 3` | водій `u-driver-2`, дві сесії: клієнт A напряму до gateway-a (:8091), B – до gateway-b (:8092); бронювання й розблокування вільного авто в кожному раунді | обидва клієнти отримали кожне сповіщення обробника наживо з тією самою позицією; повторно надісланий запис Kafka обидва шлюзи доставили, клієнти не застосували. [results/web-o5.2-two-gateways.json](results/web-o5.2-two-gateways.json) |
| Вихід, стрічка, зупинка шлюзу, ping (Web О5.1, О5.3, Д5.5) | `uv run experiments/check_lab5.py --only-lab5` (зупинка шлюзу – `docker compose kill gateway-a`) | водії демоданих; тестові сповіщення `test.ping` тим самим шляхом, що й у обробнику (позиція, сповіщення, outbox в одній транзакції) | 1008 через 0.2 с після виходу; сповіщення між підпискою й межею – один раз; 3 сповіщення без шлюзу дочитано з історії; клієнт без pong закрито за 40.6 с. [results/check-lab5-output.txt](results/check-lab5-output.txt) |
| Дублі (DPC О5.1) | `uv run experiments/dpc_stream.py dedup` | `normal` і `duplicates` (101 копія через 0–2 хв), seed 8; три запуски: `normal`, `dup`, `dup-off` (`DEDUP=off`) | з усуненням – 2 680 вікон тотожні `normal`; без – 1 171 вікно інше, 2 501 подія замість 2 400. [results/dpc-o5.1-duplicates.json](results/dpc-o5.1-duplicates.json) |
| Запізнення (DPC О5.3) | `uv run experiments/dpc_stream.py late` | `late` (245 подій затримано на 1–8 хв), одна партиція, пауза 25 мс, запізнення 2 і 6 хв | очікування: 2 хв – більше відкинутих, але раніше. 2 хв: відкинуто 4.46 % внесків (1 605 з 36 000), Spark – 107 рядків, медіана затримки від кінця вікна в потоці 3.0 с; 6 хв: 0 відкинутих, 5.1 с. [results/dpc-o5.3-late.json](results/dpc-o5.3-late.json) |
| Відновлення (DPC О5.4) | `uv run experiments/dpc_stream.py recovery` | `normal`, еталонний запуск `rec-ref` без відмови й `rec` з відмовами | `kill -9` після 8 мікропакетів, прапорець `stream_after_sink_before_commit`, два перезапуски з тієї самої контрольної точки; мікропакет 8 доставлено двічі, вдруге пропущено; результат = еталон і пакетний розрахунок, дублів 0. [results/dpc-o5.4-recovery.json](results/dpc-o5.4-recovery.json) |
| Межі вікон і пакетне порівняння (DPC О5.2, О5.5) | `uv run experiments/dpc_stream.py compare` | `boundary`: +18 подій на межах 15 хв і за 1 мс до них | подія 06:15:00.000 – у [06:15, 06:30), 06:14:59.999 – у [06:00, 06:15); потік = пакетний розрахунок (2 682 вікна); межа 08:25. [results/dpc-o5.5-compare.json](results/dpc-o5.5-compare.json) |
| Другий профіль (DPC Д5.1) | `uv run experiments/dpc_stream.py profile` | `normal`, вікно 5 хв без перекриття | 480 вікон по 5 подій, потік = пакетний розрахунок. [results/dpc-d5.1-profile.json](results/dpc-d5.1-profile.json) |
| Точність (DPC О2.2, Д2.1, Д2.4) | `uv run experiments/dpc_accuracy.py` | n = 16…256 трьома методами; n = 10^7 і 2·10^7 трьома способами сумування | порядок 2 / 2 / 4, похибки в межах; сумування – таблиця нижче. [results/dpc-o2.2-accuracy.json](results/dpc-o2.2-accuracy.json) |
| Сумісність версій (Web О6.2) | `uv run experiments/web_compat.py --old-url http://localhost:8003` | записаний сценарій клієнта v1 [web/docs/client-v1.json](web/docs/client-v1.json) (8 кроків), події `rental.finished` v1 і v2 | 8 з 8 кроків старого клієнта на новому сервері – ті самі статуси й поля; обробник прийняв події обох версій; новий клієнт зі страхуванням на старому сервері – `422`. [results/web-compat/summary.json](results/web-compat/summary.json) |
| Межа відкату (Web О6.1) | `uv run experiments/web_rollback.py --contract` | стадії A–E: розширення, заповнення, відкат до N, прапорець увімкнено й вимкнено, звуження | до прапорця відкат безпечний; після застрахованої оренди стара версія завершила її без частки страхування (`amount 1800`, `insurance_minor NULL`); після звуження стара версія не завершує оренду (`500`). [results/web-rollback/summary.json](results/web-rollback/summary.json) |
| Поступове оновлення N → N+1 (Web О6.4) | `uv run experiments/web_rolling_update.py` (типово заміну робить `web/tools/rolling-update.sh`, на стенді – `--roll` зі своєю командою) | 8 користувачів, перелік/бронювання/скасування через nginx, клієнт WebSocket | 18 778 запитів за 38.8 с, технічних помилок 0, `409` – 997 (предметні); WebSocket закрито кодом 1012 і відновлено, 71 сповіщення без пропусків. [results/web-rolling/lab5-to-lab6.json](results/web-rolling/lab5-to-lab6.json) |
| Поступове оновлення N+1 → N+1 (Web О6.4) | те саме | те саме | 23 482 запити за 49.3 с, технічних 0, `409` – 1 257, 91 сповіщення без пропусків. [results/web-rolling/lab6-to-lab6.json](results/web-rolling/lab6-to-lab6.json) |
| Плавна зупинка (Web О6.3) | `uv run experiments/web_graceful.py` (`DRAIN_DELAY_S=0.5`) | бронювання, утримане блокуванням ключа, і 20 запитів через nginx | `/ready` = `503` через 0.18 с після `SIGTERM`; нове з'єднання відхилено після затримки; розпочатий запит завершився `201`; 20 з 20 через nginx успішні; процес вийшов з кодом 0 за 2.9 с. [results/web-graceful/summary.json](results/web-graceful/summary.json) |
| Зупинка й пауза координатора (DPC О6.1, О6.3) | `uv run experiments/dpc_coordinator.py --repeats 3` | два координатори, оренди, що завершуються, `LEASE_TTL_S=5`; пауза 9 с (`docker compose pause`) | зупинка: роль перейшла за 0.015 с (оренду відкликано); пауза: за 4.3, 4.9, 3.8 с (≤ TTL). Пізніх записів старого власника 2 з 3 пауз – обидва відхилено `409 stale-generation`; `/v1/history/check` – `ok`. [results/dpc-coordinator/summary.json](results/dpc-coordinator/summary.json) |
| Відгороджування на ресурсі (DPC О6.2, О6.3) | `uv run experiments/dpc_fencing.py` (з `FENCING=off`, потім `FENCING=on`) | зона `fence-test`: власник A засинає з командою, роль бере B, авто бере новий водій | `off`: пізній запис A прийнято (`200`), перевірка історії – `stale-accepted`, `locked-car-in-rental`; `on`: `409`, історія `ok`. [results/dpc-fencing/off.json](results/dpc-fencing/off.json), [results/dpc-fencing/on.json](results/dpc-fencing/on.json) |

**Заповнена черга**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О1.2. Переповнення черги не сповільнює `/health` понад 100 мс, а відхилені запити не приймаються в обробку |
| Версія й умови | спільні умови; зона `loadtest` (100 000 авто), тож ресурсу вистачає для всіх прийнятих команд |
| Відтворення | Команда з таблиці вище. 50 клієнтів 30 с безперервно надсилають команди (після `429` – одразу наступна); окремий клієнт кожні 20 мс викликає `/health` і міряє час HTTP-відповіді на своєму боці; раз на секунду читається `/metrics` |
| Прогноз | Довжина черги не більша за 50. Пропускна здатність ≈ 4 / 0.6 с ≈ 6.7 команди/с, тобто ≈ 200 за 30 с плюс 50 у черзі. p95 `/health` ≤ 100 мс |
| Вимірювання | Після заповнення черга 50 у 28 з 29 щосекундних замірів (раз 49). POST: 245 × `202`, 13 372 × `429`. `/health`, 680 запитів: p50 12.8, p95 26.8, p99 38.3, max 55 мс |
| Свідчення | [results/dpc-o1.2-health-under-full-queue.json](results/dpc-o1.2-health-under-full-queue.json) |
| Висновок | За цього навантаження черга не перевищила місткості, а `/health` уклався в поріг. Це час HTTP-відповіді, а не повний час обробки команди |

**Останні авто зони**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О1.4. Кількість стартів оренди в зоні не перевищує кількості авто |
| Версія й умови | спільні умови; зона `test-unprotected`, `cars_total=5`; перед кожним запуском сценарій скидає `rented=0` і видаляє команди й ефекти зони |
| Відтворення | Команди з таблиці вище: 20 одночасних команд старту в зону, очікування кінцевих станів, читання `/v1/zone-cars/test-unprotected`; 3 запуски на режим |
| Прогноз | `unprotected` – ефектів більше, ніж авто, і `rented` менший за кількість ефектів (втрачене оновлення); `locked` – рівно 5 `done`, 15 `rejected` |
| Вимірювання | `unprotected`: `done` = 5, 7, 7; у 2-му й 3-му запусках `rented=5`, `effects=7`, `invariant_ok=false`. `locked`: усі 3 запуски – 5 `done`, 15 `rejected`, `rented = effects = 5` |
| Свідчення | [results/dpc-o1.4-unprotected.json](results/dpc-o1.4-unprotected.json), [results/dpc-o1.4-locked.json](results/dpc-o1.4-locked.json) |
| Висновок | Без синхронізації обробники, що прочитали те саме `rented`, усі проходять перевірку. З блокуванням рядка перевірка й зміна виконуються послідовно; у 3 запусках порушень не виявлено |

**Двоє на одне авто через обидва екземпляри (Web О2.1)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О2.1. За одночасних бронювань одного авто через різні екземпляри успішне лише одне, у базі – одна незавершена оренда |
| Відтворення | Команда з таблиці вище. Запити йдуть напряму на app-a (:8001) і app-b (:8002), минаючи nginx, тож обидва процеси точно змагаються |
| Прогноз | Один `201`, решта `409 car-busy` |
| Вимірювання | 5 з 5 раундів: `{201: 1, 409: 19}`, в обох екземплярах є і `201`, і `409`; `open_rentals_in_db = 1`, авто зникло з вільних |
| Висновок | Блокування рядка в базі діє для всіх процесів; локальний м'ютекс одного екземпляра цього б не дав |

**Втрачена відповідь (Web О2.3)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О2.3. Якщо процес гине після `COMMIT`, але до відповіді, повтор із тим самим ключем через інший екземпляр отримує збережений результат, а оренда створюється один раз |
| Відтворення | `uv run experiments/web_lost_response.py`: сценарій вмикає відмову (`docker compose exec -T app-a touch /faults/after_commit_before_response`), надсилає бронювання на app-a, потім той самий запит із тим самим ключем на app-b. Журнал app-a: `{"event": "fault.hit", "place": "after_commit_before_response"}`. Відновлення – Docker перезапускає app-a (`restart: unless-stopped`), прапорець уже забрано |
| Прогноз | Перша спроба – обрив з'єднання; повтор – `201` з тим самим id, `Idempotent-Replayed: true`; у базі одна оренда |
| Вимірювання | Перша спроба: `RemoteProtocolError` (відповіді немає). Повтор через app-b: `201`, `Location` `/v1/rentals/1dc13410-…`, `Idempotent-Replayed: true`; ще один повтор – той самий id; оренд у базі – 1, ключ `completed`, `201` |
| Висновок | Оренда й збережена відповідь фіксуються однією транзакцією, тому повтор після втраченої відповіді не створює другої оренди. Аварія до `COMMIT` відкочує обидва записи – повтор виконає бронювання заново |

**Прискорення (DPC О2.3)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О2.3. Розрахунок прискорюється майже лінійно до 4 процесів; найбільша втрата – чекання на найповільнішу частину |
| Версія й умови | спільні умови; 4 фізичні ядра (за `lscpu` – 4 ядра по 1 потоку; ВМ), `COMPUTE_POOL=fresh` |
| Склад часу T_p | `wall_s` сервера: запуск пулу p процесів (≈ 11–13 мс), передавання завдань, обчислення частин, зупинка пулу (≈ 2 мс), об'єднання p сум (< 0.1 мс). Мережа й черга HTTP не входять |
| Профіль | Розклад часу кожного запиту (`timing`): запуск пулу – 1.6 % T_4; різниця між найшвидшою й найповільнішою з 4 частин – медіана 105 мс, 13 % T_4. Частини однакові за обсягом, отже різниця – від конкуренції за ядра з іншими процесами (uvicorn, PostgreSQL, сценарій) |
| Гіпотеза й зміна | Прискорення обмежує статичний поділ: усі чекають на частину, що потрапила на зайняте ядро. Змінюємо один параметр – `parts` = 16 на процес (пул роздає частини вільним процесам), задача й точність ті самі |
| Вимірювання | таблиці нижче |
| Висновок | Гіпотезу підтверджено частково: E_4 зросла з 0.91 до 0.94, але різниця медіан (36 мс) порівнянна з розкидом. Решта втрат – запуск пулу й спільні з іншими процесами 4 ядра |

Статичний поділ (`parts = workers`):

| p | T_p, с (медіана) | розкид, с | запусків | S_p | E_p | запуск пулу, мс | різниця частин, мс |
|---|---|---|---|---|---|---|---|
| 1 | 2.979 | 0.230 | 5 | 1.00 | 1.00 | 11.0 | – |
| 2 | 1.546 | 0.139 | 5 | 1.93 | 0.96 | 11.0 | 74.2 |
| 4 | 0.817 | 0.095 | 5 | 3.64 | 0.91 | 12.9 | 105.5 |

16 частин на процес:

| p | T_p, с (медіана) | розкид, с | запусків | S_p | E_p |
|---|---|---|---|---|---|
| 1 | 2.935 | 0.342 | 5 | 1.00 | 1.00 |
| 2 | 1.506 | 0.250 | 5 | 1.95 | 0.97 |
| 4 | 0.781 | 0.142 | 5 | 3.76 | 0.94 |

**Спільна сума (DPC О2.4)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О2.4. Без синхронізації оновлення спільної суми губляться; блокування й локальні суми дають еталон |
| Відтворення | Команда з таблиці вище; режим – поле запиту `mode`. У `none` і `lock` процеси після кожного вузла виконують `shared.value += x` над `multiprocessing.RawValue` (у `lock` – під `multiprocessing.Lock`) |
| Прогноз | `none` – менше за еталон, `lost_value > 0`; `lock` – еталон, але повільно (400 000 захоплень блокування); `local` – еталон і найшвидше |
| Вимірювання | `none`: 75.46, 77.94, 78.40 (еталон 105.005), загублено 26.6–29.5 машино-годин; `lock`: 105.0050319 у 3 з 3, 0.56–0.62 с; `local`: 105.0050319 у 3 з 3, 0.03 с |
| Висновок | `shared += x` – це читання, додавання й запис: два процеси читають те саме значення, і одне додавання перезаписується. Блокування виправляє результат ціною часу; локальні суми не потребують синхронізації взагалі – тому робочий режим `local` |

**Межа задач Ray (DPC О3.2)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О3.2. Сповільнення виконання не призводить до необмеженого подання задач Ray: незавершених не більше `IN_FLIGHT_LIMIT`, решта чекає в черзі ЛР1 |
| Версія й умови | спільні умови; `IN_FLIGHT_LIMIT=4`, перевірка посвідчення рівно 2 с (тривалість передає api аргументом задачі) |
| Відтворення | Команда з таблиці вище: 100 команд одночасно, далі 15 с знімків `/metrics` (`tasks_in_flight`, `tasks_submitted`, `queue_length`) кожні 100 мс |
| Прогноз | Незавершених ≤ 4; швидкість подання ≈ 4 задачі за 2 с, тобто ≈ 30 за 15 с; 4 у роботі + 50 у черзі прийнято, решта – `429` |
| Вимірювання | `202` – 55, `429` – 45; максимум незавершених – 4 (і в знімках, і за лічильником сервера); черга 50; подано 4 за 1 с, 11 за 5 с, 32 за 15 с |
| Свідчення | [results/dpc-o3.2-in-flight-slow.json](results/dpc-o3.2-in-flight-slow.json), [results/dpc-o3.2-in-flight.png](results/dpc-o3.2-in-flight.png) |
| Висновок | Диспетчер не бере нову команду з черги, поки немає вільного місця з `IN_FLIGHT_LIMIT`. Повільне виконання заповнює чергу, а повна черга відповідає `429` – так тиск передається клієнтам |

**Відмова виконавця Ray (DPC О3.4)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О3.4. Якщо виконавець гине після того, як приймач записав ефект, але до завершення задачі, повтор задачі не створює другого ефекту |
| Відтворення | `uv run experiments/dpc_ray_fault.py --repeats 3`: сценарій створює прапорець (`docker compose exec -T api touch /faults/after_effect_before_ack`; каталог `/faults` спільний для api і вузлів Ray), надсилає команду й чекає підтвердження задачі (`acked_at`). Журнал вузла Ray (`docker compose logs ray-head ray-worker`): `{"instance": "ray-head", "event": "fault.hit", "place": "after_effect_before_ack"}` – процес задачі пише цей рядок і в stdout головного процесу контейнера, бо власний stdout задачі Ray перенаправляє у свої файли й не встигає переслати до аварії. Відновлення – Ray сам запускає задачу в новому процесі |
| Прогноз | Дві доставки ефекту з тим самим `command_id`; друга отримує збережене рішення; `rented` зростає на 1 |
| Вимірювання | 3 з 3: стан `done`, `deliveries = 2`, ефектів команди – 1, `rented` 113 → 114, 114 → 115, 115 → 116, `invariant_ok = true`; перша доставка – процес 5129, підтвердження – 5161 (і так само в інших повторах) |
| Свідчення | [results/dpc-o3.4-after-effect-before-ack.json](results/dpc-o3.4-after-effect-before-ack.json); журнал api: `effect.accepted`, потім `effect.replayed` з `deliveries: 2` |
| Висновок | Ключ ефекту приходить у задачу аргументом і однаковий в усіх спробах, а приймач перевіряє його в тій самій транзакції, що змінює ресурс. Тому повтор після відмови повертає збережене рішення без другої зміни |

**Відмови довгої операції (Web О4.4)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О4.4. Після загибелі публікатора до надсилання й обробника після дії сервісу авто, але до `COMMIT`, подія публікується й обробляється, зовнішній ефект – не більше одного, сповіщення – одне, кінцевий стан узгоджений |
| Версія й умови | спільні умови; `domain-events` – 3 частини, один публікатор і один обробник |
| Відтворення | Команда з таблиці вище. Сценарій бронює авто, чекає публікації `rental.created`, вмикає відмову (`docker compose exec -T publisher touch /faults/publisher_before_send` або `… worker … after_external_before_commit`) і запускає розблокування, далі опитує операцію. Журнали: `{"instance": "publisher", "event": "fault.hit", "place": "publisher_before_send"}`, `{"instance": "worker", "event": "fault.hit", "place": "after_external_before_commit"}`; симулятор пише `repeat` для другого звернення |
| Прогноз | Публікатор: транзакцію відкочено, після перезапуску – та сама подія (той самий id) одним повідомленням. Обробник: подію не підтверджено, після перезапуску – друге звернення з тим самим ключем, симулятор повертає збережений результат; `attempts = 2`, ефект 1 |
| Вимірювання | `publisher_before_send`: 3 з 3 – `published_at` заповнено, у темі 1 повідомлення з цим id, операція `succeeded`, ефект 1, сповіщення 1, 12–13 с від запиту. `after_external_before_commit`: 14 з 14 – `attempts = 2`, позначка обробника 1, повідомлення з id 1; 13 `succeeded` (ефект 1, `car.unlocked`, оренда `active`, одна подія `rental.started`), 1 `failed` «посвідчення не підтверджено» (ефектів 0, оренда `held`, `unlock.rejected`); 14–20 с, з них ~10 с – очікування перерозподілу частин групи споживачів після загибелі |
| Свідчення | [results/web-o4.4-faults.json](results/web-o4.4-faults.json) |
| Висновок | Ефект, стан операції, позначка й сповіщення фіксуються разом, а зовнішню дію захищає ключ постачальника, тому аварія між ними дає повтор без другого розблокування. Ціна – затримка до перерозподілу частин групи після аварії обробника |

**Перекіс у звіті (DPC О4.4, Д4.1, Д4.2)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О4.4. Гарячий ключ `airport` (42 % рядків) спричиняє перекіс у стадії з'єднання з перетасуванням; AQE з поділом перекошених частин з'єднання його зменшує |
| Версія й умови | спільні умови; набір `history_big` (10^7 рядків, 200 МБ), 16 частин, 2 виконавці × 2 ядра. Змінюється лише варіант з'єднання; дані, частини, ресурси однакові |
| Відтворення | Команда з таблиці вище: кожен варіант – `POST /v1/reports/main/refresh {"dataset": "history_big", "broadcast": …, "skew": …}`, потім `GET /v1/reports/main` (звірка з еталоном) і `GET /v1/reports/main/plan` (план і метрики задач із REST API інтерфейсу координатора) |
| Прогноз (до запуску) | Початковий варіант: одна задача з'єднання отримає ≈ 42 % рядків, тобто ≈ 4.2 млн при медіані ≈ 0.3 млн, і триватиме в кілька разів довше за медіану. AQE поділить цю частину на кілька задач: найдовша скоротиться в 2–3 рази, а загальний час – менше, бо лишається читання 200 МБ. Соління – подібно, але з більшою медіаною (сіль розкидає й рядки інших ключів). Розсилання довідника (40 рядків) прибере перетасування великої таблиці, і перекосу не буде |
| Вимірювання | таблиця нижче (медіани 3 запусків) |
| Свідчення | [results/dpc-o4.4-skew.json](results/dpc-o4.4-skew.json), плани `results/dpc-o4.4-plan-*.txt` |
| Висновок | Перекіс підтверджено метриками: 15.6× записів і 5.8× часу в одній задачі. AQE і соління зменшили найдовшу задачу в 2.9 і 2.0 раза, але загальний час – лише на 8 % і 3 %: значну частину займає читання й запуск задачі. Для довідника з 40 рядків найкраще розсилання – тоді перекіс у з'єднанні не виникає взагалі. Звіт однаковий з еталоном у всіх варіантах |

| варіант | задача, с | задач у стадії з'єднання | найдовша / медіана, мс | записів: максимум / медіана |
|---|---|---|---|---|
| перетасування, без усунення | 27.95 | 16 | 7 885 / 1 360 | 4 647 063 / 298 097 |
| перетасування + AQE skew join | 25.79 | 20 | 2 750 / 1 425 | 1 189 658 / 371 835 |
| перетасування + соління (16 солей) | 27.11 | 16 | 3 956 / 1 628 | 1 383 840 / 560 177 |
| розсилання довідника | 21.75 | – (з'єднання в стадії читання: 5 задач по 2.46 млн рядків) | – | – |

**Втрата виконавця (DPC О4.5)**

| Поле | Зміст |
|---|---|
| Пункт і твердження | О4.5. Якщо під час обчислення завершити виконавця Spark, задача все одно завершується, а звіт збігається з еталоном |
| Відтворення | `uv run experiments/dpc_executor_loss.py`: запуск звіту на `history_big` з перетасуванням; коли в інтерфейсі координатора (:4040) з'являється активна стадія з 16 задачами, сценарій чекає 1 с і виконує `docker compose kill spark-worker-2` (поза Docker – `pkill -9 -n -f CoarseGrainedExecutorBackend`); далі чекає стану й читає виконавців із сервера історії |
| Прогноз | Задачі втраченого виконавця й результати перетасування, що зберігались на ньому, будуть обчислені повторно (нова спроба стадії); задача завершиться довше звичайного; звіт не зміниться |
| Вимірювання | виконавець 1 завершено на 21.2 с (`Command exited with code 137`), вузол запустив виконавця 2; стадії 2 (читання) і 4 (з'єднання) мають спробу 1; задача `done` за 31.1 с (без відмови – 28 с); звірка – збіг 280 груп |
| Свідчення | [results/dpc-o4.5-executor-loss.json](results/dpc-o4.5-executor-loss.json) |
| Висновок | Spark відновлює втрачене за родоводом даних: повторює задачі й стадії, чиї вихідні дані зникли разом із виконавцем. Результат пишеться в новий каталог і публікується лише після успіху, тож читач не бачить частково записаного звіту |

**Поступове оновлення (Web О6.4)**

| Поле | Зміст |
|---|---|
| Питання | Чи переживуть користувачі заміну екземплярів по одному під навантаженням? |
| Очікування | технічних помилок (`5xx`, обрив) 0: nginx знімає екземпляр за `/ready` і повторює ідемпотентні запити на інший; WebSocket закривається 1012 і клієнт дочитує стрічку |
| Умови | 8 користувачів без пауз, перелік авто, бронювання з ключем, скасування; заміна app-a → app-b → gateway-a → gateway-b; 10 с до й після заміни |
| Вимірювання | N → N+1: 18 778 запитів, 0 технічних, 997 × `409` (авто вже зайняте – предметна відповідь), закриття WebSocket `[1012, 1012]`, 71 сповіщення, пропущених 0. N+1 → N+1: 23 482, 0, 1 257, `[1012]`, 91, 0 |
| Свідчення | [results/web-rolling/lab5-to-lab6.json](results/web-rolling/lab5-to-lab6.json), [results/web-rolling/lab6-to-lab6.json](results/web-rolling/lab6-to-lab6.json) |
| Висновок | Заміна по одному з плавною зупинкою не видна користувачам як помилка; на час заміни вся робота йде через один екземпляр, тож пропускна здатність падає приблизно вдвічі на кілька секунд (видно в `timeline`) |

**Межа відкату (Web О6.1)**

| Поле | Зміст |
|---|---|
| Питання | До якого кроку можна повернути попередню версію без втрати даних? |
| Очікування | до увімкнення прапорця – можна; поки є відкриті застраховані оренди – ні; після звуження – ні |
| Умови | стадії A (розширення), B (заповнення), C (стара версія бронює й скасовує), D (прапорець увімкнено, застрахована оренда, прапорець вимкнено, стара версія завершує), E (звуження, стара версія завершує) |
| Вимірювання | A–C: старі записи коректні, заповнення прибрало NULL. D: `flags off` попередив про відкриту застраховану оренду; стара версія завершила її з `amount_minor = 1800` і `insurance_minor = NULL` – частку страхування (≥ 100) втрачено. E: стара версія – `500` (обмеження `NOT NULL` / `CHECK`), нова – `200` |
| Свідчення | [results/web-rollback/summary.json](results/web-rollback/summary.json) |
| Висновок | Безпечна межа відкату – до першої застрахованої оренди; далі спершу вимикається прапорець і дочікуються завершення застрахованих оренд, а звуження – лише коли повернення до N більше не планується |

**Пауза координатора (DPC О6.3)**

| Поле | Зміст |
|---|---|
| Питання | Чи зможе власник, що «заснув» із командою, записати після того, як роль узяв інший? |
| Очікування | роль переходить не пізніше TTL (5 с); пізній запис старого покоління відхиляє ресурс |
| Умови | `LEASE_TTL_S=5`, пауза власника 9 с, 3 повтори; власник перевіряє оренду до затримки `LOCK_DELAY_MS` і пише після неї – так пауза може припасти на середину команди |
| Вимірювання | роль перейшла за 4.29, 4.89, 3.80 с; у 2 з 3 пауз старий власник надіслав запис після реєстрації нового покоління – обидва `409 stale-generation`, записані в історію як відхилені; у 1 пауза припала між командами. Перевірка історії: 148 операцій, 134 прийняті блокування, порушень 0 |
| Свідчення | [results/dpc-coordinator/summary.json](results/dpc-coordinator/summary.json) |
| Висновок | Оренда etcd дає одного власника лише «з погляду etcd»: процес на паузі цього не знає. Безпеку дає перевірка покоління на самому ресурсі в тій самій транзакції, що й запис |

**Точність (DPC О2.2, Д2.1, Д2.4)**

| метод | n | похибка | межа | err(n)/err(2n) |
|---|---|---|---|---|
| midpoint | 64 | 9.758·10⁻³ | 7.81·10⁻² | 3.995 |
| midpoint | 128 | 2.440·10⁻³ | 1.95·10⁻² | 3.999 |
| midpoint | 256 | 6.101·10⁻⁴ | 4.88·10⁻³ | 4.000 |
| trapezoid | 256 | −1.220·10⁻³ | 9.77·10⁻³ | 4.000 |
| simpson | 128 | −1.271·10⁻⁶ | 1.02·10⁻⁵ | 15.978 |
| simpson | 256 | −7.944·10⁻⁸ | 6.36·10⁻⁷ | 15.994 |

| сумування (1 процес) | n = 10^7 | n = 2·10^7 | час при 2·10^7, с |
|---|---|---|---|
| послідовне | 2.44·10⁻¹⁴ | 4.02·10⁻¹⁴ | 1.52 |
| попарне | 3.65·10⁻¹⁵ | 9.47·10⁻¹⁶ | 3.07 |
| компенсоване (Кехен) | 3.92·10⁻¹⁵ | 9.47·10⁻¹⁶ | 3.40 |

Мале n (16–256): похибка методу на багато порядків більша за округлення, тож відношення err(n)/err(2n) показує
порядок: 4 для прямокутників і трапецій (h²), 16 для Сімпсона (h⁴); трапеції мають протилежний знак і вдвічі більшу
похибку, як і передбачає формула. Велике n: при послідовному сумуванні похибка росте з n (округлення накопичується),
а попарне й Кехен лишають лише похибку методу, що зменшується вчетверо (3.9·10⁻¹⁵ → 9.5·10⁻¹⁶) – удвічі довше.
Поділ на p процесів сам частково діє як попарне сумування: при p = 4 послідовна похибка 1.8·10⁻¹⁴ замість 4.0·10⁻¹⁴.

## 8. Межі гарантій і керовані відмови

> Інваріант зони перевірено на одному процесі `api` з 4 обробниками, 20 командами й 3 запусками на режим, а в ЛР3 –
> із задачами Ray у кількох процесах двох вузлів (3 запуски); обидва вузли Ray працювали на одній машині.
> Процес `api` не перезапускався: черга живе в пам'яті, тож після аварії незавершені команди отримують `failed`,
> а не обробляються повторно (О1.1 цього не вимагає). Час `/health` виміряно на тій самій машині, без мережевих
> затримок між вузлами.

> Гонку бронювання Web перевірено 5 × 20 одночасними запитами напряму на обидва екземпляри. Ідемпотентність
> гарантує одну оренду на ключ, поки ключ не прострочений (24 год) і повтор надсилає той самий користувач з тим самим
> тілом; новий ключ на повтор – уже нова операція. Втрату відповіді перевірено одним місцем відмови – після `COMMIT`;
> аварія до `COMMIT` відкочує все й не перевірялась окремо. `409 in-progress` перевірено, утримуючи блокування ключа
> зі сценарію, а не повільним запитом.

> Розрахунок DPC: результати 1, 2 і 4 процесів збігаються з еталоном у межах 1e-6; час виміряно на одній ВМ з 4 ядрами,
> де ті самі ядра ділять PostgreSQL і сервіси, тож S_p залежить від фонового навантаження (розкид до 0.34 с).
> Аварію процесу пулу не відтворювали: запит тоді отримує `500 compute-failed`, а результату немає. Результати
> зберігаються в пам'яті `api` (останні 100) і після перезапуску зникають.

> Задачі Ray (ЛР3): повтор перевірено для загибелі процесу виконавця (системна відмова) і для повторної доставки
> того самого ефекту, зокрема 10 одночасних. Загибель цілого вузла Ray чи `api` під час задачі не відтворювалась.
> Черга ЛР1 живе в пам'яті `api`: після перезапуску незавершені команди отримують `failed`; якщо задача, подана до
> перезапуску, все ж доставить ефект, приймач запише рішення й стан `done` (ефект буде один). Сесії Web і лічильник
> спроб входу – у базі; токен у cookie передається по HTTP без TLS (навчальний стенд), `COOKIE_SECURE=on` – для HTTPS.

> Довга операція Web (ЛР4): відмови перевірено в двох місцях – до надсилання публікатором і між відповіддю
> симулятора й `COMMIT` обробника (17 запусків), повторну доставку того самого повідомлення й 6 с недоступності
> симулятора – у `check_lab4.py`. Загибель публікатора після підтвердження брокера (дубль у темі з тим самим id)
> окремо не відтворювалась: її покриває та сама позначка обробника. Порядок подій однієї оренди гарантовано для
> одного публікатора; кілька публікаторів зі `SKIP LOCKED` можуть його переставити. Без Д4.4 карантину немає:
> несумісне повідомлення пропускається з записом у журнал, а постійна недоступність симулятора тримає операцію в
> `running` і затримує інші події тієї самої частини теми.

> Звіт DPC (ЛР4): Spark, Kafka й сервіси працювали на одній машині з 4 ядрами, тож час задач включає конкуренцію з
> іншими процесами; виміряно по 3 запуски на варіант. Еталон рахується в api за ~0.5 с на 2·10^5 рядків і
> ~14 с на 10^7 (кешується до зміни файлів). Втрату виконавця перевірено одним запуском; загибель координатора задачі
> (spark-runner) не відтворювалась – тоді запуск отримає `failed`, а опубліковано лишиться попередній звіт.

> Сповіщення Web (ЛР5): доставку двом шлюзам перевірено на одній машині з одним брокером Kafka; зупинку шлюзу – для
> одного шлюзу й для обох разом (знімок клієнта). Гарантія «нічого не пропущено» – лише через стрічку: повідомлення в
> черзі з'єднання губиться під час зупинки шлюзу, а клієнт дочитує його з історії. Повільного клієнта (Д5.6) не
> досліджено: черга з'єднання обмежена (`WS_BUFFER = 256`, переповнення – 1013), але межу не вимірювали. Квиток і
> сесія – у спільній базі; сигнал виходу йде через outbox і публікатор, тож закриття з'єднань запізнюється на час
> публікації (0.2 с у досліді), а якщо тема недоступна – до 15 с (перевірка сесій шлюзом).

> Потік DPC (ЛР5): задача працювала в режимі `local[2]`, а не на кластері, на наборі 2 400 подій; дублі усуваються лише
> в межах горизонту 5 хв (копія, що прийде пізніше, буде врахована). Запізнілі події, відкинуті межею, не потрапляють
> у панель ніколи – їх видно лише як різницю з `/v1/panel/batch`. Пакетний розрахунок читає всю тему в пам'ять `api`
> (для навчального обсягу). Відновлення перевірено одним запуском із двома відмовами драйвера; загибель виконавця
> всередині мікропакета не відтворювалась окремо (Spark повторює задачі так само, як у О4.5).

> Зміна й оновлення Web (ЛР6): поступове оновлення перевірено на одній машині, сервіси – процеси поза Docker, заміна –
> `SIGTERM` і запуск нового процесу (у compose те саме робить `rolling-update.sh`); навантаження – 8 користувачів, по
> одному прогону на напрям. nginx переносить на інший екземпляр запит, якщо з'єднання не встановилось, а
> ідемпотентний – і після `502`/`503`; `POST`, уже переданий екземпляру, не повторює (для цього – ключ ідемпотентності); запит, що вже виконується довше за `GRACEFUL_TIMEOUT_S` (20 с), буде обірвано. Межа відкату
> перевірена для однієї зміни (страхування); стару версію запускати, поки є відкриті застраховані оренди, не можна –
> `flags off` про це попереджає, але не забороняє.

> Координація DPC (ЛР6): один вузол etcd (його відмова зупиняє зміну власника, але не відгороджування – воно в базі);
> два координатори на одній машині; паузу імітовано `SIGSTOP` 9 с при TTL 5 с, 3 повтори. Між перевіркою оренди й
> записом власник може втратити роль – це й ловить перевірка покоління на ресурсі. Режим `FENCING=off` діє лише на
> зоні `fence-test` і лише для порівняльного досліду.

| Керована відмова | Місце | Як увімкнути | Запис журналу | Відновлення |
|---|---|---|---|---|
| `after_commit_before_response` (Web О2.3) | `idempotency.run`, одразу після `COMMIT` транзакції бронювання | `docker compose exec -T app-a touch /faults/after_commit_before_response` (так робить `web_lost_response.py`) | `{"event": "fault.hit", "place": "after_commit_before_response", "instance": "app-a"}` | Docker перезапускає процес; прапорець забрано, оренду лишає бронюванням або скасовує сценарій |
| `publisher_before_send` (Web О4.4) | `publisher.publish_batch`: порцію `outbox` взято під блокування, нічого не надіслано | `docker compose exec -T publisher touch /faults/publisher_before_send` (так робить `web_unlock_faults.py`) | `{"event": "fault.hit", "place": "publisher_before_send", "instance": "publisher"}` | Docker перезапускає публікатор; транзакцію відкочено, рядки надсилаються знову з тими самими id |
| `after_external_before_commit` (Web О4.4) | `worker.process_unlock`: після остаточної відповіді симулятора, до транзакції результату | `docker compose exec -T worker touch /faults/after_external_before_commit` | `{"event": "fault.hit", "place": "after_external_before_commit", "instance": "worker"}` | Docker перезапускає обробник; зміщення не підтверджено – подія надходить знову, симулятор повертає збережений результат за ключем |
| втрата виконавця Spark (DPC О4.5) | будь-яка стадія задачі звіту | `docker compose kill spark-worker-2` (так робить `dpc_executor_loss.py`); повернути – `docker compose start spark-worker-2` | у журналі координатора: `Lost executor … exited with code 137`, `Resubmitting … stage` | Spark повторює задачі й стадії втраченого виконавця на інших |
| `stream_after_sink_before_commit` (DPC О5.4) | `stream.write_batch`: транзакцію приймача зафіксовано, мікропакет ще не позначено в контрольній точці | `docker compose run --rm --entrypoint touch stream /faults/stream_after_sink_before_commit` (так робить `dpc_stream.py recovery`) | `fault.hit stream_after_sink_before_commit` у журналі драйвера | перезапуск із тієї самої контрольної точки: той самий `batch_id` надходить удруге, `panel_batch.deliveries = 2`, рядки не пишуться |
| `kill -9` драйвера потоку (DPC О5.4) | будь-який мікропакет | `docker compose kill stream` (у досліді – `docker kill stream-rec`); повернути – `docker compose up -d stream` | у журналі немає завершення; `panel_run.restarts + 1` після старту | Spark дочитує зміщення з контрольної точки й повторює незавершений мікропакет |
| зупинка шлюзу (Web О5.3) | gateway-a під час доставки | `docker compose kill gateway-a`; повернути – `docker compose up -d gateway-a` | `ws.closed` не записується; клієнт бачить розрив | клієнт підключається знову (через nginx – до живого шлюзу) і дочитує пропущене з `GET /v1/me/notifications?after=` |
| `after_effect_before_ack` (DPC О3.4) | `ray_tasks.start_rental`, після відповіді приймача й до повернення результату задачі | `docker compose exec -T api touch /faults/after_effect_before_ack` (так робить `dpc_ray_fault.py`) | `{"event": "fault.hit", "place": "after_effect_before_ack", "instance": "ray-head"}` у журналі вузла Ray | Ray повторює задачу в новому процесі (`max_retries=3`); приймач повертає збережене рішення |

## 9. Внесок учасників

Роботу розподілено порівну: кожен виконав частину обох курсів.

| Учасник | Реалізовані пункти й виконані досліди |
|---|---|
| Володимир Нагорнюк | ЛР1: Web О1.2, О1.3, О1.4 – схема БД, контракт, транзакція бронювання; DPC О1.2, О1.3 – обмежена черга, пул обробників; дослід «Заповнена черга». ЛР2: Web О2.2, О2.3, Д2.4 – ключі ідемпотентності, втрачена відповідь, If-Match; DPC О2.1, О2.3, Д2.1 – паралельне інтегрування, прискорення, Сімпсон; досліди «Втрачена відповідь», «Прискорення». ЛР3: Web О3.1, Д3.3 – сесії, паролі, обмеження спроб входу; DPC О3.1, О3.3 – задачі Ray, приймач ефекту; дослід «Останні авто зони в режимі Ray». ЛР4: Web О4.1, О4.2, Д4.1 – асинхронна операція, outbox і публікатор, CloudEvents; DPC О4.2, О4.4, Д4.1 – задача Spark, план і перекіс, соління; дослід «Перекіс у звіті». ЛР5: Web О5.1, О5.2 – квитки, шлюзи, сигнал виходу; DPC О5.2, О5.5, Д5.1 – потокова задача, панель, пакетний розрахунок, другий профіль; спільний сценарій Web → DPC; досліди «Два шлюзи», «Межі вікон і пакетне порівняння». ЛР6: Web О6.1, О6.2, Д6.1 – страхування оренди (розширення, заповнення, прапорець, звуження), сумісність версій і подій, запис рішення; DPC О6.3, Д6.3 – історія й перевірка інваріанту, запис рішення; досліди «Межа відкату», «Сумісність версій», «Пауза координатора» |
| Владислав Даценко | ЛР1: Web О1.1, О1.6, О1.7 – модель області, nginx і журнал, вебклієнт; DPC О1.1, О1.4 – приймання команд, захист ресурсу зони; дослід «Останні авто зони». ЛР2: Web О2.1, О2.4, Д2.5 – гонка через два екземпляри, повтори в клієнті, повторне скасування; DPC О2.2, О2.4, Д2.4 – точність, спільна сума, способи сумування; досліди «Двоє на одне авто через обидва екземпляри», «Спільна сума», «Точність». ЛР3: Web О3.2, О3.3, О3.4 – доступ до об'єктів, функція персоналу, CORS і Origin, клієнт; DPC О3.2, О3.4, Д3.3 – межа задач, відмова виконавця, ключ ідемпотентності; досліди «Межа задач Ray», «Відмова виконавця Ray». ЛР4: Web О4.3, О4.4, О4.5 – обробник і симулятор, відновлення після відмов, клієнт; DPC О4.1, О4.3, О4.5, Д4.2, Д4.3 – дані Parquet, еталон, втрата виконавця, розсилання довідника, атомарна публікація; досліди «Відмови довгої операції», «Втрата виконавця». ЛР5: Web О5.3, О5.4, Д5.5 – стрічка й відновлення, клієнт, контрольні сигнали; DPC О5.1, О5.3, О5.4 – генератор і дублі, запізнення, відновлення з контрольної точки; досліди «Дублі», «Запізнення», «Відновлення». ЛР6: Web О6.3, О6.4 – готовність і плавна зупинка, поступове оновлення; DPC О6.1, О6.2 – координатори з орендою etcd, перевірка покоління на ресурсі; досліди «Плавна зупинка», «Поступове оновлення», «Відгороджування на ресурсі» |

### Використані бібліотеки

Точні версії залежностей зафіксовані у файлах `web/server/uv.lock` і `dpc/api/uv.lock`.

| Бібліотека | Для чого використана | Місце застосування |
|---|---|---|
| FastAPI, Pydantic | HTTP-маршрути й перевірка тіл запитів | `web/server/app/rentals.py`, `cars.py`; `dpc/api/app/rental_starts.py` |
| psycopg 3 (+ pool) | з'єднання з PostgreSQL, транзакції, `FOR UPDATE`, advisory-блокування ключа | ті самі файли. Правила бронювання й старту реалізовані кодом проєкту |
| `asyncio` зі стандартної бібліотеки Python | обмежена черга й очікування обробників | `dpc/api/app/rental_starts.py` |
| `concurrent.futures`, `multiprocessing` зі стандартної бібліотеки | пул процесів, спільна змінна й блокування для досліду О2.4. Поділ, методи, сумування й об'єднання – код проєкту | `dpc/api/app/compute.py`, `integral.py` |
| `hashlib.scrypt`, `secrets`, `hmac` зі стандартної бібліотеки | хеш пароля із сіллю, випадковий токен сесії, порівняння за сталий час. Правила входу, сесій і доступу – код проєкту | `web/server/app/users.py` |
| Starlette `CORSMiddleware` (у складі FastAPI) | відповіді CORS і `OPTIONS` для переліку походжень. Перевірку `Origin` / `Sec-Fetch-Site` написано в проєкті | `web/server/app/main.py`, `browser.py` |
| Ray 2.59 | кластер, задачі й їх повтор після загибелі виконавця. Межа задач, приймач і захист від повтору – код проєкту | `dpc/api/app/ray_tasks.py`, `rental_starts.py` |
| httpx | сценарії перевірки й дослідів; доставка результату задачі приймачу; звернення обробника до симулятора, api – до spark-runner | `experiments/`, `dpc/api/app/ray_tasks.py`, `web/server/app/worker.py`, `dpc/api/app/reports.py` |
| Apache Kafka 4.3, aiokafka | брокер подій; виробник з `acks=all` і споживач із ручним підтвердженням зміщення (тонкі обгортки каркаса `broker.py`). Outbox, позначки обробника й повтори – код проєкту | `web/server/app/publisher.py`, `worker.py` |
| симулятор зовнішньої системи з комплекту курсу | «сервіс авто» з картки, налаштований змінними `SIM_*` | `web/tools/external-sim/` |
| Apache Spark 4.2 (PySpark), запускач задач і генератор історії з комплекту курсу | пакетна задача DataFrame, AQE; спосіб з'єднання, соління, публікація, стовпці C08 – код проєкту | `dpc/spark/jobs/report.py`, `dpc/tools/generator/` |
| WebSocket у FastAPI/Starlette, uvicorn (`websockets`) | приймання з'єднань шлюзу, ping/pong протоколу (`--ws-ping-interval`). Квиток, реєстр з'єднань, доставка, закриття 1008 – код проєкту | `web/server/app/gateway.py` |
| Spark Structured Streaming, конектор Kafka | джерело Kafka, межа часу подій, вікна, `dropDuplicatesWithinWatermark`, контрольна точка, `foreachBatch`. Приймач з обліком мікропакетів, пакетний розрахунок – код проєкту | `dpc/spark/jobs/stream.py`, `dpc/api/app/panel.py` |
| websockets (сценарії) | клієнт стрічки в сценаріях перевірки | `experiments/ws_feed.py` |
| etcd 3.6 (шлюз JSON v3 через httpx) | оренда з TTL, підтримка, транзакція «створити, якщо ключа немає»; номер покоління – `create_revision` ключа. Перевірка покоління на ресурсі, історія й її перевірка – код проєкту | `dpc/coordinator/main.py`, `dpc/api/app/coordination.py` |
| uvicorn `Server` (підклас) | приймання `SIGTERM` і плавна зупинка з'єднань; затримка зі станом «не готовий», закриття WebSocket 1012 і лічильник запитів – код проєкту | `web/server/app/serve.py`, `lifecycle.py`, `gateway.py` |
| pyarrow, `zoneinfo` + tzdata | читання Parquet порціями й місцевий час зони для еталона без Spark | `dpc/api/app/reports.py` |
