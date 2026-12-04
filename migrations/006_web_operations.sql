-- Частина Web, ЛР4: довга операція «перевірка посвідчення й розблокування», таблиця вихідних
-- подій (Transactional Outbox), позначки «обробник – подія» і сповіщення користувачу.

-- О4.1: асинхронна операція. Створюється маршрутом POST /v1/rentals/{id}/unlocks разом із
-- подією unlock.requested в одній транзакції; кінцевий стан записує обробник події.
CREATE TABLE operation (
  id           text PRIMARY KEY,                    -- ключ постачальника = id операції
  user_id      text NOT NULL REFERENCES app_user (id),
  kind         text NOT NULL CHECK (kind IN ('unlock')),
  rental_id    text NOT NULL REFERENCES rental (id),
  status       text NOT NULL DEFAULT 'pending'
                 CHECK (status IN ('pending', 'running', 'succeeded', 'failed')),
  version      integer NOT NULL DEFAULT 1 CHECK (version > 0),
  attempts     integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),  -- звернень до постачальника
  result       jsonb,                               -- succeeded: що зроблено
  error        jsonb,                               -- failed: причина {code, reason}
  created_at   timestamptz NOT NULL DEFAULT now(),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  CHECK (status <> 'succeeded' OR result IS NOT NULL),
  CHECK (status <> 'failed' OR error IS NOT NULL)
);

-- одна незавершена операція розблокування на оренду: друга з новим ключем – 409
CREATE UNIQUE INDEX operation_one_open_per_rental ON operation (rental_id) WHERE status IN ('pending', 'running');
CREATE INDEX operation_user_recent ON operation (user_id, created_at DESC);

-- О4.2: таблиця вихідних подій. Рядок пишеться в тій самій транзакції, що й предметна зміна;
-- публікатор читає порції FOR UPDATE SKIP LOCKED і ставить published_at лише після
-- підтвердження брокера. Повторна публікація надсилає той самий id.
CREATE TABLE outbox (
  seq            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,  -- порядок запису
  id             uuid NOT NULL UNIQUE,              -- стабільний id події (CloudEvents id)
  type           text NOT NULL,                     -- rental.created, unlock.requested, rental.started
  entity_type    text NOT NULL,
  entity_id      text NOT NULL,                     -- ключ повідомлення Kafka
  entity_version integer NOT NULL,
  occurred_at    timestamptz NOT NULL DEFAULT now(),
  data           jsonb NOT NULL,
  published_at   timestamptz
);

CREATE INDEX outbox_unpublished ON outbox (seq) WHERE published_at IS NULL;

-- О4.3: позначка «обробник – подія». Пишеться в ТІЙ САМІЙ транзакції, що й ефект обробника;
-- первинний ключ – пара, а не глобальна позначка «хтось обробив».
CREATE TABLE processed_message (
  handler      text NOT NULL,
  event_id     uuid NOT NULL,
  processed_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (handler, event_id)
);

-- Сповіщення користувачу (записує обробник; доставка наживо й стрічка – ЛР5).
CREATE TABLE notification (
  id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  user_id     text NOT NULL REFERENCES app_user (id),
  type        text NOT NULL,                        -- car.unlocked, unlock.rejected
  data        jsonb NOT NULL,
  source_event uuid NOT NULL,                       -- подія, яка його спричинила
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (type, source_event)                       -- третій рубіж: одне сповіщення на подію
);

CREATE INDEX notification_user_recent ON notification (user_id, id DESC);
