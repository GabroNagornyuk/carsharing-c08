-- Частина Web, ЛР5: квитки WebSocket, стрічка сповіщень із позиціями, тема вихідних подій.

-- О5.2: таблиця вихідних подій отримує тему Kafka. Сповіщення й сигнал виходу йдуть у
-- notifications (ключ – id користувача), предметні події – як і раніше в domain-events.
ALTER TABLE outbox ADD COLUMN topic text NOT NULL DEFAULT 'domain-events'
  CHECK (topic IN ('domain-events', 'notifications'));

-- О5.3: позиція сповіщення в стрічці користувача. Позицію видає рядок notification_feed під
-- блокуванням рядка (UPDATE ... RETURNING) у транзакції запису сповіщення: наступна транзакція
-- того самого користувача чекає на COMMIT попередньої, тому зафіксовані позиції завжди
-- утворюють суцільний префікс 1..N і читання after= не може пропустити пізніше зафіксований запис.
CREATE TABLE notification_feed (
  user_id       text PRIMARY KEY REFERENCES app_user (id) ON DELETE CASCADE,
  last_position bigint NOT NULL CHECK (last_position >= 0)
);

ALTER TABLE notification ADD COLUMN position bigint;
UPDATE notification n SET position = s.p
FROM (SELECT id, row_number() OVER (PARTITION BY user_id ORDER BY id) AS p FROM notification) s
WHERE s.id = n.id;
INSERT INTO notification_feed (user_id, last_position)
SELECT user_id, max(position) FROM notification GROUP BY user_id;
ALTER TABLE notification ALTER COLUMN position SET NOT NULL;
ALTER TABLE notification ADD CONSTRAINT notification_user_position UNIQUE (user_id, position);
DROP INDEX notification_user_recent;

-- О5.1: одноразовий квиток підключення, строк дії 30 с. Зберігається лише sha256 квитка
-- й сесія, з якої його видано: вихід із сесії закриває її з'єднання (код 1008).
CREATE TABLE ws_ticket (
  ticket_hash  text PRIMARY KEY,                       -- sha256(квиток), hex
  user_id      text NOT NULL REFERENCES app_user (id) ON DELETE CASCADE,
  session_hash text NOT NULL REFERENCES session (token_hash) ON DELETE CASCADE,
  created_at   timestamptz NOT NULL DEFAULT now(),
  expires_at   timestamptz NOT NULL,
  used_at      timestamptz,                            -- одноразовість: шлюз ставить під час підключення
  used_by      text,                                   -- який шлюз прийняв з'єднання
  CHECK (expires_at > created_at)
);

CREATE INDEX ws_ticket_expires ON ws_ticket (expires_at);
