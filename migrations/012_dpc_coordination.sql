-- Частина DPC (ЛР6): координована роль «служба віддаленого блокування після оренди» (car-lock).
--
-- Власника ролі обирають координатори через оренду etcd; покоління – create_revision ключа ролі в
-- etcd (зростає з кожним новим захопленням). Ресурс (ця база) приймає захищений запис – команду
-- блокування авто – лише з поточним ЗАРЕЄСТРОВАНИМ поколінням. Перевірка покоління, запис команди
-- й рядок історії – в одній транзакції (О6.2).
--
-- scope – набір даних: main – основні дані, fence-test – окрема тестова зона досліду без захисту (О6.3).

-- Поточне зареєстроване покоління ролі. Реєстрація – UPDATE цього рядка (FOR UPDATE), запис
-- команди читає його FOR SHARE: нова реєстрація чекає завершення розпочатого запису й навпаки.
CREATE TABLE role_owner (
  scope          text NOT NULL,
  role           text NOT NULL,
  generation     bigint NOT NULL CHECK (generation > 0),
  owner          text NOT NULL,
  registered_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, role)
);

-- Усі зареєстровані покоління (для перевірки історії).
CREATE TABLE role_generation (
  scope          text NOT NULL,
  role           text NOT NULL,
  generation     bigint NOT NULL CHECK (generation > 0),
  owner          text NOT NULL,
  registered_at  timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, role, generation)
);

-- Захищений запис: команда блокування авто після оренди. Одна команда на оренду.
CREATE TABLE car_lock (
  scope       text NOT NULL,
  rental_id   text NOT NULL,
  car_id      text NOT NULL,
  generation  bigint NOT NULL,
  owner       text NOT NULL,
  locked_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (scope, rental_id)
);

-- Історія операцій ресурсу: реєстрації поколінь і спроби запису, прийняті й відхилені.
-- registered_generation – поточне зареєстроване покоління в момент операції (у тій самій транзакції);
-- car_in_rental – авто в цей момент уже в іншій незавершеній оренді (новий водій).
CREATE TABLE role_history (
  id                     bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  scope                  text NOT NULL,
  role                   text NOT NULL,
  at                     timestamptz NOT NULL DEFAULT clock_timestamp(),
  op                     text NOT NULL CHECK (op IN ('register', 'lock')),
  owner                  text NOT NULL,
  generation             bigint NOT NULL,
  registered_generation  bigint,
  rental_id              text,
  car_id                 text,
  car_in_rental          boolean,
  fencing                boolean NOT NULL,
  accepted               boolean NOT NULL,
  reason                 text
);

CREATE INDEX role_history_scope ON role_history (scope, id);
