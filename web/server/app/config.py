"""Settings from environment variables (compose.yaml, .env); one image runs every process."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "local")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 2000)

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
GROUP_ID = os.environ.get("GROUP_ID", INSTANCE)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
EXTERNAL_URL = os.environ.get("EXTERNAL_URL", "http://localhost:8090")
FLAGS_URL = os.environ.get("FLAGS_URL", "http://localhost:8099")
OIDC_ISSUER = os.environ.get("OIDC_ISSUER", "http://localhost:8180/realms/project")
OIDC_INTERNAL_URL = os.environ.get("OIDC_INTERNAL_URL", OIDC_ISSUER)
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")
# CORS: адреси клієнта через кому; localhost і 127.0.0.1 – різні Origin для браузера
CLIENT_ORIGINS = [o.strip() for o in CLIENT_ORIGIN.split(",") if o.strip()]

OTEL_ENABLED = os.environ.get("OTEL_ENABLED", "off") == "on"
OTEL_ENDPOINT = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")

# experiment modes: what each value changes is yours to write
INVARIANT_MODE = os.environ.get("INVARIANT_MODE", "protected")
RATE_LIMIT_PER_MIN = _int("RATE_LIMIT_PER_MIN", 120)
JWT_REVOCATION = os.environ.get("JWT_REVOCATION", "on") == "on"

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://example.edu/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")

# C08 Каршеринг: тривалість бронювання до розблокування (навчальне припущення картки)
HOLD_MINUTES = _int("HOLD_MINUTES", 15)

# ЛР2 Web, О2.2: строк дії ключа ідемпотентності й прибирання прострочених ключів порціями
IDEMPOTENCY_TTL_H = _int("IDEMPOTENCY_TTL_H", 24)
IDEMPOTENCY_CLEANUP_S = _float("IDEMPOTENCY_CLEANUP_S", 60.0)
IDEMPOTENCY_CLEANUP_BATCH = _int("IDEMPOTENCY_CLEANUP_BATCH", 500)

# ЛР3 Web: сесія в cookie (О3.1), обмеження спроб входу (Д3.3)
SESSION_TTL_MIN = _int("SESSION_TTL_MIN", 60)
COOKIE_SECURE = os.environ.get("COOKIE_SECURE", "off") == "on"  # on – лише для HTTPS
LOGIN_MAX_FAILURES = _int("LOGIN_MAX_FAILURES", 5)
LOGIN_WINDOW_MIN = _int("LOGIN_WINDOW_MIN", 15)

# ЛР4 Web: довга операція, таблиця вихідних подій і обробник
OPERATION_RETRY_AFTER_S = _int("OPERATION_RETRY_AFTER_S", 2)  # Retry-After у 202 і GET /v1/operations/{op}
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "domain-events")
OUTBOX_BATCH = _int("OUTBOX_BATCH", 100)          # подій в одній порції публікатора
OUTBOX_POLL_S = _float("OUTBOX_POLL_S", 0.2)      # пауза, коли неопублікованих подій немає
EXTERNAL_ROUTE = os.environ.get("EXTERNAL_ROUTE", "/unlock")  # маршрут симулятора «сервіс авто»
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 12.0)       # симулятор відповідає за 2–8 с
EXTERNAL_RETRY_MAX_S = _float("EXTERNAL_RETRY_MAX_S", 10.0)   # найдовша пауза між повторами при 503/тайм-ауті

# ЛР5 Web: квиток WebSocket, шлюзи, передавання старту оренди в DPC
WS_TICKET_TTL_S = _int("WS_TICKET_TTL_S", 30)            # строк дії одноразового квитка (О5.1)
WS_TICKET_MARGIN_S = _float("WS_TICKET_MARGIN_S", 2.0)   # запас: шлюз приймає квиток лише перші TTL − 2 с
WS_SESSION_CHECK_S = _float("WS_SESSION_CHECK_S", 15.0)  # шлюз перевіряє, чи сесії з'єднань ще чинні
WS_BUFFER = _int("WS_BUFFER", 256)                       # повідомлень у черзі одного з'єднання
HEARTBEAT_S = _float("HEARTBEAT_S", 20.0)                # Д5.5: період ping (менший за proxy_read_timeout 60 с)
NOTIFICATIONS_TOPIC = os.environ.get("NOTIFICATIONS_TOPIC", "notifications")
DPC_URL = os.environ.get("DPC_URL", "http://localhost:8000")   # сервіс DPC (спільний проєкт)
DPC_TOKEN = os.environ.get("DPC_TOKEN", "dev-token")
DPC_RETRY_MAX_S = _float("DPC_RETRY_MAX_S", 10.0)

# ЛР6 Web: заповнення порціями (О6.1) і коректне завершення (О6.3)
BACKFILL_BATCH = _int("BACKFILL_BATCH", 500)            # рядків в одній транзакції заповнення
BACKFILL_PAUSE_S = _float("BACKFILL_PAUSE_S", 0.05)     # пауза між порціями
DRAIN_DELAY_S = _float("DRAIN_DELAY_S", 2.0)            # після SIGTERM: /ready = 503, а запити ще приймаються
GRACEFUL_TIMEOUT_S = _float("GRACEFUL_TIMEOUT_S", 20.0) # скільки чекати на розпочаті запити після закриття сокета
GATEWAY_DRAIN_S = _float("GATEWAY_DRAIN_S", 5.0)        # шлюз закриває з'єднання кодом 1012 поступово за стільки секунд
HANDLER_DRAIN_S = _float("HANDLER_DRAIN_S", 15.0)       # обробник дочікується поточної події перед виходом
