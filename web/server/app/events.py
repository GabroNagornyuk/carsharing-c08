"""Вихідні події (ЛР4 Web, О4.2) у форматі CloudEvents 1.0 (Д4.1).

add() пише подію в таблицю outbox ТИМ САМИМ з'єднанням і в тій самій транзакції, що й
предметна зміна: або є і зміна, і подія, або немає нічого. У брокер запит нічого не надсилає –
це робить окремий процес publisher.py.

Повідомлення Kafka – структурований режим CloudEvents (тіло – увесь конверт JSON,
content-type application/cloudevents+json). Обов'язкові атрибути specversion, id, source, type;
необов'язкові subject, time, datacontenttype; розширення entitytype, entityid, entityversion
(імена розширень – лише малі латинські літери й цифри). Ключ повідомлення – entityid.

ЛР6, О6.2: версія схеми даних – атрибут dataschema (urn:carsharing-c08:<type>:v<N>). Подія без
dataschema – попередньої схеми (v1): її записала попередня версія сервера (стовпець data_version NULL).
Обробник читає версію через schema_version() і приймає обидві.
"""

import uuid
from datetime import datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

SOURCE = "/carsharing-c08/web"
CONTENT_TYPE = "application/cloudevents+json; charset=utf-8"


async def add(
    conn: AsyncConnection, type_: str, entity_type: str, entity_id: str, entity_version: int, data: dict[str, Any],
    topic: str = "domain-events", data_version: int | None = None,
) -> str:
    """topic (ЛР5): domain-events – предметні події; notifications – сповіщення й сигнал виходу для шлюзів.
    data_version (ЛР6): версія схеми data; None – схема без змін від попередньої версії (v1)."""
    event_id = str(uuid.uuid4())  # стабільний: створюється один раз тут, публікатор лише читає
    await conn.execute(
        """
        INSERT INTO outbox (id, type, entity_type, entity_id, entity_version, data, topic, data_version)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (event_id, type_, entity_type, entity_id, entity_version, Jsonb(data), topic, data_version),
    )
    return event_id


def cloudevent(row: dict[str, Any]) -> dict[str, Any]:
    """Рядок outbox -> конверт CloudEvents 1.0."""
    occurred: datetime = row["occurred_at"]
    schema = {"dataschema": f"{SCHEMA_PREFIX}{row['type']}:v{row['data_version']}"} if row.get("data_version") else {}
    return {
        "specversion": "1.0",
        "id": str(row["id"]),
        "source": SOURCE,
        "type": row["type"],
        "subject": row["entity_id"],
        "time": occurred.isoformat().replace("+00:00", "Z"),
        "datacontenttype": "application/json",
        "entitytype": row["entity_type"],
        "entityid": row["entity_id"],
        "entityversion": row["entity_version"],
        "data": row["data"],
        **schema,
    }


SCHEMA_PREFIX = "urn:carsharing-c08:"


def schema_version(event: dict[str, Any]) -> int:
    """Версія схеми data вхідної події: з dataschema (…:v2 -> 2); без атрибута – 1 (попередня схема)."""
    schema = event.get("dataschema") or ""
    _, _, version = schema.rpartition(":v")
    return int(version) if schema.startswith(SCHEMA_PREFIX) and version.isdigit() else 1


REQUIRED = ("specversion", "id", "source", "type")


def parse(raw: dict[str, Any]) -> dict[str, Any]:
    """Перевірка вхідного конверта обробником: без обов'язкових атрибутів подія не приймається."""
    missing = [name for name in REQUIRED if not raw.get(name)]
    if missing or raw.get("specversion") != "1.0":
        raise ValueError(f"not a CloudEvents 1.0 event: missing {missing or 'specversion=1.0'}")
    return raw
