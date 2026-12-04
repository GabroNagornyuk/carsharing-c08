"""Вихідні події (ЛР4 Web, О4.2) у форматі CloudEvents 1.0 (Д4.1).

add() пише подію в таблицю outbox ТИМ САМИМ з'єднанням і в тій самій транзакції, що й
предметна зміна: або є і зміна, і подія, або немає нічого. У брокер запит нічого не надсилає –
це робить окремий процес publisher.py.

Повідомлення Kafka – структурований режим CloudEvents (тіло – увесь конверт JSON,
content-type application/cloudevents+json). Обов'язкові атрибути specversion, id, source, type;
необов'язкові subject, time, datacontenttype; розширення entitytype, entityid, entityversion
(імена розширень – лише малі латинські літери й цифри). Ключ повідомлення – entityid.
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
    topic: str = "domain-events",
) -> str:
    """topic (ЛР5): domain-events – предметні події; notifications – сповіщення й сигнал виходу для шлюзів."""
    event_id = str(uuid.uuid4())  # стабільний: створюється один раз тут, публікатор лише читає
    await conn.execute(
        """
        INSERT INTO outbox (id, type, entity_type, entity_id, entity_version, data, topic)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        """,
        (event_id, type_, entity_type, entity_id, entity_version, Jsonb(data), topic),
    )
    return event_id


def cloudevent(row: dict[str, Any]) -> dict[str, Any]:
    """Рядок outbox -> конверт CloudEvents 1.0."""
    occurred: datetime = row["occurred_at"]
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
    }


REQUIRED = ("specversion", "id", "source", "type")


def parse(raw: dict[str, Any]) -> dict[str, Any]:
    """Перевірка вхідного конверта обробником: без обов'язкових атрибутів подія не приймається."""
    missing = [name for name in REQUIRED if not raw.get(name)]
    if missing or raw.get("specversion") != "1.0":
        raise ValueError(f"not a CloudEvents 1.0 event: missing {missing or 'specversion=1.0'}")
    return raw
