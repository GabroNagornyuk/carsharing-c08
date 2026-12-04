"""Власні стовпці історії оренд C08 для generate_history.py (--extend columns.c08.py).

Кожна функція отримує номер рядка n, генератор rnd (лише його – набір відтворюваний) і вже
побудовані стовпці row. Тарифи класів – ті самі, що й у демоданих Web (migrations/900_seed.sql):
копійки за хвилину й за кілометр. Сума – ціле число копійок: звіт і еталон збігаються точно.
"""

import math
import random
from typing import Any

TARIFF = {"economy": (450, 300), "comfort": (650, 400), "business": (990, 600)}  # (за хв, за км)


def zone_name(n: int, _rnd: random.Random, _row: dict[str, Any]) -> str:
    """Рядок 0 довідника генератор замінює гарячим ключем airport."""
    return "Аеропорт Бориспіль" if n == 0 else f"Зона {n}"


def car_id(_n: int, rnd: random.Random, row: dict[str, Any]) -> str:
    """Парк: 60 авто на зону; номер авто – у межах зони."""
    return f"car-{row['zone_id']}-{rnd.randrange(60):03d}"


def minutes(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    """Тривалість оренди, хв: здебільшого 10–60, довгий хвіст; з аеропорту їздять довше (у місто)."""
    mean = 55 if row["zone_id"] == "airport" else 30
    return max(1, min(24 * 60, 5 + int(-math.log(1 - rnd.random()) * mean)))


def km(_n: int, rnd: random.Random, row: dict[str, Any]) -> int:
    """Пробіг: середня швидкість 15–45 км/год."""
    return int(row["minutes"] * rnd.uniform(15, 45) / 60)


def amount_minor(_n: int, _rnd: random.Random, row: dict[str, Any]) -> int:
    per_min, per_km = TARIFF[row["car_class"]]
    return row["minutes"] * per_min + row["km"] * per_km
