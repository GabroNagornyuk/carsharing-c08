"""C08, частина DPC, ЛР6: ресурс координованої ролі «служба віддаленого блокування після оренди».

Координатори (dpc/coordinator, сервіси coordinator-a і coordinator-b) обирають власника ролі через
оренду etcd; покоління – create_revision ключа ролі /roles/car-lock (ревізія etcd, а не час чи
випадкове число). Цей модуль – сторона РЕСУРСУ: саме тут перевіряється покоління (О6.2), а не в
координаторі.

  POST /v1/coordinator/generations  – новий власник реєструє своє покоління: приймається лише покоління,
                                      більше за поточне зареєстроване (FOR UPDATE рядка role_owner);
  POST /v1/car-locks                – захищений запис «команда блокування авто після оренди». В ОДНІЙ
                                      транзакції: поточне зареєстроване покоління (FOR SHARE) -> перевірка
                                      «покоління запиту = зареєстроване» -> запис car_lock -> рядок історії.
                                      Застаріле або незареєстроване – 409 і рядок історії accepted=false.
                                      FENCING=off (лише дослід О6.3 на окремих даних) – без перевірки;
  GET  /v1/car-locks/pending        – завершені оренди без команди блокування, авто яких не взяв інший водій;
  GET  /v1/coordinator              – власник ролі й покоління в etcd + зареєстроване на ресурсі;
  GET  /v1/history                  – історія операцій ресурсу;
  GET  /v1/history/check            – інваріант: після реєстрації нового покоління не прийнято жодного
                                      запису старого; не заблоковано авто, яке вже в іншій оренді.

scope: main – основні дані; fence-test – окрема тестова зона (experiments/dpc_fencing.py).
"""

import base64
import json
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, Query
from pydantic import BaseModel, ConfigDict, Field

from . import auth, config, db
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])

ROLE = "car-lock"
ID = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9._:-]+$")]
SCOPE = Annotated[str, Field(pattern=r"^[a-z0-9-]{1,32}$")]


def role_key(scope: str) -> str:
    """Ключ ролі в etcd: основні дані – /roles/car-lock, тестова зона – /roles/car-lock/<scope>."""
    return f"/roles/{ROLE}" if scope == "main" else f"/roles/{ROLE}/{scope}"


class Registration(BaseModel):
    model_config = ConfigDict(extra="forbid")
    owner: ID
    generation: int = Field(gt=0)
    scope: SCOPE = "main"


class LockCommand(BaseModel):
    model_config = ConfigDict(extra="forbid")
    rental_id: ID
    car_id: ID
    owner: ID
    generation: int = Field(gt=0)
    scope: SCOPE = "main"


async def _history(conn: Any, **row: Any) -> int:
    cur = await conn.execute(
        """
        INSERT INTO role_history (scope, role, op, owner, generation, registered_generation, rental_id, car_id,
                                  car_in_rental, fencing, accepted, reason)
        VALUES (%(scope)s, %(role)s, %(op)s, %(owner)s, %(generation)s, %(registered_generation)s, %(rental_id)s,
                %(car_id)s, %(car_in_rental)s, %(fencing)s, %(accepted)s, %(reason)s)
        RETURNING id
        """,
        {"role": ROLE, "rental_id": None, "car_id": None, "car_in_rental": None, "reason": None,
         "fencing": config.FENCING, **row},
    )
    return (await cur.fetchone())["id"]


@router.post("/coordinator/generations")
async def register(body: Registration) -> Any:
    async with db.connection() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO role_owner (scope, role, generation, owner) VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING",
            (body.scope, ROLE, body.generation, body.owner))
        cur = await conn.execute("SELECT * FROM role_owner WHERE scope = %s AND role = %s FOR UPDATE",
                                 (body.scope, ROLE))
        current = await cur.fetchone()
        base = {"scope": body.scope, "op": "register", "owner": body.owner, "generation": body.generation,
                "registered_generation": current["generation"]}
        if current["generation"] == body.generation and current["owner"] == body.owner:
            await conn.execute(
                "INSERT INTO role_generation (scope, role, generation, owner) VALUES (%s, %s, %s, %s)"
                " ON CONFLICT DO NOTHING", (body.scope, ROLE, body.generation, body.owner))
            hid = await _history(conn, **base, accepted=True)
        elif body.generation > current["generation"]:
            await conn.execute(
                "UPDATE role_owner SET generation = %s, owner = %s, registered_at = now() WHERE scope = %s AND role = %s",
                (body.generation, body.owner, body.scope, ROLE))
            await conn.execute(
                "INSERT INTO role_generation (scope, role, generation, owner) VALUES (%s, %s, %s, %s)",
                (body.scope, ROLE, body.generation, body.owner))
            hid = await _history(conn, **base, accepted=True)
        else:
            await _history(conn, **base, accepted=False, reason="stale-generation")
            log("generation.rejected", scope=body.scope, owner=body.owner, generation=body.generation,
                registered=current["generation"])
            raise Problem(409, "stale-generation", "A newer generation is registered",
                          f"generation {body.generation} <= registered {current['generation']}",
                          registered_generation=current["generation"])
    log("generation.registered", scope=body.scope, owner=body.owner, generation=body.generation, history_id=hid)
    return {"scope": body.scope, "role": ROLE, "owner": body.owner, "generation": body.generation, "history_id": hid}


@router.post("/car-locks")
async def lock_car(body: LockCommand) -> Any:
    async with db.connection() as conn, conn.transaction():
        cur = await conn.execute("SELECT generation, owner FROM role_owner WHERE scope = %s AND role = %s FOR SHARE",
                                 (body.scope, ROLE))
        current = await cur.fetchone()
        registered = current["generation"] if current else None
        cur = await conn.execute(
            "SELECT EXISTS (SELECT 1 FROM rental_start_effect WHERE car_id = %s AND command_id <> %s"
            " AND ended_at IS NULL) AS taken", (body.car_id, body.rental_id))
        taken = (await cur.fetchone())["taken"]
        base = {"scope": body.scope, "op": "lock", "owner": body.owner, "generation": body.generation,
                "registered_generation": registered, "rental_id": body.rental_id, "car_id": body.car_id,
                "car_in_rental": taken}
        if config.FENCING and registered != body.generation:
            reason = "unregistered-generation" if registered is None or body.generation > registered else "stale-generation"
            hid = await _history(conn, **base, accepted=False, reason=reason)
            log("lock.rejected", reason=reason, owner=body.owner, generation=body.generation, registered=registered,
                rental_id=body.rental_id, car_id=body.car_id, history_id=hid)
            # рядок історії відхиленого запису має лишитися: відповідь 409 після COMMIT
            rejected = Problem(409, reason, "Generation is not the registered one",
                               f"generation {body.generation}, registered {registered}",
                               registered_generation=registered)
        else:
            rejected = None
            cur = await conn.execute(
                "INSERT INTO car_lock (scope, rental_id, car_id, generation, owner) VALUES (%s, %s, %s, %s, %s)"
                " ON CONFLICT DO NOTHING RETURNING locked_at",
                (body.scope, body.rental_id, body.car_id, body.generation, body.owner))
            inserted = await cur.fetchone()
            if inserted is None:  # ту саму оренду вже заблоковано – повтор нічого не змінює
                return {"rental_id": body.rental_id, "car_id": body.car_id, "accepted": True, "duplicate": True}
            hid = await _history(conn, **base, accepted=True)
    if rejected is not None:
        raise rejected
    log("lock.accepted", owner=body.owner, generation=body.generation, rental_id=body.rental_id, car_id=body.car_id,
        car_in_rental=taken, fencing=config.FENCING, history_id=hid)
    return {"rental_id": body.rental_id, "car_id": body.car_id, "accepted": True, "duplicate": False,
            "generation": body.generation, "history_id": hid, "car_in_rental": taken}


@router.get("/car-locks/pending")
async def pending(scope: Annotated[str, Query(pattern=r"^[a-z0-9-]{1,32}$")] = "main",
                  limit: Annotated[int, Query(ge=1, le=100)] = 20) -> dict[str, Any]:
    """Завершені оренди без команди блокування; авто, яке вже взяв інший водій, не блокується.
    main – усі зони, крім тестової fence-test; інший scope – лише зона з такою назвою."""
    async with db.connection() as conn:
        cur = await conn.execute(
            """
            SELECT e.command_id AS rental_id, e.car_id, e.zone_id, e.ended_at FROM rental_start_effect e
            WHERE e.ended_at IS NOT NULL
              AND (CASE WHEN %(scope)s = 'main' THEN e.zone_id <> 'fence-test' ELSE e.zone_id = %(scope)s END)
              AND NOT EXISTS (SELECT 1 FROM car_lock l WHERE l.scope = %(scope)s AND l.rental_id = e.command_id)
              AND NOT EXISTS (SELECT 1 FROM rental_start_effect o WHERE o.car_id = e.car_id
                              AND o.command_id <> e.command_id AND o.ended_at IS NULL)
            ORDER BY e.ended_at LIMIT %(limit)s
            """,
            {"scope": scope, "limit": limit},
        )
        rows = await cur.fetchall()
    return {"scope": scope, "items": [{**r, "ended_at": r["ended_at"].isoformat()} for r in rows]}


async def _etcd_role(scope: str) -> dict[str, Any] | None:
    key = base64.b64encode(role_key(scope).encode()).decode()
    async with httpx.AsyncClient(timeout=2) as c:
        r = await c.post(f"{config.ETCD_URL}/v3/kv/range", content=json.dumps({"key": key}))
        r.raise_for_status()
    kvs = r.json().get("kvs", [])
    if not kvs:
        return None
    return {"owner": base64.b64decode(kvs[0].get("value", "")).decode(),
            "generation": int(kvs[0]["create_revision"]), "lease": kvs[0].get("lease")}


@router.get("/coordinator")
async def coordinator(scope: Annotated[str, Query(pattern=r"^[a-z0-9-]{1,32}$")] = "main") -> dict[str, Any]:
    """owner і generation – з etcd (хто зараз тримає оренду ролі); registered_* – покоління, яке приймає ресурс."""
    try:
        role = await _etcd_role(scope)
        etcd_error = None
    except (httpx.HTTPError, ValueError) as exc:
        role, etcd_error = None, type(exc).__name__
    async with db.connection() as conn:
        cur = await conn.execute("SELECT generation, owner, registered_at FROM role_owner WHERE scope = %s AND role = %s",
                                 (scope, ROLE))
        reg = await cur.fetchone()
    return {
        "role": ROLE, "scope": scope, "key": role_key(scope),
        "owner": role["owner"] if role else None,
        "generation": role["generation"] if role else None,
        "registered_owner": reg["owner"] if reg else None,
        "registered_generation": reg["generation"] if reg else None,
        "registered_at": reg["registered_at"].isoformat() if reg else None,
        "lease_ttl_s": config.LEASE_TTL_S, "fencing": config.FENCING,
        **({"etcd_error": etcd_error} if etcd_error else {}),
    }


def _history_json(r: dict[str, Any]) -> dict[str, Any]:
    return {**r, "at": r["at"].isoformat()}


@router.get("/history")
async def history(scope: Annotated[str, Query(pattern=r"^[a-z0-9-]{1,32}$")] = "main",
                  after: Annotated[int, Query(ge=0)] = 0,
                  limit: Annotated[int, Query(ge=1, le=1000)] = 200) -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute(
            "SELECT * FROM role_history WHERE scope = %s AND id > %s ORDER BY id LIMIT %s", (scope, after, limit))
        rows = await cur.fetchall()
    return {"scope": scope, "items": [_history_json(r) for r in rows],
            "next_after": rows[-1]["id"] if rows else after}


@router.get("/history/check")
async def history_check(scope: Annotated[str, Query(pattern=r"^[a-z0-9-]{1,32}$")] = "main",
                        after: Annotated[int, Query(ge=0)] = 0) -> dict[str, Any]:
    """Одна перевірка історії (О6.3): проходимо операції за порядком id (порядок фіксації в одній базі)
    і тримаємо найбільше покоління, зареєстроване ДО кожного запису.
      stale-accepted        – прийнято запис покоління, меншого за вже зареєстроване новіше;
      unregistered-accepted – прийнято запис покоління, яке ще не реєструвалося;
      locked-car-in-rental  – прийнято блокування авто, яке вже взяв новий водій (порушення предметного інваріанта).
    after – оцінювати лише записи з id > after (окремий прогін досліду); реєстрації враховуються всі.
    """
    async with db.connection() as conn:
        cur = await conn.execute("SELECT * FROM role_history WHERE scope = %s ORDER BY id", (scope,))
        rows = await cur.fetchall()
    latest = 0
    registered: set[int] = set()
    violations: list[dict[str, Any]] = []
    accepted = rejected = 0
    for r in rows:
        if r["op"] == "register":
            if r["accepted"]:
                latest = max(latest, r["generation"])
                registered.add(r["generation"])
            continue
        if r["id"] <= after:
            continue
        if not r["accepted"]:
            rejected += 1
            continue
        accepted += 1
        if r["generation"] not in registered:
            violations.append({"kind": "unregistered-accepted", "history_id": r["id"], "generation": r["generation"]})
        elif r["generation"] < latest:
            violations.append({"kind": "stale-accepted", "history_id": r["id"], "generation": r["generation"],
                               "latest_registered": latest, "owner": r["owner"], "car_id": r["car_id"]})
        if r["car_in_rental"]:
            violations.append({"kind": "locked-car-in-rental", "history_id": r["id"], "car_id": r["car_id"],
                               "rental_id": r["rental_id"], "owner": r["owner"]})
    return {"scope": scope, "ok": not violations, "operations": len(rows), "locks_accepted": accepted,
            "locks_rejected": rejected, "latest_registered": latest or None, "violations": violations}
