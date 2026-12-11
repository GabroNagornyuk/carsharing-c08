"""Координатор ролі «служба віддаленого блокування після оренди» (ЛР6 DPC), сервіси coordinator-a і
coordinator-b: `python main.py`. Лише стандартна бібліотека.

О6.1 – роль через оренду etcd:
  1. оренда (lease) з TTL = LEASE_TTL_S (5 с);
  2. ключ ролі /roles/car-lock створюється з цією орендою лише тоді, коли його немає – одна транзакція
     etcd: compare CREATE_REVISION(key) == 0 -> put(key, INSTANCE, lease);
  3. оренда продовжується кожні TTL/3 (окремий потік); якщо продовжити не вдалося довше за TTL або etcd
     відповів TTL = 0 – роль утрачено: запис негайно припиняється, координатор знову стає кандидатом;
  4. покоління – create_revision ключа ролі (ревізія etcd: кожне нове захоплення – більше число);
     новий власник реєструє його на ресурсі (POST /v1/coordinator/generations) і надсилає з кожним
     записом – перевіряє його РЕСУРС (dpc/api/app/coordination.py), а не координатор;
  5. без ролі – опитування ключа кожні CANDIDATE_POLL_S (0,2 с); ключ зник (оренда спливла або
     власник відкликав її під час зупинки) – нова спроба.
Робота власника: завершені оренди без блокування (GET /v1/car-locks/pending) -> «команда авто»
(LOCK_DELAY_MS, імітація звернення до сервісу авто) -> POST /v1/car-locks з поколінням. 409 від ресурсу
означає, що зареєстровано новіше покоління: роль утрачено.

SIGTERM (docker compose stop) – оренда відкликається (revoke), і інший координатор отримує роль одразу,
а не через TTL. Пауза (docker compose pause) – оренда спливає через TTL, роль бере інший; після
unpause старий власник може ще встигнути надіслати запис зі старим поколінням – його відхиляє ресурс (О6.3).
"""

import json
import os
import signal
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime
from typing import Any

from etcd import Etcd, b64

INSTANCE = os.environ.get("INSTANCE", "coordinator")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
API_URL = os.environ.get("API_URL", "http://localhost:8000").rstrip("/")
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
LEASE_TTL_S = int(os.environ.get("LEASE_TTL_S", "5"))
ROLE_KEY = os.environ.get("ROLE_KEY", "/roles/car-lock")
SCOPE = os.environ.get("SCOPE", "main")
LOCK_DELAY_MS = int(os.environ.get("LOCK_DELAY_MS", "500"))
LOCK_POLL_S = float(os.environ.get("LOCK_POLL_S", "1"))
CANDIDATE_POLL_S = float(os.environ.get("CANDIDATE_POLL_S", "0.2"))

stop = threading.Event()


def log(event: str, **fields: object) -> None:
    line = {
        "time": datetime.now(UTC).isoformat(timespec="milliseconds"),
        "instance": INSTANCE,
        "event": event,
    }
    sys.stdout.write(json.dumps({**line, **fields}, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def api(method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    request = urllib.request.Request(
        API_URL + path, method=method, data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": f"Bearer {API_TOKEN}", "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=5) as reply:
            return reply.status, json.loads(reply.read() or b"{}")
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}")


class Leadership:
    """Одна каденція власника: оренда, покоління, потік продовження."""

    def __init__(self, client: Etcd, lease: str, generation: int) -> None:
        self.client = client
        self.lease = lease
        self.generation = generation
        self.lost = threading.Event()
        self.last_renewed = time.monotonic()
        self.thread = threading.Thread(target=self._keepalive, daemon=True)
        self.thread.start()

    def _keepalive(self) -> None:
        while not self.lost.is_set() and not stop.is_set():
            time.sleep(LEASE_TTL_S / 3)
            try:
                ttl = self.client.keepalive(self.lease)
            except OSError as exc:
                if time.monotonic() - self.last_renewed > LEASE_TTL_S:
                    self.give_up("keepalive-failed", error=type(exc).__name__)
                continue
            if ttl <= 0:  # оренда вже спливла (наприклад, процес стояв на паузі довше за TTL)
                self.give_up("lease-expired")
            else:
                self.last_renewed = time.monotonic()

    def give_up(self, reason: str, **fields: object) -> None:
        if not self.lost.is_set():
            self.lost.set()
            log("role.lost", reason=reason, generation=self.generation, **fields)

    def valid(self) -> bool:
        """Локальна оцінка «я ще власник». Вона може бути хибною (пауза процесу) – тому покоління
        перевіряє ресурс, а ця перевірка лише зменшує кількість марних записів."""
        return not self.lost.is_set() and time.monotonic() - self.last_renewed < LEASE_TTL_S


def try_acquire(client: Etcd) -> Leadership | None:
    lease = client.grant(LEASE_TTL_S)
    reply = client.txn(
        compare=[{"key": b64(ROLE_KEY), "target": "CREATE", "create_revision": "0", "result": "EQUAL"}],
        success=[{"request_put": {"key": b64(ROLE_KEY), "value": b64(INSTANCE), "lease": lease}}],
    )
    if not reply.get("succeeded"):
        client.revoke(lease)
        return None
    current = client.get(ROLE_KEY)
    if current is None or current["value"] != INSTANCE:  # оренда встигла спливти – рідко, пробуємо знову
        return None
    return Leadership(client, lease, current["create_revision"])


def work(leader: Leadership) -> None:
    """Власник: блокування авто після завершених оренд, кожен запис – з поколінням."""
    while leader.valid() and not stop.is_set():
        status, page = api("GET", f"/v1/car-locks/pending?scope={SCOPE}&limit=20")
        for task in page.get("items", []) if status == 200 else []:
            if not leader.valid() or stop.is_set():
                return
            # «команда авто»: рішення вже прийнято. Якщо процес зупиниться тут (пауза довша за TTL), після
            # відновлення запис піде зі старим поколінням – саме його й має відхилити ресурс (О6.3)
            time.sleep(LOCK_DELAY_MS / 1000)
            status, reply = api("POST", "/v1/car-locks", {
                "rental_id": task["rental_id"], "car_id": task["car_id"], "owner": INSTANCE,
                "generation": leader.generation, "scope": SCOPE})
            if status == 409:
                log("lock.rejected", generation=leader.generation, rental_id=task["rental_id"],
                    car_id=task["car_id"], reason=reply.get("type", "").rsplit("/", 1)[-1],
                    registered_generation=reply.get("registered_generation"))
                leader.give_up("fenced-by-resource", registered_generation=reply.get("registered_generation"))
                return
            if status == 200:
                log("lock.accepted", generation=leader.generation, rental_id=task["rental_id"], car_id=task["car_id"],
                    duplicate=reply.get("duplicate"))
            else:
                log("lock.error", status=status, rental_id=task["rental_id"])
        stop.wait(LOCK_POLL_S)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    client = Etcd(ETCD_URL)

    while not stop.is_set():
        try:
            client.get("/health-probe")
            break
        except OSError:
            time.sleep(1)
    log("coordinator.started", lease_ttl_s=LEASE_TTL_S, key=ROLE_KEY, scope=SCOPE)

    candidate_since = time.monotonic()
    while not stop.is_set():
        leader = None
        try:
            leader = try_acquire(client)
            if leader is None:
                stop.wait(CANDIDATE_POLL_S)
                continue
            log("role.acquired", generation=leader.generation, waited_s=round(time.monotonic() - candidate_since, 3))
            status, reply = api("POST", "/v1/coordinator/generations",
                                {"owner": INSTANCE, "generation": leader.generation, "scope": SCOPE})
            if status != 200:
                leader.give_up("registration-rejected", status=status, detail=reply.get("detail"))
            else:
                log("generation.registered", generation=leader.generation, history_id=reply.get("history_id"))
                work(leader)
                if not leader.lost.is_set() and not leader.valid():
                    leader.give_up("lease-not-renewed")
        except (OSError, ValueError, KeyError) as exc:  # etcd або api недоступні – пробуємо знову
            log("coordinator.error", error=type(exc).__name__, detail=str(exc)[:200])
            if leader is not None:
                leader.give_up("error")
            stop.wait(1)
        finally:
            if leader is not None:
                leader.lost.set()
                if stop.is_set():  # коректна зупинка: віддаємо роль одразу, не чекаючи TTL
                    try:
                        client.revoke(leader.lease)
                        log("role.released", generation=leader.generation)
                    except OSError:
                        pass
                candidate_since = time.monotonic()

    log("coordinator.stopped")


if __name__ == "__main__":
    main()
