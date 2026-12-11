# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28"]
# ///
"""ЛР6 DPC, О6.2/О6.3 – той самий сценарій старого власника на окремих тестових даних, із перевіркою
покоління і без неї: uv run experiments/dpc_fencing.py

Дані – тестова зона fence-test (міграція 902) і окремий ключ ролі /roles/car-lock/fence-test у тому самому
etcd; два «координатори» (fence-a, fence-b) відтворює сам сценарій через ту саму оренду etcd, тож
порядок подій точно відомий:
  1. оренда R1 авто X завершується (DPC: старт -> done -> завершення);
  2. fence-a отримує роль (lease TTL 2 с, транзакція «ключа немає»), покоління gA = create_revision,
     реєструє gA на ресурсі й бере команду «заблокувати X після R1»; далі – «пауза»: оренду не продовжує;
  3. оренда спливає; fence-b отримує роль, gB > gA, реєструє gB;
  4. новий водій бере X: оренда R2 (старт -> done), X знову в оренді;
  5. fence-a «прокидається» й надсилає запис зі старим поколінням gA.
Захист (FENCING=on, типово): 409 stale-generation, X не заблоковано, /v1/history/check -> ok.
Без захисту (FENCING=off у api, лише для досліду: `FENCING=off docker compose up -d api`): запис
прийнято, X заблоковано посеред оренди R2 – /v1/history/check показує stale-accepted і locked-car-in-rental.
Режим визначається з GET /v1/coordinator (fencing). Результат – results/dpc-fencing/<on|off>.json.
"""

import base64
import json
import sys
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

sys.path.insert(0, str(Path(__file__).parent))
from common import DPC, DPC_AUTH  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
ETCD = __import__("os").environ.get("ETCD_URL", "http://localhost:2379")
SCOPE = "fence-test"
KEY = f"/roles/car-lock/{SCOPE}"
ZONE = "fence-test"
failures = 0


def b64(s: str) -> str:
    return base64.b64encode(s.encode()).decode()


def check(name: str, ok: bool, info: object = "") -> None:
    global failures
    failures += 0 if ok else 1
    print(f"{'PASS' if ok else 'FAIL'}  {name}" + (f"  ({info})" if info and not ok else ""))


def etcd(path: str, body: dict[str, Any]) -> dict[str, Any]:
    r = httpx.post(ETCD + path, json=body, timeout=5)
    r.raise_for_status()
    return r.json()


def acquire(owner: str, ttl: int) -> tuple[str, int]:
    """Роль через оренду: ключ створюється лише якщо його немає; покоління – create_revision."""
    lease = etcd("/v3/lease/grant", {"TTL": ttl})["ID"]
    for _ in range(100):
        reply = etcd("/v3/kv/txn", {
            "compare": [{"key": b64(KEY), "target": "CREATE", "create_revision": "0", "result": "EQUAL"}],
            "success": [{"request_put": {"key": b64(KEY), "value": b64(owner), "lease": lease}}]})
        if reply.get("succeeded"):
            kv = etcd("/v3/kv/range", {"key": b64(KEY)})["kvs"][0]
            return lease, int(kv["create_revision"])
        time.sleep(0.2)  # ключ ще тримає інший власник – чекаємо, поки оренда спливе
    raise RuntimeError("role was not acquired")


def rental(c: httpx.Client, car: str) -> str:
    cid = f"fence-{uuid.uuid4().hex[:10]}"
    r = c.post("/v1/rental-starts", json={"command_id": cid, "car_id": car, "driver_id": "u-driver-2", "zone": ZONE},
               headers={"Idempotency-Key": f"k-{cid}"})
    r.raise_for_status()
    for _ in range(100):
        if c.get(f"/v1/rental-starts/{cid}").json()["state"] in ("done", "rejected", "failed"):
            break
        time.sleep(0.2)
    return cid


def main() -> None:
    log: list[str] = []

    def say(text: str) -> None:
        print("  " + text)
        log.append(text)

    with httpx.Client(base_url=DPC, headers=DPC_AUTH, timeout=10) as c:
        fencing = c.get("/v1/coordinator", params={"scope": SCOPE}).json()["fencing"]
        print(f"режим: {'із перевіркою покоління (FENCING=on)' if fencing else 'БЕЗ перевірки покоління (FENCING=off)'}")
        start_id = c.get("/v1/history", params={"scope": SCOPE, "limit": 1000, "after": 0}).json()
        while start_id["items"]:  # останній id історії цієї зони – перевіряємо лише записи цього прогону
            start_id = c.get("/v1/history", params={"scope": SCOPE, "limit": 1000, "after": start_id["next_after"]}).json()
        after = start_id["next_after"]
        car = f"car-fence-{uuid.uuid4().hex[:6]}"
        r1 = rental(c, car)
        c.post(f"/v1/rental-starts/{r1}/end").raise_for_status()
        say(f"1. оренда {r1} авто {car} завершена")

        lease_a, gen_a = acquire("fence-a", ttl=2)
        c.post("/v1/coordinator/generations", json={"owner": "fence-a", "generation": gen_a, "scope": SCOPE}).raise_for_status()
        task = next(t for t in c.get("/v1/car-locks/pending", params={"scope": SCOPE, "limit": 100}).json()["items"]
                    if t["rental_id"] == r1)
        say(f"2. fence-a: роль, покоління {gen_a} зареєстроване; взяв команду «заблокувати {task['car_id']}»; пауза")

        lease_b, gen_b = acquire("fence-b", ttl=10)  # чекає, поки оренда fence-a спливе (~2 с)
        reg = c.post("/v1/coordinator/generations", json={"owner": "fence-b", "generation": gen_b, "scope": SCOPE})
        say(f"3. оренда fence-a спливла; fence-b: роль, покоління {gen_b} зареєстроване ({reg.status_code})")

        r2 = rental(c, car)
        say(f"4. новий водій узяв {car}: оренда {r2} триває")

        late = c.post("/v1/car-locks", json={"rental_id": r1, "car_id": car, "owner": "fence-a",
                                             "generation": gen_a, "scope": SCOPE})
        say(f"5. fence-a прокинувся й надіслав запис із поколінням {gen_a}: {late.status_code} {late.json().get('type', '')}")
        chk = c.get("/v1/history/check", params={"scope": SCOPE, "after": after}).json()
        say(f"   /v1/history/check: ok={chk['ok']}, порушення: {[v['kind'] for v in chk['violations']]}")

        if fencing:
            check("із захистом: запис старого покоління відхилено (409)", late.status_code == 409, late.text)
            check("із захистом: інваріант історії виконано", chk["ok"], chk)
        else:
            check("без захисту: запис старого покоління ПРИЙНЯТО", late.status_code == 200, late.text)
            kinds = {v["kind"] for v in chk["violations"]}
            check("без захисту: перевірка історії показує порушення (stale-accepted, locked-car-in-rental)",
                  not chk["ok"] and {"stale-accepted", "locked-car-in-rental"} <= kinds, chk)
        etcd("/v3/lease/revoke", {"ID": lease_b})
        c.post(f"/v1/rental-starts/{r2}/end")
    out = ROOT / "results/dpc-fencing"
    out.mkdir(parents=True, exist_ok=True)
    name = "on" if fencing else "off"
    (out / f"{name}.json").write_text(json.dumps({"fencing": fencing, "steps": log, "late_write": late.json(),
                                                  "history_check": chk}, ensure_ascii=False, indent=2))
    print(f"\n{'OK' if not failures else f'FAILURES: {failures}'} – results/dpc-fencing/{name}.json")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
