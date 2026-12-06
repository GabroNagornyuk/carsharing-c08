# /// script
# requires-python = ">=3.12"
# dependencies = ["httpx>=0.28", "psycopg[binary]>=3.2", "aiokafka>=0.12", "websockets>=15"]
# ///
"""Перевірки ЛР5 обох частин і наскрізного сценарію Web → DPC: uv run experiments/check_lab5.py

Спершу – перевірки ЛР1–ЛР4 (check_lab4.py), далі – ЛР5. --only-lab5 – лише ЛР5.
Web: квиток і Origin, чужі сповіщення, вихід (1008), два шлюзи, повтор не застосовується, стрічка
й межа, сповіщення між підпискою й межею, зупинка шлюзу під час доставки, контрольні сигнали.
DPC: панель лише з фіналізованих вікон, потік = пакетний розрахунок, результати дослідів
experiments/dpc_stream.py (дублі, запізнення, відновлення). Спільний проєкт: бронювання ->
розблокування -> старт у DPC (rented + 1) -> завершення -> rented − 1.
Зупинка шлюзу: типово `docker compose kill gateway-a` / `up -d`; поза Docker – GATEWAY_KILL / GATEWAY_START.
"""

import argparse
import asyncio
import hashlib
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import httpx
import psycopg
import websockets

sys.path.insert(0, str(Path(__file__).parent))
import check_lab1 as lab1  # noqa: E402
from common import DB, DPC, DPC_AUTH, WEB, idem, login  # noqa: E402
from ws_feed import ORIGIN, Feed, inject, ticket, ws_url  # noqa: E402

check = lab1.check
created = lab1.created
ROOT = Path(__file__).resolve().parent.parent
GW = {"gateway-a": os.environ.get("GATEWAY_A_URL", "http://localhost:8091"),
      "gateway-b": os.environ.get("GATEWAY_B_URL", "http://localhost:8092")}
KILL = os.environ.get("GATEWAY_KILL", "docker compose kill {name}")
START = os.environ.get("GATEWAY_START", "docker compose up -d {name}")
HEARTBEAT_S = float(os.environ.get("HEARTBEAT_S", "20"))


def cookie(name: str) -> dict[str, str]:
    return {"Cookie": f"session={login(name)}"}


async def rejected(url: str, origin: str = ORIGIN) -> bool:
    try:
        async with websockets.connect(url, origin=origin, open_timeout=5) as ws:
            await asyncio.wait_for(ws.recv(), 3)
            return False
    except (websockets.InvalidStatus, websockets.ConnectionClosed, websockets.InvalidHandshake):
        return True


async def recv_type(ws: websockets.ClientConnection, kind: str, timeout: float) -> dict | None:
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            msg = json.loads(await asyncio.wait_for(ws.recv(), end - time.monotonic()))
        except (TimeoutError, websockets.ConnectionClosed):
            return None
        if msg.get("type") == kind:
            return msg
    return None


# ---------------------------------------------------------------- Web


async def web_tickets(expired_ticket: str) -> None:
    c1 = cookie("driver1")
    r = httpx.post(f"{WEB}/v1/ws-tickets", headers={**c1, "Origin": ORIGIN})
    body = r.json()
    check("О5.1 POST /v1/ws-tickets – 201, квиток і строк дії 30 с",
          r.status_code == 201 and body.get("ticket") and "expires_at" in body, r.text[:200])
    check("     без сесії – 401", httpx.post(f"{WEB}/v1/ws-tickets", headers={"Origin": ORIGIN}).status_code == 401)
    url = f"{ws_url(WEB)}/v1/ws?ticket={body['ticket']}"
    async with websockets.connect(url, origin=ORIGIN) as ws:
        hello = await recv_type(ws, "hello", 5)
        check("     підключення через nginx з квитком – hello від шлюзу", bool(hello) and hello["user_id"] == "u-driver-1",
              hello)
    check("     той самий квиток удруге – відмова (одноразовий)", await rejected(url))
    check("     без квитка – відмова", await rejected(f"{ws_url(WEB)}/v1/ws"))
    t = await ticket(WEB, c1)
    check("     чужий Origin – відмова до прийняття", await rejected(f"{ws_url(WEB)}/v1/ws?ticket={t}", "http://localhost:8082"))
    with psycopg.connect(DB) as conn:
        used = conn.execute("SELECT used_at IS NULL FROM ws_ticket WHERE ticket_hash = %s",
                            (hashlib.sha256(t.encode()).hexdigest(),)).fetchone()[0]
    check("     квиток після відмови за Origin не витрачено й не довіряється клієнту", used is True)
    with psycopg.connect(DB) as conn:
        left = conn.execute("SELECT extract(epoch FROM expires_at - now()) FROM ws_ticket WHERE ticket_hash = %s",
                            (hashlib.sha256(expired_ticket.encode()).hexdigest(),)).fetchone()[0]
    if left > 0:
        await asyncio.sleep(float(left) + 0.5)
    check("     прострочений квиток (31 с) – відмова", await rejected(f"{ws_url(WEB)}/v1/ws?ticket={expired_ticket}"))


async def web_isolation_and_logout() -> None:
    c1, c2a, c2b = cookie("driver1"), cookie("driver2"), cookie("driver2")
    f1, f2 = Feed(WEB, c1), Feed(WEB, c2a)
    await f1.start()
    await f2.start()
    before1 = f1.last
    pos = inject(DB, "u-driver-2", "лише для водія 2")
    got2 = await f2.wait_position(pos, 15)
    await asyncio.sleep(1)
    check("О5.1 користувач отримує лише власні сповіщення (driver2 – так, driver1 – ні)",
          got2 and f1.last == before1 and not any(i.get("data", {}).get("text") == "лише для водія 2"
                                                   for i in f1.applied.values()))
    await f1.close()
    # дві сесії одного користувача; вихід однієї закриває лише її з'єднання кодом 1008
    other = Feed(WEB, c2b)
    await other.start()
    t0 = time.monotonic()
    r = httpx.post(f"{WEB}/v1/auth/logout", headers={**c2a, "Origin": ORIGIN})
    while f2.closed_code is None and time.monotonic() - t0 < 10:
        await asyncio.sleep(0.1)
    check("О5.1 вихід – з'єднання цієї сесії закрито кодом 1008",
          r.status_code == 204 and f2.closed_code == 1008, f"logout {r.status_code}, code {f2.closed_code}")
    if f2.closed_code == 1008:
        print(f"      (закрито через {time.monotonic() - t0:.2f} с після виходу)")
    check("     з'єднання іншої сесії того самого користувача відкрите", other.closed_code is None)
    pos = inject(DB, "u-driver-2", "після виходу іншої сесії")
    check("     і далі отримує сповіщення", await other.wait_position(pos, 15))
    check("     після виходу квиток старої сесії не видається – 401",
          httpx.post(f"{WEB}/v1/ws-tickets", headers={**c2a, "Origin": ORIGIN}).status_code == 401)
    await other.close()


async def web_two_gateways() -> None:
    c = cookie("driver2"), cookie("driver2")
    a, b = Feed(WEB, c[0], GW["gateway-a"]), Feed(WEB, c[1], GW["gateway-b"])
    await a.start()
    await b.start()
    pos = inject(DB, "u-driver-2", "два шлюзи")
    ok = await a.wait_position(pos, 15) and await b.wait_position(pos, 15)
    check("О5.2 два клієнти одного користувача на gateway-a і gateway-b отримують те саме сповіщення наживо",
          ok and a.instance == "gateway-a" and b.instance == "gateway-b" and a.applied[pos]["id"] == b.applied[pos]["id"],
          (a.instance, b.instance, a.last, b.last))
    # справжнє сповіщення обробника ЛР4: розблокування -> car.unlocked / unlock.rejected
    target = a.last + 1
    r = httpx.post(f"{WEB}/v1/rentals", json={"car_id": free_car(c[0])}, headers={**c[0], **idem()})
    rental = r.json()["id"]
    created.append(rental)
    httpx.post(f"{WEB}/v1/rentals/{rental}/unlocks", headers={**c[0], **idem()})
    ok = await a.wait_position(target, 40) and await b.wait_position(target, 5)
    kind = a.applied.get(target, {}).get("kind")
    check("     сповіщення обробника (outbox -> notifications) доставлено обом", ok and kind in ("car.unlocked", "unlock.rejected"),
          kind)
    # той самий запис Kafka вдруге: шлюзи доставляють ще раз, клієнт не застосовує
    from web_ws_delivery import replay_last_notification
    applied = (len(a.applied), len(b.applied))
    await replay_last_notification("u-driver-2")
    await asyncio.sleep(3)
    check("     повторно отримане сповіщення не застосовано вдруге",
          (len(a.applied), len(b.applied)) == applied and a.duplicates >= 1 and b.duplicates >= 1,
          (a.duplicates, b.duplicates))
    await a.close()
    await b.close()
    if kind == "car.unlocked":
        httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 1}, headers={**c[0], **idem()})


def free_car(h: dict) -> str:
    for zone in ("podil", "center", "airport"):
        items = httpx.get(f"{WEB}/v1/cars", params={"zone": zone}, headers=h).json()["items"]
        if items:
            return items[0]["id"]
    raise SystemExit("немає вільних авто")


async def web_feed() -> None:
    c = cookie("driver1")
    head = httpx.get(f"{WEB}/v1/me/notifications/head", headers=c).json()["position"]
    items, after = [], 0
    while True:
        page = httpx.get(f"{WEB}/v1/me/notifications", params={"after": after, "limit": 50}, headers=c).json()
        items += page["items"]
        after = page["next_after"]
        if not page["more"]:
            break
    positions = [i["position"] for i in items]
    check("О5.3 стрічка: позиції зростають без пропусків до межі /head",
          positions == list(range(1, head + 1)), (head, positions[-5:]))
    page = httpx.get(f"{WEB}/v1/me/notifications", params={"after": max(0, head - 1)}, headers=c).json()
    check("     after= повертає лише новіші за курсор", [i["position"] for i in page["items"]] == ([head] if head else []))

    # сповіщення створене МІЖ установленням підписки і читанням межі
    feed = Feed(WEB, c)
    orig_get = feed._get
    injected: list[int] = []

    async def get_with_race(path: str, **params):  # перед читанням межі створюємо сповіщення
        if path.endswith("/head") and not injected:
            injected.append(inject(DB, "u-driver-1", "між підпискою й межею"))
            await asyncio.sleep(1.5)  # шлюз встигає доставити його в буфер клієнта
        return await orig_get(path, **params)

    feed._get = get_with_race
    await feed.start()
    await asyncio.sleep(1)
    pos = injected[0]
    check("     сповіщення між підпискою й читанням межі застосовано рівно один раз",
          feed.applied.get(pos, {}).get("data", {}).get("text") == "між підпискою й межею" and feed.last == pos
          and sorted(feed.applied) == list(range(1, pos + 1)), (pos, feed.last, feed.duplicates))
    await feed.close()


async def web_gateway_stop(gw_kill: str, gw_start: str) -> None:
    """Картка C08: шлюз зупиняється під час доставки «авто розблоковано»; після підключення клієнт дочитує."""
    c = cookie("driver1")
    feed = Feed(WEB, c, GW["gateway-a"])
    await feed.start()
    last_before = feed.last
    subprocess.run(shlex.split(gw_kill.format(name="gateway-a")), cwd=ROOT, check=False, capture_output=True)
    t0 = time.monotonic()
    while feed.closed_code is None and time.monotonic() - t0 < 10:
        await asyncio.sleep(0.2)
    lost = [inject(DB, "u-driver-1", f"поки шлюз зупинено {i}") for i in range(3)]
    await asyncio.sleep(2)
    subprocess.run(shlex.split(gw_start.format(name="gateway-a")), cwd=ROOT, check=False, capture_output=True)
    for _ in range(60):
        try:
            if httpx.get(f"{GW['gateway-a']}/health", timeout=1).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.5)
    hist_before = feed.from_history
    await feed.start()  # повторне підключення від останньої застосованої позиції
    check("О5.3 шлюз зупинено: розрив помічено, після підключення клієнт дочитав пропущене з історії",
          feed.closed_code is None and all(p in feed.applied for p in lost) and feed.last == lost[-1]
          and feed.from_history - hist_before == len(lost) and sorted(feed.applied) == list(range(1, feed.last + 1)),
          (last_before, lost, feed.last, feed.from_history - hist_before))
    pos = inject(DB, "u-driver-1", "після відновлення шлюзу")
    check("     після відновлення живі сповіщення знову надходять", await feed.wait_position(pos, 20))
    await feed.close()


async def web_heartbeat() -> None:
    """Д5.5: клієнт, що не відповідає на ping (сирий сокет без WebSocket-стеку), закривається шлюзом."""
    c = cookie("driver1")
    t = await ticket(WEB, c)
    host, port = GW["gateway-b"].removeprefix("http://").split(":")
    before = httpx.get(f"{GW['gateway-b']}/v1/gateway/connections").json()["connections"]
    reader, writer = await asyncio.open_connection(host, int(port))
    writer.write((f"GET /v1/ws?ticket={t} HTTP/1.1\r\nHost: {host}:{port}\r\nUpgrade: websocket\r\n"
                  f"Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                  f"Sec-WebSocket-Version: 13\r\nOrigin: {ORIGIN}\r\n\r\n").encode())
    await writer.drain()
    status = (await reader.readline()).decode()
    opened = httpx.get(f"{GW['gateway-b']}/v1/gateway/connections").json()["connections"]
    t0 = time.monotonic()
    now = opened
    while time.monotonic() - t0 < 2 * HEARTBEAT_S + 15:
        await asyncio.sleep(1)
        now = httpx.get(f"{GW['gateway-b']}/v1/gateway/connections").json()["connections"]
        if now == before:
            break
    took = time.monotonic() - t0
    writer.close()
    check(f"Д5.5 з'єднання без відповіді на ping закрито шлюзом (ping {HEARTBEAT_S:.0f} с + очікування pong)",
          "101" in status and opened == before + 1 and now == before and took <= 2 * HEARTBEAT_S + 5,
          (status.strip(), before, opened, now, round(took, 1)))
    print(f"      (закрито через {took:.1f} с)")
    conf = (ROOT / "web/configs/nginx/nginx.conf").read_text()
    check("     nginx: Upgrade, Connection, proxy_read_timeout 60s > інтервал ping",
          "proxy_set_header Upgrade $http_upgrade" in conf and "proxy_read_timeout 60s" in conf and HEARTBEAT_S < 60)


# ---------------------------------------------------------------- спільний проєкт


async def joint_scenario() -> None:
    c = cookie("driver1")
    h = {"Authorization": DPC_AUTH["Authorization"]}
    for attempt in range(4):
        car = free_car(c)
        r = httpx.post(f"{WEB}/v1/rentals", json={"car_id": car}, headers={**c, **idem()})
        rental = r.json()["id"]
        created.append(rental)
        zone_id = {"air": "airport", "cen": "center", "pod": "podil"}[car.split("-")[1]]
        z0 = httpx.get(f"{DPC}/v1/zone-cars/{zone_id}", headers=h).json()
        r = httpx.post(f"{WEB}/v1/rentals/{rental}/unlocks", headers={**c, **idem()})
        loc = r.headers["Location"]
        t0 = time.monotonic()
        while time.monotonic() - t0 < 90:
            op = httpx.get(f"{WEB}{loc}", headers=c).json()
            if op["status"] in ("succeeded", "failed"):
                break
            time.sleep(1)
        if op["status"] == "succeeded":
            break
        print(f"      (симулятор відхилив розблокування, спроба {attempt + 1}; нова оренда)")
    rent = {}
    while time.monotonic() - t0 < 120:
        rent = httpx.get(f"{WEB}/v1/rentals/{rental}", headers=c).json()
        if (rent.get("start_registration") or {}).get("state") in ("done", "rejected", "failed"):
            break
        time.sleep(1)
    z1 = httpx.get(f"{DPC}/v1/zone-cars/{zone_id}", headers=h).json()
    st = httpx.get(f"{DPC}/v1/rental-starts/{rental}", headers=h).json()
    check("Спільний: розблокування у Web -> команда старту в DPC з command_id = rental_id, стан done",
          rent.get("status") == "active" and st.get("state") == "done" and rent["start_registration"]["state"] == "done",
          (rent.get("status"), st.get("state"), rent.get("start_registration")))
    check("     лічильник зони змінює DPC: rented + 1, invariant_ok",
          z1["rented"] == z0["rented"] + 1 and z1["invariant_ok"], (z0["rented"], z1["rented"]))
    # повтор тієї самої команди (як після повторної доставки події) – без другого запису
    r = httpx.post(f"{DPC}/v1/rental-starts", headers={**h, "Idempotency-Key": rental}, json={
        "command_id": rental, "car_id": st["car_id"], "driver_id": st["driver_id"], "zone": st["zone"]})
    z2 = httpx.get(f"{DPC}/v1/zone-cars/{zone_id}", headers=h).json()
    check("     повторна передача з тим самим command_id – збережена відповідь 202, rented не змінився",
          r.status_code == 202 and r.headers.get("idempotent-replayed") == "true" and z2["rented"] == z1["rented"],
          (r.status_code, z2["rented"]))
    httpx.post(f"{WEB}/v1/rentals/{rental}/cancel", json={"km": 7}, headers={**c, **idem()})
    t0 = time.monotonic()
    while time.monotonic() - t0 < 30:
        z3 = httpx.get(f"{DPC}/v1/zone-cars/{zone_id}", headers=h).json()
        if z3["rented"] == z0["rented"]:
            break
        time.sleep(0.5)
    check("     завершення оренди у Web -> DPC звільняє авто зони (rented − 1), invariant_ok",
          z3["rented"] == z0["rented"] and z3["invariant_ok"], (z0["rented"], z3["rented"]))
    r = httpx.post(f"{DPC}/v1/rental-starts/{rental}/end", headers=h)
    z4 = httpx.get(f"{DPC}/v1/zone-cars/{zone_id}", headers=h).json()
    check("     повторне завершення – replayed, rented не змінився", r.json().get("replayed") is True
          and z4["rented"] == z3["rented"], r.text[:200])


# ---------------------------------------------------------------- DPC


def dpc_panel() -> None:
    h = DPC_AUTH
    p = httpx.get(f"{DPC}/v1/panel", params={"run": "normal"}, headers=h, timeout=30)
    if p.status_code != 200:
        check("О5.2 панель run=normal (спершу uv run experiments/dpc_stream.py all)", False, p.status_code)
        return
    p = p.json()
    wm = p["watermark"]
    keys = [(w["car_id"], w["window_start"]) for w in p["windows"]]
    check("О5.2 /v1/panel: ковзне вікно 15 хв, крок 1 хв, допустиме запізнення 5 хв, ключ car_id",
          p["rule"]["window_minutes"] == 15 and p["rule"]["slide_minutes"] == 1 and p["rule"]["watermark_minutes"] == 5)
    check("     лише фіналізовані вікна: кінець кожного <= межі часу подій", all(w["window_end"].replace("Z", "+00:00") <= wm
                                                                           for w in p["windows"]), wm)
    check("     один рядок на (car_id, вікно); 20 авто × 134 вікна", len(keys) == len(set(keys)) == 2680, len(keys))
    b = httpx.get(f"{DPC}/v1/panel/batch", params={"run": "normal"}, headers=h, timeout=120).json()
    strip = lambda w: {k: v for k, v in w.items() if k not in ("batch_id", "written_at")}  # noqa: E731
    check("О5.5 /v1/panel/batch: ті самі ключі, вікна й значення, що й у потоці",
          sorted(map(strip, p["windows"]), key=lambda w: (w["car_id"], w["window_start"]))
          == sorted(b["windows"], key=lambda w: (w["car_id"], w["window_start"])), (p["count"], b["count"]))
    res = ROOT / "results"
    try:
        d = json.loads((res / "dpc-o5.1-duplicates.json").read_text())
        check("О5.1 дублі з усуненням не змінюють результат; без усунення – змінюють",
              d["dedup_on_vs_normal"]["equal"] and not d["dedup_off_vs_normal"]["equal"], d["events_counted"])
        late = {r["watermark_minutes"]: r for r in json.loads((res / "dpc-o5.3-late.json").read_text())["runs"]}
        check("О5.3 запізнення 2 хв відкидає більше, ніж 6 хв; 6 хв дає результат пізніше",
              late[2]["dropped_share"] > late[6]["dropped_share"]
              and late[6]["from_window_end_p50_s"] > late[2]["from_window_end_p50_s"],
              {k: (v["dropped_share"], v["from_window_end_p50_s"]) for k, v in late.items()})
        rec = json.loads((res / "dpc-o5.4-recovery.json").read_text())
        check("О5.4 відновлення з контрольної точки: результат = запуск без відмови, без дублів вікон",
              rec["vs_run_without_failure"]["equal"] and rec["duplicate_window_rows"] == 0
              and rec["restarts_from_checkpoint"] >= 2, rec["vs_run_without_failure"])
        check("     повторна доставка мікропакета через foreachBatch упізнана й не застосована вдруге",
              any(b["deliveries"] >= 2 for b in rec["replayed_batches"]), rec["replayed_batches"])
        prof = json.loads((res / "dpc-d5.1-profile.json").read_text())
        check("Д5.1 другий профіль (5 хв без перекриття): потік = пакетний розрахунок", prof["stream_vs_batch"]["equal"])
    except FileNotFoundError as exc:
        check("     результати dpc_stream.py", False, exc)


async def lab5(only: bool, gw_kill: str, gw_start: str) -> None:
    c1 = cookie("driver1")
    expired = await ticket(WEB, c1)  # перевіримо наприкінці web_tickets, коли мине 30 с
    await web_isolation_and_logout()
    await web_two_gateways()
    await web_feed()
    await web_tickets(expired)
    await web_gateway_stop(gw_kill, gw_start)
    await web_heartbeat()
    await joint_scenario()
    dpc_panel()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--only-lab5", action="store_true", help="лише перевірки ЛР5")
    ap.add_argument("--no-faults", action="store_true")
    args = ap.parse_args()
    try:
        if not args.only_lab5:
            cmd = [sys.executable, str(Path(__file__).parent / "check_lab4.py")] + (["--no-faults"] if args.no_faults else [])
            rc = subprocess.run(cmd, check=False).returncode
            lab1.failures += 0 if rc == 0 else 1
            print("\n== ЛР5")
        asyncio.run(lab5(args.only_lab5, KILL, START))
    finally:
        lab1.cleanup()
    print(f"\n{'OK' if lab1.failures == 0 else f'{lab1.failures} FAIL'}")
    sys.exit(1 if lab1.failures else 0)
