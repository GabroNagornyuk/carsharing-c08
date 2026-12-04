// ЛР5 Web, О5.3–О5.4: сповіщення наживо через WebSocket зі стрічкою й дочитуванням пропущеного.
//
// Порядок установлення підписки (так не губляться сповіщення між читанням історії й підпискою):
//   1) квиток POST /v1/ws-tickets (одноразовий, 30 с) -> new WebSocket(ws://.../v1/ws?ticket=...);
//      поки історія не прочитана, живі сповіщення лише накопичуються в buffer;
//   2) межа GET /v1/me/notifications/head;
//   3) історія GET /v1/me/notifications?after=<остання застосована> до межі (сторінками);
//   4) накопичені застосовуються за позицією без повторів.
// Далі: позиція <= last – повтор, не застосовується вдруге; позиція > last + 1 – прогалина, клієнт
// дочитує історію (а не покладається на дедуплікацію). Після розриву – повторне підключення з
// паузою, що зростає, і дочитування від останньої застосованої позиції. Код 1008 (вихід, сесію
// завершено, квиток не прийнято) – без повторів: потрібен новий вхід.

import {API, call} from "./api.js";

const WS = API.replace(/^http/, "ws");

export class NotificationFeed {
    constructor({onApply, onStatus}) {
        this.onApply = onApply;           // (notification, source: "live" | "history") => void
        this.onStatus = onStatus;         // (text) => void
        this.last = 0;                    // остання застосована позиція
        this.seen = new Set();
        this.socket = null;
        this.stopped = true;
        this.pauseMs = 500;
    }

    async start() {
        this.stopped = false;
        await this.connect();
    }

    stop() {
        this.stopped = true;
        this.socket?.close(1000, "client stop");
    }

    // для демонстрації відновлення: розірвати з'єднання, клієнт підключиться знову сам
    drop() {
        this.socket?.close(4000, "dropped by user");
    }

    apply(item, source) {
        if (item.position <= this.last) return false;   // повтор – вже застосовано
        this.last = item.position;
        this.onApply(item, source);
        return true;
    }

    async readHistory(until = Infinity) {
        for (;;) {
            const {data} = await call("GET", `/v1/me/notifications?after=${this.last}&limit=100`);
            data.items.forEach((item) => this.apply(item, "history"));
            if (!data.more || this.last >= until) return;
        }
    }

    async connect() {
        let synced = false;
        let socket;
        const buffer = [];
        try {
            const {data: ticket} = await call("POST", "/v1/ws-tickets");
            socket = new WebSocket(`${WS}/v1/ws?ticket=${encodeURIComponent(ticket.ticket)}`);
            this.socket = socket;
            socket.onmessage = async (event) => {
                const msg = JSON.parse(event.data);
                if (msg.type === "hello") {
                    this.onStatus(`підключено до ${msg.instance}`);
                    return;
                }
                if (msg.type !== "notification") return;
                if (!synced) {
                    buffer.push(msg);
                } else if (msg.position > this.last + 1) {
                    await this.readHistory();                 // прогалина
                    this.apply(msg, "live");
                } else {
                    this.apply(msg, "live");
                }
            };
            socket.onclose = (event) => this.closed(event);
            await new Promise((resolve, reject) => {
                socket.addEventListener("open", resolve, {once: true});
                socket.addEventListener("close", () => reject(new Error("closed before open")), {once: true});
            });
            const {data: head} = await call("GET", "/v1/me/notifications/head");
            await this.readHistory(head.position);
            buffer.sort((a, b) => a.position - b.position).forEach((msg) => this.apply(msg, "live"));
            synced = true;
            this.pauseMs = 500;
        } catch (error) {
            if (error?.status === 401) {
                this.stopped = true;
                this.onStatus("не виконано вхід");
                return;
            }
            if (!socket) this.retry();                              // квиток не отримано
            else if (socket.readyState !== WebSocket.CLOSED) socket.close(4001, "sync failed");
            // інакше onclose уже запланував повторне підключення
        }
    }

    closed(event) {
        this.socket = null;
        if (event.code === 1008) {
            this.stopped = true;
            this.onStatus("з'єднання закрито сервером (1008): сесію завершено, потрібен вхід");
            return;
        }
        this.onStatus(`з'єднання розірвано (код ${event.code}), повторне підключення…`);
        this.retry();
    }

    retry() {
        if (this.stopped) return;
        const wait = Math.random() * this.pauseMs;
        this.pauseMs = Math.min(this.pauseMs * 2, 10000);
        setTimeout(() => this.stopped || this.connect(), wait);
    }
}
