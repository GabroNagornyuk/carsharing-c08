// Web О4.5: опитування довгої операції клієнтом (web/client/api.js pollOperation) без браузера й сервера.
//   node experiments/web_client_poll.mjs
// Підставляємо callFn із заздалегідь заданими станами операції й sleep, що лише записує паузи.
import {pollOperation, StillRunning} from "../web/client/api.js";

let failures = 0;
const check = (name, ok, info = "") => {
    failures += ok ? 0 : 1;
    console.log(`${ok ? "PASS" : "FAIL"}  ${name}${ok ? "" : "  " + JSON.stringify(info)}`);
};

function fake(script) {
    const seen = {paths: [], sleeps: [], states: []};
    let i = 0;
    return {
        seen,
        callFn: async (_method, path) => {
            seen.paths.push(path);
            const [status, retryAfter, extra] = script[Math.min(i++, script.length - 1)];
            const headers = new Headers(retryAfter === null ? {} : {"retry-after": String(retryAfter)});
            return {status: 200, headers, data: {id: "op-1", status, ...extra}};
        },
        sleep: async (ms) => { seen.sleeps.push(ms); },
        onState: (op) => seen.states.push(op.status),
    };
}

// 1. pending (Retry-After 3) → running (2) → running (без заголовка) → succeeded
{
    const f = fake([["pending", 3], ["running", 2], ["running", null], ["succeeded", null, {result: {effect_id: "e1"}}]]);
    const op = await pollOperation("/v1/operations/op-1", {...f, defaultMs: 1500});
    check("succeeded: кінцевий стан і результат", op.status === "succeeded" && op.result.effect_id === "e1", op);
    check("паузи дорівнюють Retry-After (3 с, 2 с), без заголовка – типова 1.5 с",
        JSON.stringify(f.seen.sleeps) === JSON.stringify([3000, 2000, 1500]), f.seen.sleeps);
    check("опитується Location операції", f.seen.paths.every((p) => p === "/v1/operations/op-1"), f.seen.paths);
    check("після кінцевого стану запитів більше немає", f.seen.paths.length === 4, f.seen.paths.length);
    check("кожен стан показано користувачу", f.seen.states.join() === "pending,running,running,succeeded", f.seen.states);
}

// 2. failed з причиною – повертається як кінцевий результат, не як виняток
{
    const f = fake([["running", 2], ["failed", null, {error: {code: "unlock-rejected", reason: "посвідчення не підтверджено"}}]]);
    const op = await pollOperation("/v1/operations/op-1", f);
    check("failed: кінцевий стан і причина", op.status === "failed" && op.error.reason === "посвідчення не підтверджено", op);
}

// 3. операція триває довше бюджету – StillRunning, а не нескінченне очікування
{
    const f = fake([["running", 5]]);
    let error = null;
    try {
        await pollOperation("/v1/operations/op-1", {...f, budgetMs: 12000});
    } catch (e) {
        error = e;
    }
    check("бюджет очікування вичерпано – StillRunning з останнім станом",
        error instanceof StillRunning && error.operation.status === "running", String(error));
}

console.log(`\n${failures ? `${failures} FAIL` : "OK"}`);
process.exit(failures ? 1 : 0);
