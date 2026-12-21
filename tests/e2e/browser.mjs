// Real-browser end-to-end tests with Playwright + Chromium and the official browser bundle of
// socket.io-client (tests/e2e/node_modules/socket.io-client/dist/socket.io.min.js).
//
// The page is served from the same origin as chat_server through Playwright request
// interception, so the browser bundle performs real CORS-free polling / WebSocket handshakes
// and can call the /admin endpoints directly while a connection is being recovered.
//
// Usage: node browser.mjs
import { spawn } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { chromium } from "playwright";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exe = process.env.CHAT_SERVER || path.join(root, "target", "debug", "examples", `chat_server${process.platform === "win32" ? ".exe" : ""}`);
const clientBundle = path.join(__dirname, "node_modules", "socket.io-client", "dist", "socket.io.min.js");
const PORT = Number(process.env.BROWSER_PORT || 3197);
const BASE = `http://127.0.0.1:${PORT}`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const PAGE_HTML = `<!doctype html>
<html>
<head><meta charset="utf-8"><title>laravel-socketio browser e2e</title></head>
<body>
<script src="/__browser/socket.io.min.js"></script>
<script>
window.__record = (socket) => {
  socket.__waiters = new Map();
  socket.__buffers = new Map();
  const deliver = (event, args) => {
    const waiters = socket.__waiters.get(event);
    if (waiters && waiters.length) {
      const waiter = waiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve(args);
    } else {
      const list = socket.__buffers.get(event) || [];
      list.push(args);
      socket.__buffers.set(event, list);
    }
  };
  socket.onAny((event, ...args) => deliver(event, args));
  for (const reserved of ["connect", "connect_error", "disconnect"]) {
    socket.on(reserved, (...args) => deliver(reserved, args));
  }
  return socket;
};
window.__waitEvent = (socket, event, timeout = 5000) => {
  const buffered = socket.__buffers.get(event);
  if (buffered && buffered.length) return Promise.resolve(buffered.shift());
  return new Promise((resolve, reject) => {
    const list = socket.__waiters.get(event) || [];
    const waiter = {
      resolve,
      timer: setTimeout(() => {
        const current = socket.__waiters.get(event) || [];
        const index = current.indexOf(waiter);
        if (index >= 0) current.splice(index, 1);
        reject(new Error('timeout waiting for "' + event + '"'));
      }, timeout),
    };
    list.push(waiter);
    socket.__waiters.set(event, list);
  });
};
window.__emitAck = (socket, event, ...args) =>
  new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('ack timeout for "' + event + '"')), 4000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
window.__connect = (url, options = {}) =>
  new Promise((resolve, reject) => {
    const socket = window.__record(io(url, { reconnection: false, timeout: 5000, ...options }));
    const timer = setTimeout(() => reject(new Error("connect timeout")), 8000);
    socket.once("connect", () => {
      clearTimeout(timer);
      // Drop the buffered first connect so later waits only see reconnects.
      const buffered = socket.__buffers.get("connect");
      if (buffered && buffered.length) buffered.pop();
      resolve(socket);
    });
    socket.once("connect_error", (error) => {
      clearTimeout(timer);
      socket.close();
      reject(new Error(error && error.message ? error.message : String(error)));
    });
  });
window.__stripOffset = (args) => {
  const copy = [...args];
  if (copy.length > 0 && typeof copy[copy.length - 1] === "string" && /^(?:local-)?\\d+-\\d+$/.test(copy[copy.length - 1])) copy.pop();
  return copy;
};
window.__bytesOf = async (value) => {
  if (value instanceof ArrayBuffer) return Array.from(new Uint8Array(value));
  if (ArrayBuffer.isView(value)) return Array.from(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
  if (value instanceof Blob) return Array.from(new Uint8Array(await value.arrayBuffer()));
  return null;
};
window.__sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
window.__waitFor = async (condition, timeout = 5000) => {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return true;
    await window.__sleep(25);
  }
  throw new Error("timeout waiting for condition");
};
window.__post = async (path, body) => {
  const response = await fetch(path, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body ?? {}),
  });
  return response.json();
};
</script>
</body>
</html>`;

const results = [];
async function test(name, fn) {
  try {
    await fn();
    results.push({ name, ok: true });
    console.log(`ok   - ${name}`);
  } catch (error) {
    results.push({ name, ok: false, error });
    console.log(`FAIL - ${name}\n       ${error?.stack || error}`);
  }
}

async function main() {
  if (!existsSync(exe)) {
    throw new Error(`example binary not found: ${exe} (run: cargo build --features redis-stream --example chat_server)`);
  }
  if (!existsSync(clientBundle)) {
    throw new Error(`socket.io browser bundle not found: ${clientBundle} (run npm install in tests/e2e)`);
  }
  const bundle = readFileSync(clientBundle);
  const server = spawn(exe, [], {
    env: { ...process.env, PORT: String(PORT), PING_INTERVAL_MS: "1200", PING_TIMEOUT_MS: "1500", RECOVERY_MS: "30000" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let serverLog = "";
  server.stdout.on("data", (chunk) => (serverLog += chunk));
  server.stderr.on("data", (chunk) => (serverLog += chunk));
  let browser;
  try {
    const start = Date.now();
    while (Date.now() - start < 10000) {
      try {
        const response = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling`);
        if (response.status === 200 || response.status === 400) break;
      } catch {}
      await sleep(50);
    }

    // Chromium 142+ applies Local Network Access checks to pages fulfilled through request
    // interception (the intercepted page is not treated as a local origin), which blocks the
    // ws://127.0.0.1 upgrade with ERR_BLOCKED_BY_LOCAL_NETWORK_ACCESS_CHECKS. The test page is
    // local and only talks to the local chat_server, so disable that check in this test browser.
    browser = await chromium.launch({ headless: true, args: ["--disable-features=LocalNetworkAccessChecks"] });
    const context = await browser.newContext();
    const page = await context.newPage();
    const pageErrors = [];
    page.on("pageerror", (error) => pageErrors.push(error));
    await page.route("**/__browser/page.html", (route) =>
      route.fulfill({ status: 200, contentType: "text/html; charset=utf-8", body: PAGE_HTML }),
    );
    await page.route("**/__browser/socket.io.min.js", (route) =>
      route.fulfill({ status: 200, contentType: "application/javascript", body: bundle }),
    );
    await page.goto(`${BASE}/__browser/page.html`, { waitUntil: "load" });
    await page.waitForFunction(() => typeof window.io === "function" && typeof window.__connect === "function");

    await test("Chromium polling-only: handshake, welcome, acknowledgement and whoami", async () => {
      const result = await page.evaluate(async () => {
        const socket = await window.__connect(location.origin, { transports: ["polling"] });
        try {
          const transport = socket.io.engine.transport.name;
          const [sid, nsp] = await window.__waitEvent(socket, "welcome");
          const ack = await window.__emitAck(socket, "ack-me", { n: 1 });
          const [who] = await window.__emitAck(socket, "whoami");
          return { transport, sid, nsp, match: sid === socket.id, ack, whoId: who.id, whoNsp: who.nsp };
        } finally {
          socket.close();
        }
      });
      assert.equal(result.transport, "polling");
      assert.equal(result.nsp, "/");
      assert.equal(result.match, true);
      assert.deepEqual(result.ack, [{ pong: { n: 1 } }, "extra"]);
      assert.equal(result.whoId, result.sid);
      assert.equal(result.whoNsp, "/");
    });

    await test("Chromium WebSocket-only: handshake, ack and server broadcast", async () => {
      const result = await page.evaluate(async () => {
        const socket = await window.__connect(location.origin, { transports: ["websocket"] });
        try {
          await window.__waitEvent(socket, "welcome");
          const transport = socket.io.engine.transport.name;
          const [who] = await window.__emitAck(socket, "whoami");
          await window.__emitAck(socket, "join", "browser-ws-room");
          await window.__post("/admin/broadcast", {
            event: "browser-event",
            room: "browser-ws-room",
            args: ["hello", 5],
          });
          const payload = window.__stripOffset(await window.__waitEvent(socket, "browser-event"));
          return { transport, whoId: who.id, socketId: socket.id, payload };
        } finally {
          socket.close();
        }
      });
      assert.equal(result.transport, "websocket");
      assert.equal(result.whoId, result.socketId);
      assert.deepEqual(result.payload, ["hello", 5]);
    });

    await test("Chromium polling upgrades to WebSocket and keeps ack/events working", async () => {
      const result = await page.evaluate(async () => {
        const before = (await (await fetch("/admin/metrics")).json()).metrics.ws_upgrades;
        const socket = await window.__connect(location.origin);
        try {
          await window.__waitEvent(socket, "welcome");
          const initial = socket.io.engine.transport.name;
          await window.__waitFor(() => socket.io.engine.transport.name === "websocket", 5000);
          await window.__sleep(120);
          const after = (await (await fetch("/admin/metrics")).json()).metrics.ws_upgrades;
          const [who] = await window.__emitAck(socket, "whoami");
          socket.emit("to-me", "upgraded");
          const direct = window.__stripOffset(await window.__waitEvent(socket, "direct"));
          return { initial, upgraded: socket.io.engine.transport.name, wsUpgradesDelta: after - before, whoId: who.id, direct };
        } finally {
          socket.close();
        }
      });
      assert.ok(["polling", "websocket"].includes(result.initial));
      assert.equal(result.upgraded, "websocket");
      assert.ok(result.wsUpgradesDelta >= 1, `expected ws_upgrades to increase, got ${result.wsUpgradesDelta}`);
      assert.deepEqual(result.direct, ["upgraded"]);
    });

    await test("Chromium binary round trip with ArrayBuffer and Blob", async () => {
      const result = await page.evaluate(async () => {
        const socket = await window.__connect(location.origin, { transports: ["websocket"] });
        try {
          await window.__waitEvent(socket, "welcome");
          const arrayBuffer = new Uint8Array([1, 2, 3]).buffer;
          const blob = new Blob([new Uint8Array([9, 8])]);
          socket.emit("binary", arrayBuffer, blob);
          const [first, second, count] = await window.__waitEvent(socket, "binary-back", 5000);
          return {
            first: await window.__bytesOf(first),
            second: await window.__bytesOf(second),
            count,
          };
        } finally {
          socket.close();
        }
      });
      assert.deepEqual(result.first, [3, 2, 1]);
      assert.deepEqual(result.second, [8, 9]);
      assert.equal(result.count, 2);
    });

    await test("Chromium connection state recovery after transport drop", async () => {
      const result = await page.evaluate(async () => {
        const socket = await window.__connect(location.origin, {
          reconnection: true,
          reconnectionDelay: 150,
          reconnectionDelayMax: 300,
          auth: { token: "browser-recover" },
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        });
        try {
          await window.__waitEvent(socket, "welcome");
          const firstSid = socket.id;
          const [joined] = await window.__emitAck(socket, "join", "browser-room");
          await window.__emitAck(socket, "set-data", { counter: 7 });
          await window.__post("/admin/broadcast", { event: "tick", args: [1], room: "browser-room" });
          const firstTick = window.__stripOffset(await window.__waitEvent(socket, "tick"));
          const sid = socket.io.engine.id;
          const closeResult = await window.__post("/admin/engine-close", { sid });
          const [reason] = await window.__waitEvent(socket, "disconnect");
          await window.__sleep(100);
          await window.__post("/admin/broadcast", { event: "tick", args: [2], room: "browser-room" });
          await window.__post("/admin/broadcast", { event: "tick", args: [3], room: "unrelated-browser" });
          await window.__waitEvent(socket, "connect", 10000);
          const recovered = socket.recovered;
          const sameId = socket.id === firstSid;
          const [who] = await window.__emitAck(socket, "whoami");
          const missedTick = window.__stripOffset(await window.__waitEvent(socket, "tick", 4000));
          return {
            joined,
            firstTick,
            closeResult,
            reason,
            recovered,
            sameId,
            who,
            missedTick,
            transport: socket.io.engine.transport.name,
          };
        } finally {
          socket.close();
        }
      });
      assert.equal(result.joined, "joined");
      assert.deepEqual(result.firstTick, [1]);
      assert.equal(result.closeResult.ok, true);
      assert.equal(result.reason, "transport close");
      assert.equal(result.sameId, true);
      assert.equal(result.recovered, true, "browser client should report recovered=true");
      assert.equal(result.who.recovered, true);
      assert.ok(result.who.rooms.includes("browser-room"));
      assert.deepEqual(result.who.data, { counter: 7 });
      assert.deepEqual(result.missedTick, [2], "event broadcast while offline must be replayed");
    });

    assert.deepEqual(pageErrors, [], `uncaught page errors: ${pageErrors.join("; ")}`);
  } finally {
    if (browser) await browser.close();
    server.kill();
    await sleep(200);
  }

  const failed = results.filter((result) => !result.ok);
  console.log(`\n${results.length - failed.length}/${results.length} passed`);
  if (failed.length > 0) {
    console.log("\n--- server output ---\n" + serverLog.slice(-4000));
    process.exit(1);
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});