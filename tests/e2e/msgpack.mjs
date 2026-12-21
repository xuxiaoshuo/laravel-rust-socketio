// End-to-end tests for the MessagePack parser (`msgpack` feature) using the official
// socket.io-client plus socket.io-msgpack-parser.
//
// Usage: node msgpack.mjs   (spawns target/debug/examples/chat_server_msgpack on a free port)
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { io } from "socket.io-client";
import msgpackParser from "socket.io-msgpack-parser";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exe =
  process.env.CHAT_SERVER_MSGPACK ||
  path.join(root, "target", "debug", "examples", `chat_server_msgpack${process.platform === "win32" ? ".exe" : ""}`);
const PORT = Number(process.env.MSGPACK_PORT || process.env.PORT || 3287);
const BASE = `http://127.0.0.1:${PORT}`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function recordEvents(socket) {
  socket.__waiters = new Map();
  socket.__buffer = new Map();
  const deliver = (event, args) => {
    const waiters = socket.__waiters.get(event);
    if (waiters?.length) {
      const waiter = waiters.shift();
      clearTimeout(waiter.timer);
      waiter.resolve(args);
    } else {
      const list = socket.__buffer.get(event) ?? [];
      list.push(args);
      socket.__buffer.set(event, list);
    }
  };
  socket.onAny((event, ...args) => deliver(event, args));
  for (const reserved of ["connect", "connect_error", "disconnect"]) {
    socket.on(reserved, (...args) => deliver(reserved, args));
  }
  return socket;
}

function stripOffset(args) {
  const copy = [...args];
  if (copy.length > 0 && typeof copy[copy.length - 1] === "string" && /^\d+-\d+$/.test(copy[copy.length - 1])) {
    copy.pop();
  }
  return copy;
}

function waitEvent(socket, event, timeout = 5000) {
  const buffered = socket.__buffer?.get(event);
  if (buffered?.length) return Promise.resolve(buffered.shift());
  return new Promise((resolve, reject) => {
    const list = socket.__waiters.get(event) ?? [];
    const waiter = {
      resolve,
      timer: setTimeout(() => {
        const current = socket.__waiters.get(event) ?? [];
        const index = current.indexOf(waiter);
        if (index >= 0) current.splice(index, 1);
        reject(new Error(`timeout waiting for "${event}"`));
      }, timeout),
    };
    list.push(waiter);
    socket.__waiters.set(event, list);
  });
}

function emitAck(socket, event, ...args) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`ack timeout for "${event}"`)), 4000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

async function waitFor(condition, timeout = 5000, label = "condition") {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return;
    await sleep(25);
  }
  throw new Error(`timeout waiting for ${label}`);
}

function connect(url = BASE, options = {}) {
  return new Promise((resolve, reject) => {
    const socket = recordEvents(io(url, { parser: msgpackParser, reconnection: false, timeout: 5000, ...options }));
    const timer = setTimeout(() => reject(new Error(`connect timeout (${url})`)), 8000);
    socket.once("connect", () => {
      clearTimeout(timer);
      resolve(socket);
    });
    socket.once("connect_error", (error) => {
      clearTimeout(timer);
      socket.close();
      reject(error);
    });
  });
}

async function post(host, pathname, body) {
  const response = await fetch(`${host}${pathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body ?? {}),
  });
  return response.json();
}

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
    throw new Error(`msgpack example binary not found: ${exe} (build with --features "redis-stream,msgpack" and copy chat_server to chat_server_msgpack)`);
  }
  const server = spawn(exe, [], {
    env: { ...process.env, PORT: String(PORT), PING_INTERVAL_MS: "1200", PING_TIMEOUT_MS: "1500", RECOVERY_MS: "30000" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let serverLog = "";
  server.stdout.on("data", (chunk) => (serverLog += chunk));
  server.stderr.on("data", (chunk) => (serverLog += chunk));
  try {
    await waitFor(async () => {
      try {
        const response = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling`);
        return response.status === 200 || response.status === 400;
      } catch {
        return false;
      }
    }, 10000, "server startup");

    await test("msgpack: websocket-only connect, welcome and JSON ack", async () => {
      const socket = await connect(BASE, { transports: ["websocket"] });
      assert.equal(socket.io.engine.transport.name, "websocket");
      const [sid, nsp] = await waitEvent(socket, "welcome");
      assert.equal(sid, socket.id);
      assert.equal(nsp, "/");
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);
      assert.equal(who.nsp, "/");
      assert.ok(who.rooms.includes(socket.id));
      const ack = await emitAck(socket, "ack-me", { hello: "msgpack", n: 42 });
      assert.deepEqual(ack, [{ pong: { hello: "msgpack", n: 42 } }, "extra"]);
      socket.close();
    });

    await test("msgpack: polling-only connect, ack and native binary arguments", async () => {
      const socket = await connect(BASE, { transports: ["polling"] });
      assert.equal(socket.io.engine.transport.name, "polling");
      await waitEvent(socket, "welcome");
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);

      const payload = Buffer.from([1, 2, 3, 4, 250]);
      socket.emit("binary", payload, "tag");
      const [bytes, tag, count] = await waitEvent(socket, "binary-back");
      assert.deepEqual([...bytes], [250, 4, 3, 2, 1]);
      assert.equal(tag, "tag");
      assert.equal(count, 2);

      // Browser clients send ArrayBuffer / typed arrays, which notepack.io encodes as ext
      // type 0. A single zero byte must round-trip as binary instead of `undefined`.
      socket.emit("binary", new Uint8Array([0]));
      const [single, singleCount] = await waitEvent(socket, "binary-back");
      assert.deepEqual([...single], [0]);
      assert.equal(singleCount, 1);
      socket.close();
    });

    await test("msgpack: upgrade polling -> websocket and binary roundtrip", async () => {
      const socket = await connect(BASE);
      await waitFor(() => socket.io.engine.transport.name === "websocket", 5000, "upgrade to websocket");
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);

      const payload = Buffer.from([9, 8, 7, 6]);
      socket.emit("binary", payload);
      const [bytes, count] = await waitEvent(socket, "binary-back");
      assert.deepEqual([...bytes], [6, 7, 8, 9]);
      assert.equal(count, 1);
      socket.close();
    });

    await test("msgpack: namespaces, dynamic namespaces and middleware rejection", async () => {
      const admin = await connect(`${BASE}/admin`, { auth: { token: "ok" } });
      assert.deepEqual(await waitEvent(admin, "admin-welcome"), ["hello admin"]);
      assert.deepEqual(await emitAck(admin, "admin-echo", 1, "two"), ["admin-echo", 1, "two"]);
      admin.close();

      const dynamic = await connect(`${BASE}/dynamic-7`, { auth: { token: "ok" } });
      assert.deepEqual(await waitEvent(dynamic, "dynamic-welcome"), ["/dynamic-7"]);
      dynamic.close();

      const rejected = recordEvents(io(BASE, { parser: msgpackParser, reconnection: false, auth: { token: "reject" } }));
      const [error] = await waitEvent(rejected, "connect_error", 5000);
      assert.equal(error.message, "unauthorized");
      assert.deepEqual(error.data, { reason: "bad token" });
      rejected.close();
    });

    await test("msgpack: rooms, broadcasts (JSON + binary) and server -> client acks", async () => {
      const a = await connect(BASE, { auth: { token: "a" } });
      const b = await connect(BASE, { transports: ["polling"], auth: { token: "b" } });
      try {
        assert.deepEqual(await emitAck(a, "join", "mp-room"), ["joined"]);
        assert.deepEqual(await emitAck(b, "join", "mp-room"), ["joined"]);

        a.emit("room", "mp-room", { text: "hi msgpack", n: 3 });
        assert.deepEqual(stripOffset(await waitEvent(b, "room-message")), [{ text: "hi msgpack", n: 3 }]);

        const bin = Buffer.from([1, 2, 3, 4]).toString("base64");
        const result = await post(BASE, "/admin/broadcast", {
          event: "mp-broadcast",
          args: ["plain", { $sio_binary: bin }],
        });
        assert.equal(result.ok, true);
        for (const socket of [a, b]) {
          const [text, bytes] = stripOffset(await waitEvent(socket, "mp-broadcast"));
          assert.equal(text, "plain");
          assert.deepEqual([...bytes], [1, 2, 3, 4]);
        }

        a.on("direct-ack", (value, callback) => callback(`client got ${value}`));
        const ackResult = await post(BASE, "/admin/broadcast", {
          event: "direct-ack",
          args: ["ping"],
          room: a.id,
          ack: true,
          timeout_ms: 1500,
        });
        assert.equal(ackResult.ok, true);
        assert.deepEqual(ackResult.acks, [["client got ping"]]);
      } finally {
        a.close();
        b.close();
      }
    });

    await test("msgpack: connection state recovery replays missed events", async () => {
      const socket = recordEvents(
        io(BASE, {
          parser: msgpackParser,
          reconnection: true,
          reconnectionDelay: 100,
          reconnectionDelayMax: 200,
          auth: { token: "recover-me" },
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "mp-rec");
        await emitAck(socket, "set-data", { counter: 9 });

        await post(BASE, "/admin/broadcast", { event: "mp-tick", args: [1], room: "mp-rec" });
        assert.deepEqual(stripOffset(await waitEvent(socket, "mp-tick")), [1]);

        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(100);
        await post(BASE, "/admin/broadcast", { event: "mp-tick", args: [2], room: "mp-rec" });

        await waitEvent(socket, "connect", 8000);
        assert.equal(socket.recovered, true, "client should report recovered=true");
        assert.equal(socket.id, firstSid, "socket id must be restored");
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.ok(who.rooms.includes("mp-rec"), "rooms must be restored");
        assert.deepEqual(who.data, { counter: 9 });
        assert.deepEqual(stripOffset(await waitEvent(socket, "mp-tick", 3000)), [2], "missed event must be replayed");
      } finally {
        socket.close();
      }
    });
  } finally {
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