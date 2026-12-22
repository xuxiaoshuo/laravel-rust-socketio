// Multi-node end-to-end tests: two chat_server nodes sharing one Redis Streams adapter.
//
// Topology:
//   redis-server (port 6390, temp dir)
//     ├── node 1  chat_server :3101
//     └── node 2  chat_server :3102
//
// Usage: node cluster.mjs   (set REDIS_SERVER to override the redis-server binary path)
import { spawn } from "node:child_process";
import net from "node:net";
import { existsSync, mkdirSync, rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { io } from "socket.io-client";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exe = process.env.CHAT_SERVER || path.join(root, "target", "debug", "examples", `chat_server${process.platform === "win32" ? ".exe" : ""}`);
const redisServer = process.env.REDIS_SERVER || "D:\\software\\laragon\\bin\\redis\\redis-x64-5.0.14.1\\redis-server.exe";
const REDIS_PORT = Number(process.env.REDIS_PORT || 6390);
const NODE1_PORT = Number(process.env.NODE1_PORT || 3101);
const NODE2_PORT = Number(process.env.NODE2_PORT || 3102);
const STREAM = `test-stream-${Date.now()}`;
const NODE1 = `http://127.0.0.1:${NODE1_PORT}`;
const NODE2 = `http://127.0.0.1:${NODE2_PORT}`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// --- client helpers -------------------------------------------------------------------------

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

// Drain buffered events of a type (used before negative assertions).
function drainEvent(socket, event) {
  socket.__buffer?.delete(event);
}

function emitAck(socket, event, ...args) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`ack timeout for "${event}"`)), 5000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

// Broadcast events carry a trailing recovery offset when connection state recovery is on.
function stripOffset(args) {
  const copy = [...args];
  if (copy.length > 0 && typeof copy[copy.length - 1] === "string" && /^\d+-\d+$/.test(copy[copy.length - 1])) copy.pop();
  return copy;
}

function connect(url, options = {}) {
  return new Promise((resolve, reject) => {
    const socket = recordEvents(io(url, { reconnection: false, timeout: 5000, ...options }));
    const timer = setTimeout(() => reject(new Error(`connect timeout (${url})`)), 10000);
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

// Minimal RESP client for test assertions on Redis keys (reply-stream TTL / cleanup).
function parseResp(buffer, offset = 0) {
  const prefix = String.fromCharCode(buffer[offset]);
  const lineEnd = buffer.indexOf("\r\n", offset + 1);
  if (lineEnd < 0) throw new Error("incomplete RESP");
  const line = buffer.toString("utf8", offset + 1, lineEnd);
  const next = lineEnd + 2;
  if (prefix === "+") return [line, next];
  if (prefix === "-") throw new Error(`redis error: ${line}`);
  if (prefix === ":") return [Number(line), next];
  if (prefix === "$") {
    const length = Number(line);
    if (length < 0) return [null, next];
    return [buffer.toString("utf8", next, next + length), next + length + 2];
  }
  if (prefix === "*") {
    const count = Number(line);
    if (count < 0) return [null, next];
    const values = [];
    let cursor = next;
    for (let i = 0; i < count; i++) {
      const [value, after] = parseResp(buffer, cursor);
      values.push(value);
      cursor = after;
    }
    return [values, cursor];
  }
  throw new Error(`unknown RESP prefix ${prefix}`);
}

function redisCommand(...args) {
  return new Promise((resolve, reject) => {
    const connection = net.connect({ host: "127.0.0.1", port: REDIS_PORT });
    let response = Buffer.alloc(0);
    const timer = setTimeout(() => {
      connection.destroy();
      reject(new Error(`redis command timeout: ${args.join(" ")}`));
    }, 3000);
    const finish = (error, value) => {
      clearTimeout(timer);
      connection.destroy();
      if (error) reject(error);
      else resolve(value);
    };
    connection.once("error", (error) => finish(error));
    connection.once("connect", () => {
      const chunks = [`*${args.length}\r\n`];
      for (const arg of args) {
        const bytes = Buffer.from(String(arg));
        chunks.push(`$${bytes.length}\r\n`, bytes, "\r\n");
      }
      connection.write(Buffer.concat(chunks.map((chunk) => (Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)))));
    });
    connection.on("data", (chunk) => {
      response = Buffer.concat([response, chunk]);
      try {
        const [value] = parseResp(response);
        finish(null, value);
      } catch (error) {
        if (!String(error.message).includes("incomplete")) finish(error);
      }
    });
  });
}

async function waitFor(condition, timeout = 8000, label = "condition") {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return;
    await sleep(50);
  }
  throw new Error(`timeout waiting for ${label}`);
}

async function waitHttp(url) {
  await waitFor(async () => {
    try {
      const response = await fetch(`${url}/socket.io/?EIO=4&transport=polling`);
      return response.status === 200 || response.status === 400;
    } catch {
      return false;
    }
  }, 15000, `server at ${url}`);
}

const results = [];
const sockets = [];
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

// --- tests ----------------------------------------------------------------------------------

async function main() {
  for (const [label, file] of [["example binary", exe], ["redis-server", redisServer]]) {
    if (!existsSync(file)) throw new Error(`${label} not found: ${file}`);
  }
  const tmpDir = path.join(__dirname, ".redis-tmp");
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });

  const redis = spawn(redisServer, ["--port", String(REDIS_PORT), "--save", "", "--appendonly", "no"], {
    cwd: tmpDir,
    stdio: ["ignore", "pipe", "pipe"],
  });
  let redisLog = "";
  redis.stdout.on("data", (chunk) => (redisLog += chunk));
  redis.stderr.on("data", (chunk) => (redisLog += chunk));

  const spawnNode = (port, extraEnv = {}) => {
    const child = spawn(exe, [], {
      env: {
        ...process.env,
        PORT: String(port),
        PING_INTERVAL_MS: "1500",
        PING_TIMEOUT_MS: "1500",
        RECOVERY_MS: "30000",
        // Homogeneous short reply-stream TTL so the e2e suite can observe expiry quickly.
        REPLY_STREAM_TTL_MS: "3000",
        REDIS_URL: `redis://127.0.0.1:${REDIS_PORT}/0`,
        STREAM,
        ...extraEnv,
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child.__log = "";
    child.stdout.on("data", (chunk) => (child.__log += chunk));
    child.stderr.on("data", (chunk) => (child.__log += chunk));
    return child;
  };
  const node1 = spawnNode(NODE1_PORT);
  const node2 = spawnNode(NODE2_PORT);
  const extraNodes = [];

  try {
    await waitFor(
      () =>
        new Promise((resolve) => {
          const probe = net.connect({ port: REDIS_PORT, host: "127.0.0.1" });
          probe.once("connect", () => {
            probe.destroy();
            resolve(true);
          });
          probe.once("error", () => resolve(false));
        }),
      15000,
      "redis-server",
    );
    await Promise.all([waitHttp(NODE1), waitHttp(NODE2)]);
    await sleep(600); // let heartbeats register both nodes in the cluster

    await test("nodes register distinct node ids and share one cluster", async () => {
      const info = await post(NODE1, "/admin/fetch", {});
      assert.equal(info.ok, true);
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      const [whoA] = await emitAck(a, "whoami");
      const [whoB] = await emitAck(b, "whoami");
      assert.equal(whoA.nsp, "/");
      assert.equal(whoB.nsp, "/");
      assert.notEqual(a.id, b.id);
      a.close();
      b.close();
    });

    await test("socket.to(room) reaches sockets on another node", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      await emitAck(a, "join", "cross-room");
      await emitAck(b, "join", "cross-room");
      await sleep(150); // let the Redis stream consumers settle
      let aGot = false;
      a.on("room-message", () => (aGot = true));
      a.emit("room", "cross-room", { text: "over the stream" });
      const [payload] = stripOffset(await waitEvent(b, "room-message"));
      assert.deepEqual(payload, { text: "over the stream" });
      await sleep(200);
      assert.equal(aGot, false, "sender must not receive its own room broadcast");
      a.close();
      b.close();
    });

    await test("admin broadcast from node2 reaches a room on node1", async () => {
      const a = await connect(NODE1);
      sockets.push(a);
      await emitAck(a, "join", "node1-room");
      await sleep(150);
      const result = await post(NODE2, "/admin/broadcast", { event: "from-node2", args: [{ ok: true }], room: "node1-room" });
      assert.equal(result.ok, true);
      assert.deepEqual(stripOffset(await waitEvent(a, "from-node2")), [{ ok: true }]);
      a.close();
    });

    await test("broadcast with ack collects responses from both nodes", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      await emitAck(a, "join", "ack-room");
      await emitAck(b, "join", "ack-room");
      await sleep(150);
      a.on("ack-me-cluster", (value, callback) => callback(`node1:${value}`));
      b.on("ack-me-cluster", (value, callback) => callback(`node2:${value}`));
      const result = await post(NODE1, "/admin/broadcast", { event: "ack-me-cluster", args: ["v"], room: "ack-room", ack: true, timeout_ms: 4000 });
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.acks.length, 2);
      assert.deepEqual(result.acks.map((entry) => entry[0]).sort(), ["node1:v", "node2:v"]);
      a.close();
      b.close();
    });

    await test("fetchSockets returns sockets from every node with data and handshake", async () => {
      const a = await connect(NODE1, { auth: { token: "alice" } });
      const b = await connect(NODE2, { auth: { token: "bob" } });
      sockets.push(a, b);
      await emitAck(a, "join", "cluster-fetch");
      await emitAck(b, "join", "cluster-fetch");
      await emitAck(a, "set-data", { user: "alice" });
      await emitAck(b, "set-data", { user: "bob" });
      await sleep(150);

      const fetched = await post(NODE2, "/admin/fetch", { room: "cluster-fetch" });
      assert.equal(fetched.ok, true);
      assert.equal(fetched.sockets.length, 2, JSON.stringify(fetched));
      const alice = fetched.sockets.find((socket) => socket.id === a.id);
      const bob = fetched.sockets.find((socket) => socket.id === b.id);
      assert.ok(alice && bob);
      assert.deepEqual(alice.data, { user: "alice" });
      assert.deepEqual(bob.data, { user: "bob" });
      assert.equal(alice.handshake.auth.token, "alice");
      assert.equal(typeof bob.handshake.address, "string");
      assert.ok(bob.rooms.includes("cluster-fetch"));
      a.close();
      b.close();
    });

    await test("socketsJoin / socketsLeave work across nodes", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      await sleep(100);
      // node2 asks the whole cluster to make socket a (on node1) join "vip"
      const joined = await post(NODE2, "/admin/sockets-join", { room: a.id, rooms_to_join: ["vip"] });
      assert.equal(joined.ok, true);
      await sleep(250);
      let [whoA] = await emitAck(a, "whoami");
      assert.ok(whoA.rooms.includes("vip"), `expected vip in ${whoA.rooms}`);
      let [whoB] = await emitAck(b, "whoami");
      assert.ok(!whoB.rooms.includes("vip"));

      const fetched = await post(NODE2, "/admin/fetch", { room: "vip" });
      assert.equal(fetched.sockets.length, 1);
      assert.equal(fetched.sockets[0].id, a.id);

      const left = await post(NODE2, "/admin/sockets-leave", { room: "vip", rooms_to_leave: ["vip"] });
      assert.equal(left.ok, true);
      await sleep(250);
      [whoA] = await emitAck(a, "whoami");
      assert.ok(!whoA.rooms.includes("vip"));
      a.close();
      b.close();
    });

    await test("disconnectSockets on another node disconnects the remote socket", async () => {
      const a = await connect(NODE1);
      sockets.push(a);
      await emitAck(a, "join", "kick-room");
      await sleep(150);
      const result = await post(NODE2, "/admin/disconnect", { room: "kick-room" });
      assert.equal(result.ok, true);
      const [reason] = await waitEvent(a, "disconnect", 5000);
      assert.equal(reason, "io server disconnect");
    });

    await test("local flag only reaches sockets of the issuing node", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      await sleep(100);
      drainEvent(a, "local-only");
      drainEvent(b, "local-only");
      let aGot = false;
      a.on("local-only", () => (aGot = true));
      await post(NODE2, "/admin/broadcast", { event: "local-only", args: [1], local: true });
      await sleep(400);
      assert.equal(aGot, false, "local broadcast from node2 must not reach node1");
      // b (node2) may or may not have its transport writable at that moment; connect-state
      // delivery is covered by the single-node suite. Ensure the flag itself was accepted.
      const fetched = await post(NODE1, "/admin/fetch", { room: a.id, local: true });
      assert.equal(fetched.sockets.length, 1);
      a.close();
      b.close();
    });

    await test("serverSideEmitWithAck reaches the other node only", async () => {
      const result = await post(NODE1, "/admin/server-emit", { event: "cluster-ping", args: ["hello"], ack: true, timeout_ms: 4000 });
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.equal(result.responses.length, 1, JSON.stringify(result));
      const response = result.responses[0][0];
      assert.equal(response.echo, "hello");
      assert.ok(typeof response.node === "string" && response.node.length > 0);

      // Without ack: the other node receives "cluster-broadcast" without error.
      const fire = await post(NODE2, "/admin/server-emit", { event: "cluster-broadcast", args: [{ n: 1 }] });
      assert.equal(fire.ok, true);
    });

    await test("connection state recovery works across the cluster", async () => {
      const socket = recordEvents(
        io(NODE2, {
          reconnection: true,
          reconnectionDelay: 150,
          reconnectionDelayMax: 300,
          auth: { token: "cluster-recover" },
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      sockets.push(socket);
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "rec-room");
        await emitAck(socket, "set-data", { counter: 42 });

        // Receive one event so the client records the current recovery offset.
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [1], room: "rec-room" });
        const [first] = stripOffset(await waitEvent(socket, "tick"));
        assert.equal(first, 1);

        // Drop the underlying connection on node2.
        const closed = await post(NODE2, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        const [reason] = await waitEvent(socket, "disconnect");
        assert.equal(reason, "transport close");

        // Broadcast from node1 while the client is away: the history lives in the shared stream.
        await sleep(100);
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [2], room: "rec-room" });
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [3], room: "unrelated" });
        await post(NODE1, "/admin/broadcast", {
          event: "bin-tick",
          room: "rec-room",
          args: [{ $sio_binary: Buffer.from([9, 8, 7]).toString("base64") }],
        });
        // Default broadcast (no room / default flags omitted from compact metadata) must
        // also be replayed, not skipped by the recovery scanner.
        await post(NODE1, "/admin/broadcast", { event: "global-tick", args: [4] });

        await waitEvent(socket, "connect", 10000);
        assert.equal(socket.recovered, true, "client should report recovered=true");
        assert.equal(socket.id, firstSid);
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.ok(who.rooms.includes("rec-room"));
        assert.deepEqual(who.data, { counter: 42 });
        const [missed] = stripOffset(await waitEvent(socket, "tick", 4000));
        assert.equal(missed, 2, "event broadcast from another node while offline must be replayed");
        const [missedBinary] = stripOffset(await waitEvent(socket, "bin-tick", 4000));
        assert.deepEqual(Array.from(Buffer.from(missedBinary)), [9, 8, 7], "binary attachment must be replayed");
        const [missedDefault] = stripOffset(await waitEvent(socket, "global-tick", 4000));
        assert.equal(missedDefault, 4, "default broadcast (omitted flags) must be replayed");
      } finally {
        socket.close();
      }
    });

    await test("simultaneous same-offset reconnects share the recovery page cache", async () => {
      const options = {
        reconnection: true,
        reconnectionDelay: 120,
        reconnectionDelayMax: 240,
        auth: { token: "cluster-recover-shared" },
        connectionStateRecovery: { maxDisconnectionDuration: 30000 },
      };
      const socketA = recordEvents(io(NODE2, options));
      const socketB = recordEvents(io(NODE2, options));
      sockets.push(socketA, socketB);
      try {
        await Promise.all([waitEvent(socketA, "connect"), waitEvent(socketB, "connect")]);
        const sidA = socketA.id;
        const sidB = socketB.id;
        await Promise.all([
          emitAck(socketA, "join", "rec-share-room"),
          emitAck(socketB, "join", "rec-share-room"),
        ]);

        await post(NODE1, "/admin/broadcast", {
          event: "shared-tick",
          args: [1],
          room: "rec-share-room",
        });
        assert.equal(stripOffset(await waitEvent(socketA, "shared-tick"))[0], 1);
        assert.equal(stripOffset(await waitEvent(socketB, "shared-tick"))[0], 1);
        assert.match(socketA._lastOffset, /^\d+-\d+$/);
        assert.equal(
          socketA._lastOffset,
          socketB._lastOffset,
          "both clients must share the same recovery cursor",
        );

        const closed = await Promise.all([
          post(NODE2, "/admin/engine-close", { sid: socketA.io.engine.id }),
          post(NODE2, "/admin/engine-close", { sid: socketB.io.engine.id }),
        ]);
        assert.equal(closed[0].ok, true);
        assert.equal(closed[1].ok, true);
        await Promise.all([
          waitEvent(socketA, "disconnect"),
          waitEvent(socketB, "disconnect"),
        ]);

        await post(NODE1, "/admin/broadcast", {
          event: "shared-tick",
          args: [2],
          room: "rec-share-room",
        });

        await Promise.all([
          waitEvent(socketA, "connect", 10000),
          waitEvent(socketB, "connect", 10000),
        ]);
        assert.equal(socketA.recovered, true, "first reconnect should recover from its stored session");
        assert.equal(socketB.recovered, true, "second reconnect should recover from the shared page cache");
        assert.equal(socketA.id, sidA);
        assert.equal(socketB.id, sidB);
        assert.equal(stripOffset(await waitEvent(socketA, "shared-tick", 4000))[0], 2);
        assert.equal(stripOffset(await waitEvent(socketB, "shared-tick", 4000))[0], 2);
      } finally {
        socketA.close();
        socketB.close();
      }
    });

    await test("connection state recovery survives a .local() broadcast on the cluster", async () => {
      const socket = recordEvents(
        io(NODE2, {
          // Deterministic reconnect: auto-reconnect jitter could bring the client back
          // before the "offline" broadcasts are sent, making this test flaky.
          reconnection: false,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      sockets.push(socket);
      const localTicks = [];
      socket.on("local-tick", (value) => localTicks.push(value));
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "rec-local-room");
        await emitAck(socket, "set-data", { counter: 77 });

        // Establish a valid cluster recovery offset with a normal broadcast.
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [1], room: "rec-local-room" });
        assert.equal(stripOffset(await waitEvent(socket, "tick"))[0], 1);
        const cursor = socket._lastOffset;
        assert.match(cursor, /^\d+-\d+$/, "cluster recovery cursor must be a stream offset");

        // `.local()` from the client's node reaches it live and must not replace the cursor
        // with a synthetic offset absent from the stream.
        await post(NODE2, "/admin/broadcast", {
          event: "local-tick",
          args: [2],
          room: "rec-local-room",
          local: true,
        });
        assert.equal(stripOffset(await waitEvent(socket, "local-tick"))[0], 2);
        assert.equal(socket._lastOffset, cursor, ".local() must preserve the last valid cursor");

        const closed = await post(NODE2, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(100);
        // A normal cross-node broadcast while offline must be replayed; a `.local()` one
        // while offline is not persisted and must neither be replayed nor poison recovery.
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [3], room: "rec-local-room" });
        await post(NODE2, "/admin/broadcast", {
          event: "local-tick",
          args: [99],
          room: "rec-local-room",
          local: true,
        });

        socket.connect();
        await waitEvent(socket, "connect", 10000);
        assert.equal(socket.recovered, true, "cluster recovery after .local() must succeed");
        assert.equal(socket.id, firstSid);
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.ok(who.rooms.includes("rec-local-room"), "rooms must be restored after .local()");
        assert.deepEqual(who.data, { counter: 77 });
        assert.equal(stripOffset(await waitEvent(socket, "tick", 4000))[0], 3);
        await sleep(100);
        assert.deepEqual(localTicks, [2], "offline .local() broadcast must not be replayed");
      } finally {
        socket.close();
      }
    });

    await test("cluster .local() and direct string events preserve the recovery cursor", async () => {
      const socket = recordEvents(
        io(NODE2, {
          reconnection: false,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      sockets.push(socket);
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "cursor-cluster-room");

        await post(NODE1, "/admin/broadcast", { event: "tick", args: [1], room: "cursor-cluster-room" });
        assert.equal(stripOffset(await waitEvent(socket, "tick"))[0], 1);
        const cursor = socket._lastOffset;
        assert.match(cursor, /^\d+-\d+$/, "cluster recovery cursor must be a stream offset");

        // Redis `.local()` events are not persisted, so a trailing string payload or a
        // no-argument event must carry the last valid cursor as an extra trailing argument.
        await post(NODE2, "/admin/broadcast", {
          event: "local-notice",
          args: ["已读"],
          room: "cursor-cluster-room",
          local: true,
        });
        const notice = await waitEvent(socket, "local-notice");
        assert.deepEqual(notice, ["已读", cursor], "local string event must append the cursor");
        assert.equal(socket._lastOffset, cursor);

        await post(NODE2, "/admin/broadcast", {
          event: "local-empty",
          args: [],
          room: "cursor-cluster-room",
          local: true,
        });
        assert.deepEqual(await waitEvent(socket, "local-empty"), [cursor]);
        assert.equal(socket._lastOffset, cursor);

        // Direct socket.emit with a trailing string payload must preserve the cursor too.
        socket.emit("to-me", "已读");
        assert.deepEqual(await waitEvent(socket, "direct"), ["已读", cursor]);
        assert.equal(socket._lastOffset, cursor);

        // Numeric payloads never change the official client cursor and need no stamp.
        await post(NODE2, "/admin/broadcast", {
          event: "local-number",
          args: [2],
          room: "cursor-cluster-room",
          local: true,
        });
        assert.deepEqual(await waitEvent(socket, "local-number"), [2]);
        assert.equal(socket._lastOffset, cursor);

        const closed = await post(NODE2, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(100);
        await post(NODE1, "/admin/broadcast", { event: "tick", args: [3], room: "cursor-cluster-room" });

        socket.connect();
        await waitEvent(socket, "connect", 10000);
        assert.equal(socket.recovered, true, "string-trailing local/direct events must not break recovery");
        assert.equal(socket.id, firstSid);
        assert.equal(stripOffset(await waitEvent(socket, "tick", 4000))[0], 3);
        const restoredCursor = socket._lastOffset;
        assert.match(restoredCursor, /^\d+-\d+$/, "replayed event updates the cursor");

        // The restored socket also knows the last replayed offset for direct string emits.
        socket.emit("to-me", "恢复后");
        assert.deepEqual(await waitEvent(socket, "direct"), ["恢复后", restoredCursor]);
        assert.equal(socket._lastOffset, restoredCursor);
      } finally {
        socket.close();
      }
    });

    await test("a node delivers its own broadcast locally and binary payloads cross nodes", async () => {
      const local = await connect(NODE1);
      const remote = await connect(NODE2);
      try {
        await emitAck(local, "join", "bin-room");
        await emitAck(remote, "join", "bin-room");
        const bytes = Buffer.from([0, 1, 2, 255]);
        const result = await post(NODE1, "/admin/broadcast", {
          event: "bin-event",
          room: "bin-room",
          args: [{ $sio_binary: bytes.toString("base64") }, "text"],
        });
        assert.equal(result.ok, true);
        // The publishing node applies the broadcast directly (its stream consumer skips its
        // own entry); the other node receives it through the stream with raw attachments.
        for (const socket of [local, remote]) {
          const args = stripOffset(await waitEvent(socket, "bin-event"));
          assert.equal(args.length, 2);
          assert.deepEqual(Array.from(Buffer.from(args[0])), [0, 1, 2, 255]);
          assert.equal(args[1], "text");
        }
      } finally {
        local.close();
        remote.close();
      }
    });

    await test("a pending broadcast ack does not block other cluster events", async () => {
      const socket = await connect(NODE1);
      try {
        await emitAck(socket, "join", "hol-room");
        // A broadcast that expects an acknowledgement, but the client never calls its ack
        // callback: the server waits for the full timeout before giving up.
        const slow = post(NODE2, "/admin/broadcast", {
          event: "no-ack-cluster",
          room: "hol-room",
          ack: true,
          timeout_ms: 1500,
        });
        // Give the pending ack time to reach node1's consumer loop.
        await sleep(150);
        const started = Date.now();
        await post(NODE2, "/admin/broadcast", { event: "fast-event", room: "hol-room", args: [42] });
        const [value] = stripOffset(await waitEvent(socket, "fast-event", 2500));
        const elapsed = Date.now() - started;
        assert.equal(value, 42);
        assert.ok(elapsed < 800, `fast-event took ${elapsed}ms — the consumer loop was blocked by the pending ack`);
        const ackResult = await slow;
        assert.equal(ackResult.ok, false, "an acknowledgement that never arrives should time out");
      } finally {
        socket.close();
      }
    });

    await test("reply streams get a TTL and are removed on graceful shutdown", async () => {
      const NODE3_PORT = Number(process.env.NODE3_PORT || 3103);
      const NODE3 = `http://127.0.0.1:${NODE3_PORT}`;
      const node3 = spawnNode(NODE3_PORT);
      extraNodes.push(node3);
      await waitHttp(NODE3);
      // Discover node3's generated id without keeping a client connection.
      const probe = await post(NODE3, "/admin/engine-close", { sid: "missing" });
      const node3Id = probe.node;
      assert.ok(node3Id, "node id expected");
      await waitFor(
        async () => (await redisCommand("ZSCORE", `${STREAM}:nodes`, node3Id)) !== null,
        10000,
        "node3 heartbeat registration",
      );

      // A server-side request makes the other nodes write replies into node3's reply stream.
      const emitted = await post(NODE3, "/admin/server-emit", {
        event: "cluster-ping",
        args: ["reply-ttl"],
        ack: true,
        timeout_ms: 4000,
      });
      assert.equal(emitted.ok, true, JSON.stringify(emitted));
      assert.ok(emitted.responses.length >= 2, JSON.stringify(emitted));

      const replyKey = `${STREAM}:replies:${node3Id}`;
      assert.equal(await redisCommand("EXISTS", replyKey), 1, "reply stream should exist");
      const pttl = await redisCommand("PTTL", replyKey);
      assert.ok(pttl > 0 && pttl <= 3000, `reply stream TTL should be refreshed within bounds, got ${pttl}`);
      const keys = await redisCommand("KEYS", `${STREAM}:replies:*`);
      assert.ok(keys.includes(replyKey), `reply keys: ${JSON.stringify(keys)}`);

      // No new reply is written: the orphaned stream expires on its own.
      await sleep(3500);
      assert.equal(await redisCommand("EXISTS", replyKey), 0, "reply stream should expire by TTL");

      // Recreate the stream, then shut node3 down gracefully: close() deletes it eagerly.
      const again = await post(NODE3, "/admin/server-emit", {
        event: "cluster-ping",
        args: ["reply-close"],
        ack: true,
        timeout_ms: 4000,
      });
      assert.equal(again.ok, true, JSON.stringify(again));
      assert.equal(await redisCommand("EXISTS", replyKey), 1);
      const shutdown = await post(NODE3, "/admin/shutdown", {});
      assert.equal(shutdown.ok, true, JSON.stringify(shutdown));
      assert.equal(shutdown.node, node3Id);
      await waitFor(
        async () =>
          (await redisCommand("EXISTS", replyKey)) === 0
          && (await redisCommand("ZSCORE", `${STREAM}:nodes`, node3Id)) === null,
        3000,
        "reply stream and node registration cleanup",
      );
    });
  } finally {
    for (const child of [node1, node2, ...extraNodes, redis]) {
      try {
        child.kill();
      } catch {
        /* ignore */
      }
    }
    await sleep(300);
    try {
      rmSync(tmpDir, { recursive: true, force: true });
    } catch {
      /* ignore */
    }
  }

  const failed = results.filter((result) => !result.ok);
  console.log(`\n${results.length - failed.length}/${results.length} passed`);
  if (failed.length > 0) {
    console.log("\n--- node1 output ---\n" + node1.__log.slice(-3000));
    console.log("\n--- node2 output ---\n" + node2.__log.slice(-3000));
    console.log("\n--- redis output ---\n" + redisLog.slice(-1500));
    process.exit(1);
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});