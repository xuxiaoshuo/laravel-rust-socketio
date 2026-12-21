// Redis Streams chaos / resilience e2e tests.
//
// Scenarios:
//   1. A node starts while Redis is down: local traffic works, cluster operations fail with
//      errors (counted in metrics), and consumers recover automatically once Redis starts.
//   2. A two-node cluster keeps its Engine.IO connections while Redis is killed and restarted;
//      heartbeats and stream/reply consumers reconnect and cluster operations resume
//      (broadcast, broadcast-with-ack, fetchSockets, connection state recovery).
//
// Usage: node chaos.mjs   (set REDIS_SERVER to override the redis-server binary path)
import { spawn } from "node:child_process";
import net from "node:net";
import { existsSync, mkdirSync, rmSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { io } from "socket.io-client";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exe =
  process.env.CHAT_SERVER ||
  path.join(root, "target", "debug", "examples", `chat_server${process.platform === "win32" ? ".exe" : ""}`);
const redisServer =
  process.env.REDIS_SERVER ||
  (process.platform === "win32"
    ? "D:\\software\\laragon\\bin\\redis\\redis-x64-5.0.14.1\\redis-server.exe"
    : "redis-server");
const REDIS_PORT = Number(process.env.CHAOS_REDIS_PORT || 6391);
const NODE1_PORT = Number(process.env.CHAOS_NODE1_PORT || 3201);
const NODE2_PORT = Number(process.env.CHAOS_NODE2_PORT || 3202);
const STREAM = `chaos-stream-${Date.now()}`;
const NODE1 = `http://127.0.0.1:${NODE1_PORT}`;
const NODE2 = `http://127.0.0.1:${NODE2_PORT}`;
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

function waitEvent(socket, event, timeout = 8000) {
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
    const timer = setTimeout(() => reject(new Error(`ack timeout for "${event}"`)), 8000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

function stripOffset(args) {
  const copy = [...args];
  if (copy.length > 0 && typeof copy[copy.length - 1] === "string" && /^(?:local-)?\d+-\d+$/.test(copy[copy.length - 1])) copy.pop();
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

async function getMetrics(host) {
  const response = await fetch(`${host}/admin/metrics`);
  const payload = await response.json();
  assert.equal(payload.ok, true);
  return payload.metrics;
}

async function waitFor(condition, timeout = 12000, label = "condition") {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return;
    await sleep(50);
  }
  throw new Error(`timeout waiting for ${label}`);
}

async function waitHttp(url, timeout = 15000) {
  await waitFor(
    async () => {
      try {
        const response = await fetch(`${url}/socket.io/?EIO=4&transport=polling`);
        return response.status === 200 || response.status === 400;
      } catch {
        return false;
      }
    },
    timeout,
    `server at ${url}`,
  );
}

const redisListening = () =>
  new Promise((resolve) => {
    const probe = net.connect({ port: REDIS_PORT, host: "127.0.0.1" });
    probe.once("connect", () => {
      probe.destroy();
      resolve(true);
    });
    probe.once("error", () => resolve(false));
  });

async function waitRedis(up, timeout = 12000) {
  await waitFor(async () => (await redisListening()) === up, timeout, `redis ${up ? "up" : "down"}`);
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

async function main() {
  for (const [label, file] of [
    ["example binary", exe],
    ["redis-server", redisServer],
  ]) {
    if (!existsSync(file)) throw new Error(`${label} not found: ${file}`);
  }
  const tmpDir = path.join(__dirname, ".redis-tmp-chaos");
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });

  let redis = null;
  let redisLog = "";
  const startRedis = async () => {
    redis = spawn(redisServer, ["--port", String(REDIS_PORT), "--save", "", "--appendonly", "no"], {
      cwd: tmpDir,
      stdio: ["ignore", "pipe", "pipe"],
    });
    redis.stdout.on("data", (chunk) => (redisLog += chunk));
    redis.stderr.on("data", (chunk) => (redisLog += chunk));
    await waitRedis(true);
  };
  const stopRedis = async () => {
    if (!redis) return;
    const child = redis;
    redis = null;
    await new Promise((resolve) => {
      child.once("exit", resolve);
      child.kill();
      setTimeout(resolve, 2000);
    });
    await waitRedis(false, 8000);
  };

  const spawnNode = (port) => {
    const child = spawn(exe, [], {
      env: {
        ...process.env,
        PORT: String(port),
        PING_INTERVAL_MS: "1500",
        PING_TIMEOUT_MS: "1500",
        RECOVERY_MS: "30000",
        REDIS_URL: `redis://127.0.0.1:${REDIS_PORT}/0`,
        STREAM,
        HEARTBEAT_MS: "300",
        NODE_TTL_MS: "3000",
        REQUEST_TIMEOUT_MS: "4000",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child.__log = "";
    child.stdout.on("data", (chunk) => (child.__log += chunk));
    child.stderr.on("data", (chunk) => (child.__log += chunk));
    return child;
  };

  // Redis is intentionally NOT started yet: node1 must boot without it.
  const node1 = spawnNode(NODE1_PORT);
  let node2 = null;

  try {
    await test("node starts and serves local traffic while Redis is unavailable", async () => {
      await waitHttp(NODE1);
      const socket = await connect(NODE1);
      sockets.push(socket);
      await waitEvent(socket, "welcome");
      await emitAck(socket, "join", "chaos-local");
      await emitAck(socket, "ack-me", { before: "redis" });
      drain(socket, "local-down");
      const local = await post(NODE1, "/admin/broadcast", { event: "local-down", args: [7], local: true });
      assert.equal(local.ok, true, JSON.stringify(local));
      assert.deepEqual(stripOffset(await waitEvent(socket, "local-down")), [7]);
      // A cluster broadcast must report an error instead of silently succeeding.
      const cluster = await post(NODE1, "/admin/broadcast", { event: "cluster-down", args: [1] });
      assert.equal(cluster.ok, false, JSON.stringify(cluster));
      const metrics = await getMetrics(NODE1);
      assert.ok(metrics.redis_errors > 0, `expected redis_errors > 0, got ${JSON.stringify(metrics)}`);
      assert.equal(metrics.redis_reconnects, 0);
      socket.close();
      sockets.pop();
    });

    await test("consumers reconnect automatically once Redis comes up", async () => {
      await startRedis();
      await waitFor(
        async () => {
          const metrics = await getMetrics(NODE1);
          return metrics.redis_reconnects >= 3; // heartbeat + stream consumer + reply consumer
        },
        20000,
        "node1 background loops to reconnect",
      );
      const socket = await connect(NODE1);
      sockets.push(socket);
      try {
        await emitAck(socket, "join", "chaos-recovered");
        await sleep(150);
        const result = await post(NODE1, "/admin/broadcast", { event: "after-redis-up", args: ["ok"], room: "chaos-recovered" });
        assert.equal(result.ok, true, JSON.stringify(result));
        assert.deepEqual(stripOffset(await waitEvent(socket, "after-redis-up")), ["ok"]);
      } finally {
        socket.close();
        sockets.pop();
      }
    });

    // Start a second node so the remaining tests exercise a full cluster.
    node2 = spawnNode(NODE2_PORT);
    await waitHttp(NODE2);
    const waitNodesReady = async () => {
      await waitFor(
        async () => {
          const result = await post(NODE1, "/admin/server-emit", {
            event: "cluster-ping",
            args: ["ready"],
            ack: true,
            timeout_ms: 1200,
          });
          return result.ok && result.responses.length === 1;
        },
        12000,
        "both nodes registered in heartbeat registry",
      );
    };
    await waitNodesReady();

    await test("cluster operations work before the outage", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      await emitAck(a, "join", "chaos-room");
      await emitAck(b, "join", "chaos-room");
      await sleep(150);
      const result = await post(NODE1, "/admin/broadcast", { event: "pre-outage", args: [1], room: "chaos-room" });
      assert.equal(result.ok, true, JSON.stringify(result));
      assert.deepEqual(stripOffset(await waitEvent(a, "pre-outage")), [1]);
      assert.deepEqual(stripOffset(await waitEvent(b, "pre-outage")), [1]);
      const fetched = await post(NODE1, "/admin/fetch", { room: "chaos-room" });
      assert.equal(fetched.sockets.length, 2);
      a.close();
      b.close();
      sockets.splice(sockets.indexOf(a), 1);
      sockets.splice(sockets.indexOf(b), 1);
    });

    let node1ErrorsBefore = 0;
    let node2ReconnectsBefore = 0;
    let node1ReconnectsBefore = 0;

    await test("Engine.IO connections survive a Redis outage and failures are counted", async () => {
      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      const before1 = await getMetrics(NODE1);
      const before2 = await getMetrics(NODE2);
      node1ErrorsBefore = before1.redis_errors;
      node1ReconnectsBefore = before1.redis_reconnects;
      node2ReconnectsBefore = before2.redis_reconnects;

      await stopRedis();
      await sleep(1200);

      // Clients stay connected and local event handling keeps working without Redis.
      assert.equal(a.connected, true);
      assert.equal(b.connected, true);
      await emitAck(a, "ack-me", "during-outage");
      await emitAck(b, "ack-me", "during-outage");
      const during1 = await getMetrics(NODE1);
      const during2 = await getMetrics(NODE2);
      assert.ok(during1.redis_errors > node1ErrorsBefore, `node1 redis_errors ${node1ErrorsBefore} -> ${during1.redis_errors}`);
      assert.ok(during2.redis_errors > 0, `node2 redis_errors ${during2.redis_errors}`);
      a.close();
      b.close();
      sockets.splice(sockets.indexOf(a), 1);
      sockets.splice(sockets.indexOf(b), 1);
    });

    await test("cluster broadcasts, acks, fetch and recovery resume after Redis restarts", async () => {
      await startRedis();
      await waitFor(
        async () => {
          const m1 = await getMetrics(NODE1);
          const m2 = await getMetrics(NODE2);
          return m1.redis_reconnects > node1ReconnectsBefore && m2.redis_reconnects > node2ReconnectsBefore;
        },
        20000,
        "consumers/heartbeats to reconnect after Redis restart",
      );
      await waitNodesReady();

      const a = await connect(NODE1);
      const b = await connect(NODE2);
      sockets.push(a, b);
      try {
        await emitAck(a, "join", "chaos-resume");
        await emitAck(b, "join", "chaos-resume");
        await emitAck(a, "set-data", { who: "node1" });
        await emitAck(b, "set-data", { who: "node2" });
        await sleep(200);

        const broadcast = await post(NODE1, "/admin/broadcast", {
          event: "post-outage",
          args: [42],
          room: "chaos-resume",
        });
        assert.equal(broadcast.ok, true, JSON.stringify(broadcast));
        assert.deepEqual(stripOffset(await waitEvent(a, "post-outage")), [42]);
        assert.deepEqual(stripOffset(await waitEvent(b, "post-outage")), [42]);

        a.on("ack-me-cluster", (value, callback) => callback(`n1:${value}`));
        b.on("ack-me-cluster", (value, callback) => callback(`n2:${value}`));
        const ack = await post(NODE1, "/admin/broadcast", {
          event: "ack-me-cluster",
          args: ["v"],
          room: "chaos-resume",
          ack: true,
          timeout_ms: 4000,
        });
        assert.equal(ack.ok, true, JSON.stringify(ack));
        assert.deepEqual(ack.acks.map((entry) => entry[0]).sort(), ["n1:v", "n2:v"]);

        const fetched = await post(NODE2, "/admin/fetch", { room: "chaos-resume" });
        assert.equal(fetched.ok, true, JSON.stringify(fetched));
        assert.equal(fetched.sockets.length, 2, JSON.stringify(fetched));
        assert.deepEqual(
          fetched.sockets.map((socket) => socket.data.who).sort(),
          ["node1", "node2"],
        );

        // Connection state recovery uses the restarted stream for replay.
        const recoverer = recordEvents(
          io(NODE2, {
            reconnection: true,
            reconnectionDelay: 150,
            reconnectionDelayMax: 300,
            connectionStateRecovery: { maxDisconnectionDuration: 30000 },
          }),
        );
        sockets.push(recoverer);
        try {
          await waitEvent(recoverer, "connect");
          await waitEvent(recoverer, "welcome");
          const firstSid = recoverer.id;
          await emitAck(recoverer, "join", "chaos-recover");
          await emitAck(recoverer, "set-data", { counter: 7 });
          await post(NODE1, "/admin/broadcast", { event: "tick", args: [1], room: "chaos-recover" });
          assert.deepEqual(stripOffset(await waitEvent(recoverer, "tick")), [1]);

          const closed = await post(NODE2, "/admin/engine-close", { sid: recoverer.io.engine.id });
          assert.equal(closed.ok, true);
          await waitEvent(recoverer, "disconnect");
          await sleep(100);
          await post(NODE1, "/admin/broadcast", { event: "tick", args: [2], room: "chaos-recover" });

          await waitEvent(recoverer, "connect", 10000);
          assert.equal(recoverer.recovered, true);
          assert.equal(recoverer.id, firstSid);
          assert.deepEqual(stripOffset(await waitEvent(recoverer, "tick", 4000)), [2]);
          const [who] = await emitAck(recoverer, "whoami");
          assert.equal(who.recovered, true);
          assert.ok(who.rooms.includes("chaos-recover"));
          assert.deepEqual(who.data, { counter: 7 });
        } finally {
          recoverer.close();
          sockets.splice(sockets.indexOf(recoverer), 1);
        }
      } finally {
        a.close();
        b.close();
        sockets.splice(sockets.indexOf(a), 1);
        sockets.splice(sockets.indexOf(b), 1);
      }
    });
  } finally {
    for (const socket of sockets) {
      try {
        socket.close();
      } catch {
        /* ignore */
      }
    }
    for (const child of [node1, node2, redis]) {
      try {
        child?.kill();
      } catch {
        /* ignore */
      }
    }
    await sleep(400);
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
    console.log("\n--- node2 output ---\n" + (node2?.__log ?? "").slice(-3000));
    console.log("\n--- redis output ---\n" + redisLog.slice(-1500));
    process.exit(1);
  }
}

function drain(socket, event) {
  socket.__buffer?.delete(event);
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});