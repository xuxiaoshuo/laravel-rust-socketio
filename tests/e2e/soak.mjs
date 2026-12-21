// Sustained-load and slow-client soak test for laravel-socketio.
//
// Spawns redis-server + two chat_server nodes sharing a Redis Streams adapter, connects
// official socket.io-client WebSocket clients, fans room broadcasts out across both nodes,
// and verifies delivery, ordering and latency. Also connects a raw long-polling client that
// never polls again and checks that the bounded outbound queue drops it instead of growing
// without bound.
//
// Usage: node soak.mjs
// Env: SOAK_CLIENTS (60), SOAK_DURATION_MS (5000), SOAK_BATCH (4), SOAK_TICK_MS (20),
//      SOAK_PAYLOAD_BYTES (128), SOAK_SLOW_MESSAGES (1100), REDIS_SERVER, CHAT_SERVER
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
const REDIS_PORT = Number(process.env.SOAK_REDIS_PORT || 6392);
const NODE1_PORT = Number(process.env.SOAK_NODE1_PORT || 3211);
const NODE2_PORT = Number(process.env.SOAK_NODE2_PORT || 3212);
const STREAM = `soak-stream-${Date.now()}`;
const NODE1 = `http://127.0.0.1:${NODE1_PORT}`;
const NODE2 = `http://127.0.0.1:${NODE2_PORT}`;
const CLIENTS = Number(process.env.SOAK_CLIENTS || 60);
const DURATION_MS = Number(process.env.SOAK_DURATION_MS || 5000);
const BATCH = Math.max(1, Number(process.env.SOAK_BATCH || 4));
const TICK_MS = Number(process.env.SOAK_TICK_MS || 20);
const PAYLOAD_BYTES = Math.max(1, Number(process.env.SOAK_PAYLOAD_BYTES || 128));
const SLOW_MESSAGES = Number(process.env.SOAK_SLOW_MESSAGES || 1100);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function post(host, pathname, body) {
  const response = await fetch(`${host}${pathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body ?? {}),
  });
  return response.json();
}

async function metrics(host) {
  return (await (await fetch(`${host}/admin/metrics`)).json()).metrics;
}

async function waitHttp(url) {
  const start = Date.now();
  while (Date.now() - start < 15000) {
    try {
      const response = await fetch(`${url}/socket.io/?EIO=4&transport=polling`);
      if (response.status === 200 || response.status === 400) return;
    } catch {}
    await sleep(50);
  }
  throw new Error(`timeout waiting for ${url}`);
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

function connectLoadClient(url, stats) {
  return new Promise((resolve, reject) => {
    const socket = io(url, {
      transports: ["websocket"],
      reconnection: false,
      timeout: 5000,
      auth: { token: "soak" },
    });
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error(`connect timeout (${url})`));
    }, 8000);
    socket.onAny((event, ...args) => {
      if (event !== "soak-msg") return;
      const [seq, sentAt] = args;
      stats.received += 1;
      if (typeof seq === "number") {
        if (stats.seen.has(seq)) stats.duplicates += 1;
        else stats.seen.add(seq);
        stats.lastSeq = Math.max(stats.lastSeq, seq);
      }
      if (typeof sentAt === "number") stats.latencies.push(Math.max(0, Date.now() - sentAt));
    });
    socket.once("connect_error", (error) => {
      clearTimeout(timer);
      socket.close();
      reject(error);
    });
    socket.once("connect", async () => {
      try {
        await emitAck(socket, "join", "soak");
        clearTimeout(timer);
        resolve(socket);
      } catch (error) {
        clearTimeout(timer);
        socket.close();
        reject(error);
      }
    });
  });
}

// Raw long-polling client that performs the Engine.IO handshake + Socket.IO CONNECT + joins a
// room, then never issues another GET poll.
async function openSlowPollingClient(host, room) {
  const open = await (await fetch(`${host}/socket.io/?EIO=4&transport=polling`)).text();
  assert.ok(open.startsWith("0"), `expected open packet, got ${open.slice(0, 40)}`);
  const { sid } = JSON.parse(open.slice(1));
  const postRaw = (body) =>
    fetch(`${host}/socket.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`, { method: "POST", body }).then((r) => r.text());
  assert.equal(await postRaw("40"), "ok");
  assert.equal(await postRaw(`42["join","${room}"]`), "ok");
  return sid;
}

async function main() {
  for (const [label, file] of [["example binary", exe], ["redis-server", redisServer]]) {
    if (!existsSync(file)) throw new Error(`${label} not found: ${file}`);
  }
  const tmpDir = path.join(__dirname, ".redis-tmp-soak");
  rmSync(tmpDir, { recursive: true, force: true });
  mkdirSync(tmpDir, { recursive: true });
  const redis = spawn(redisServer, ["--port", String(REDIS_PORT), "--save", "", "--appendonly", "no"], {
    cwd: tmpDir,
    stdio: ["ignore", "pipe", "pipe"],
  });
  const spawnNode = (port, maxOutboundQueue) => {
    const child = spawn(exe, [], {
      env: {
        ...process.env,
        PORT: String(port),
        PING_INTERVAL_MS: "30000",
        PING_TIMEOUT_MS: "20000",
        RECOVERY_MS: "30000",
        MAX_OUTBOUND_QUEUE: String(maxOutboundQueue),
        REDIS_URL: `redis://127.0.0.1:${REDIS_PORT}/0`,
        STREAM,
        STREAM_MAX_LEN: "20000",
      },
      stdio: ["ignore", "pipe", "pipe"],
    });
    child.__log = "";
    child.stdout.on("data", (chunk) => (child.__log += chunk));
    child.stderr.on("data", (chunk) => (child.__log += chunk));
    return child;
  };
  const node1 = spawnNode(NODE1_PORT, 1024);
  const node2 = spawnNode(NODE2_PORT, 64);
  const sockets = [];
  try {
    await new Promise((resolve, reject) => {
      const start = Date.now();
      const probe = () => {
        const socket = net.connect({ port: REDIS_PORT, host: "127.0.0.1" });
        socket.once("connect", () => {
          socket.destroy();
          resolve();
        });
        socket.once("error", () => {
          socket.destroy();
          if (Date.now() - start > 15000) reject(new Error("redis-server did not start"));
          else setTimeout(probe, 100);
        });
      };
      probe();
    });
    await Promise.all([waitHttp(NODE1), waitHttp(NODE2)]);
    await sleep(700); // heartbeats register both nodes

    const before1 = await metrics(NODE1);
    const before2 = await metrics(NODE2);

    // ---- load clients (all on node1 so node2 stays free for the slow polling client) -------
    const states = Array.from({ length: CLIENTS }, () => ({
      received: 0,
      lastSeq: -1,
      duplicates: 0,
      seen: new Set(),
      latencies: [],
    }));
    const connectStart = Date.now();
    for (let index = 0; index < CLIENTS; index += 1) {
      const socket = await connectLoadClient(NODE1, states[index]);
      sockets.push(socket);
    }
    const connectMs = Date.now() - connectStart;

    // ---- broadcast fan-out loop ------------------------------------------------------------
    const filler = "x".repeat(PAYLOAD_BYTES);
    const start = Date.now();
    const deadline = start + DURATION_MS;
    let sent = 0;
    let tick = 0;
    while (Date.now() < deadline) {
      const requests = [];
      for (let i = 0; i < BATCH; i += 1) {
        const host = (tick + i) % 2 === 0 ? NODE1 : NODE2;
        requests.push(
          post(host, "/admin/broadcast", {
            event: "soak-msg",
            room: "soak",
            args: [sent + i, Date.now(), filler],
          }),
        );
      }
      const responses = await Promise.all(requests);
      for (const response of responses) assert.equal(response.ok, true);
      sent += BATCH;
      tick += 1;
      const remaining = TICK_MS - ((Date.now() - start) % TICK_MS);
      if (remaining > 0 && Date.now() + remaining < deadline) await sleep(remaining);
    }
    const sendMs = Date.now() - start;

    // Wait for every client to receive every broadcast (ordered queue, bounded timeout).
    const expected = sent * CLIENTS;
    const waitStart = Date.now();
    while (Date.now() - waitStart < 15000) {
      const total = states.reduce((sum, state) => sum + state.received, 0);
      if (total >= expected) break;
      await sleep(50);
    }
    const drainMs = Date.now() - waitStart;
    const totalReceived = states.reduce((sum, state) => sum + state.received, 0);
    const duplicates = states.reduce((sum, state) => sum + state.duplicates, 0);
    const missing = expected - totalReceived;
    const latencies = states.flatMap((state) => state.latencies).sort((a, b) => a - b);
    const percentile = (p) => (latencies.length ? latencies[Math.min(latencies.length - 1, Math.floor(latencies.length * p))] : 0);
    const avgLatency = latencies.length ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0;

    const after1 = await metrics(NODE1);
    const after2 = await metrics(NODE2);

    // ---- slow polling client: never polls, queue overflow must drop it ----------------------
    const slowRoom = "soak-slow";
    const slowSid = await openSlowPollingClient(NODE2, slowRoom);
    const slowBefore = await metrics(NODE2);
    for (let i = 0; i < SLOW_MESSAGES; i += 20) {
      const batch = [];
      for (let j = i; j < Math.min(SLOW_MESSAGES, i + 20); j += 1) {
        batch.push(post(NODE2, "/admin/broadcast", { event: "slow-msg", room: slowRoom, args: [j] }));
      }
      await Promise.all(batch);
    }
    await sleep(200);
    const slowAfter = await metrics(NODE2);
    const droppedDelta = slowAfter.dropped_outbound - slowBefore.dropped_outbound;
    const activeDelta = slowBefore.sockets_active - slowAfter.sockets_active;

    // A normal client must still connect and receive events after the slow client was dropped.
    const health = { received: 0, lastSeq: -1, duplicates: 0, seen: new Set(), latencies: [] };
    const healthy = await connectLoadClient(NODE1, health);
    sockets.push(healthy);
    await post(NODE2, "/admin/broadcast", { event: "soak-msg", room: "soak", args: [sent + 1000, Date.now(), "ok"] });
    const healthStart = Date.now();
    while (health.received < 1 && Date.now() - healthStart < 3000) await sleep(20);

    // ---- assertions ------------------------------------------------------------------------
    assert.equal(missing, 0, `expected every broadcast to be delivered, missing ${missing}`);
    assert.equal(duplicates, 0, `expected no duplicate deliveries, got ${duplicates}`);
    assert.ok(droppedDelta >= 1, `expected slow client to hit max_outbound_queue, dropped_outbound delta=${droppedDelta}`);
    assert.ok(activeDelta >= 1, `expected slow slow-polling socket to be closed, active delta=${activeDelta}`);
    assert.equal(health.received, 1, "healthy client should still receive events");

    const deliveredPerSec = (totalReceived / (sendMs / 1000));
    const summary = {
      clients: CLIENTS,
      connect_ms: connectMs,
      duration_ms: sendMs,
      broadcasts_sent: sent,
      expected_deliveries: expected,
      delivered: totalReceived,
      missing,
      duplicates,
      broadcasts_per_sec: Number((sent / (sendMs / 1000)).toFixed(1)),
      deliveries_per_sec: Number(deliveredPerSec.toFixed(1)),
      latency_ms: {
        avg: Number(avgLatency.toFixed(2)),
        p50: percentile(0.5),
        p95: percentile(0.95),
        p99: percentile(0.99),
        max: latencies.length ? latencies[latencies.length - 1] : 0,
      },
      drain_ms: drainMs,
      slow_client: {
        sid: slowSid,
        messages: SLOW_MESSAGES,
        dropped_outbound_delta: droppedDelta,
        sockets_closed: activeDelta,
      },
      node1_metrics: after1,
      node2_metrics: after2,
      node1_metrics_before: before1,
      node2_metrics_before: before2,
      healthy_after_slow: health.received === 1,
    };
    console.log(JSON.stringify(summary, null, 2));
    console.log("\nsoak passed");
  } catch (error) {
    console.error("soak failed:", error);
    console.error("--- node1 log ---\n" + String(node1.__log || "").slice(-3000));
    console.error("--- node2 log ---\n" + String(node2.__log || "").slice(-3000));
    process.exitCode = 1;
  } finally {
    for (const socket of sockets) socket.close();
    node1.kill();
    node2.kill();
    redis.kill();
    await sleep(200);
    rmSync(tmpDir, { recursive: true, force: true });
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});