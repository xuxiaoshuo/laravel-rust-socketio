// Production-style benchmark matrix for laravel-socketio.
//
// Usage:
//   cargo build --release --features redis-stream --example chat_server
//   node tests/e2e/matrix.mjs
//   MATRIX_PROFILE=full node tests/e2e/matrix.mjs
//   MATRIX_SCENARIOS=idle,broadcast node tests/e2e/matrix.mjs
//
// Scenarios: idle, broadcast, rooms, binary, slow, cluster, reconnect, recovery.
// The `smoke` profile keeps counts small enough for a developer laptop / CI smoke;
// `full` uses the production-oriented defaults suggested by the review (10k/50k/100k
// connections, 10k rooms x 10 clients, 2/4/8 Redis nodes, 10k reconnect storm, 1k clients
// with 100 offline broadcasts across nodes), which should be run on a dedicated load
// generator with a raised Node heap / ulimit.
import { execFileSync, spawn } from "node:child_process";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { io } from "socket.io-client";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exeName = `chat_server${process.platform === "win32" ? ".exe" : ""}`;
const releaseExe = path.join(root, "target", "release", "examples", exeName);
const debugExe = path.join(root, "target", "debug", "examples", exeName);
const exe = process.env.CHAT_SERVER || (existsSync(releaseExe) ? releaseExe : debugExe);
const redisServer =
  process.env.REDIS_SERVER ||
  (process.platform === "win32"
    ? "D:\\software\\laragon\\bin\\redis\\redis-x64-5.0.14.1\\redis-server.exe"
    : "redis-server");

const PROFILE = process.env.MATRIX_PROFILE || "smoke";
const SCENARIOS = (
  process.env.MATRIX_SCENARIOS || "idle,broadcast,rooms,binary,slow,cluster,reconnect,recovery"
)
  .split(",")
  .map((value) => value.trim())
  .filter(Boolean);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nowMs = () => Number(process.hrtime.bigint()) / 1e6;
const envInt = (name, fallback) => {
  const value = Number.parseInt(process.env[name] ?? "", 10);
  return Number.isFinite(value) && value >= 0 ? value : fallback;
};
const envList = (name, fallback) =>
  process.env[name]
    ? process.env[name]
        .split(",")
        .map((value) => Number.parseInt(value.trim(), 10))
        .filter((value) => Number.isFinite(value) && value > 0)
    : fallback;

const isFull = PROFILE === "full";
const DEFAULTS = {
  idle: {
    counts: envList("MATRIX_IDLE_COUNTS", isFull ? [10000, 50000, 100000] : [200, 1000]),
  },
  broadcast: {
    clients: envInt("MATRIX_BROADCAST_CLIENTS", isFull ? 50000 : 500),
    rounds: envInt("MATRIX_BROADCAST_ROUNDS", isFull ? 20 : 5),
    payloadBytes: envInt("MATRIX_BROADCAST_PAYLOAD_BYTES", 64),
  },
  rooms: {
    rooms: envInt("MATRIX_ROOMS", isFull ? 10000 : 100),
    perRoom: envInt("MATRIX_ROOM_CLIENTS", 10),
    rounds: envInt("MATRIX_ROOM_ROUNDS", isFull ? 5 : 2),
    postConcurrency: envInt("MATRIX_ROOM_POST_CONCURRENCY", 64),
  },
  binary: {
    clients: envInt("MATRIX_BINARY_CLIENTS", isFull ? 100 : 20),
    sizes: envList("MATRIX_BINARY_SIZES", [1024, 64 * 1024, 1024 * 1024]),
    rounds: envInt("MATRIX_BINARY_ROUNDS", isFull ? 5 : 3),
  },
  slow: {
    healthy: envInt("MATRIX_SLOW_HEALTHY", isFull ? 900 : 90),
    ratio: Number(process.env.MATRIX_SLOW_RATIO || 0.1),
    messages: envInt("MATRIX_SLOW_MESSAGES", isFull ? 500 : 120),
    payloadBytes: envInt("MATRIX_SLOW_PAYLOAD_BYTES", 1024),
    maxOutboundBytes: envInt("MATRIX_SLOW_MAX_OUTBOUND_BYTES", 64 * 1024),
  },
  cluster: {
    nodes: envList("MATRIX_CLUSTER_NODES", isFull ? [2, 4, 8] : [2, 4]),
    clientsPerNode: envInt("MATRIX_CLUSTER_CLIENTS_PER_NODE", isFull ? 500 : 25),
    rounds: envInt("MATRIX_CLUSTER_ROUNDS", isFull ? 10 : 3),
  },
  reconnect: {
    clients: envInt("MATRIX_RECONNECT_CLIENTS", isFull ? 10000 : 200),
  },
  recovery: {
    clients: envInt("MATRIX_RECOVERY_CLIENTS", isFull ? 1000 : 40),
    offlineBroadcasts: envInt("MATRIX_RECOVERY_OFFLINE_BROADCASTS", isFull ? 100 : 10),
    budgetClients: envInt("MATRIX_RECOVERY_BUDGET_CLIENTS", isFull ? 40 : 10),
    budgetMessages: envInt("MATRIX_RECOVERY_BUDGET_MESSAGES", isFull ? 30 : 12),
    budgetPayloadBytes: envInt("MATRIX_RECOVERY_BUDGET_PAYLOAD_BYTES", 512),
    replayBudgetBytes: envInt("MATRIX_RECOVERY_REPLAY_BUDGET_BYTES", 4096),
  },
};
const CONNECT_CONCURRENCY = Math.max(1, envInt("MATRIX_CONNECT_CONCURRENCY", 64));
const CONNECT_TIMEOUT_MS = envInt("MATRIX_CONNECT_TIMEOUT_MS", 20000);
const LATENCY_CAP = 200000;

let nextPort = envInt("MATRIX_PORT_BASE", 3400);
const allocatePort = () => {
  nextPort += 1;
  return nextPort;
};

const children = new Set();
const tempDirs = new Set();

function cleanupAll() {
  for (const child of children) {
    try {
      child.kill();
    } catch {}
  }
  children.clear();
  for (const dir of tempDirs) {
    try {
      rmSync(dir, { recursive: true, force: true });
    } catch {}
  }
  tempDirs.clear();
}

process.on("SIGINT", () => {
  cleanupAll();
  process.exit(130);
});
process.on("exit", cleanupAll);

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[index];
}

function latencySummary(values) {
  if (values.length === 0) return { count: 0, avg: 0, p50: 0, p95: 0, p99: 0, max: 0 };
  const sorted = [...values].sort((a, b) => a - b);
  const sum = sorted.reduce((total, value) => total + value, 0);
  return {
    count: sorted.length,
    avg: Number((sum / sorted.length).toFixed(3)),
    p50: Number(percentile(sorted, 50).toFixed(3)),
    p95: Number(percentile(sorted, 95).toFixed(3)),
    p99: Number(percentile(sorted, 99).toFixed(3)),
    max: Number(sorted[sorted.length - 1].toFixed(3)),
  };
}

function processStats(pid) {
  try {
    if (process.platform === "win32") {
      const out = execFileSync(
        "powershell.exe",
        [
          "-NoProfile",
          "-NonInteractive",
          "-Command",
          `$p = Get-Process -Id ${pid} -ErrorAction Stop; Write-Output ("{0} {1}" -f $p.WorkingSet64, $p.CPU)`,
        ],
        { encoding: "utf8", timeout: 5000 },
      ).trim();
      const [rss, cpu] = out.split(/\s+/).map(Number);
      return { rss_bytes: Number.isFinite(rss) ? rss : 0, cpu_seconds: Number.isFinite(cpu) ? cpu : 0 };
    }
    if (process.platform === "linux") {
      const statm = readFileSync(`/proc/${pid}/statm`, "utf8").split(/\s+/);
      const stat = readFileSync(`/proc/${pid}/stat`, "utf8");
      const fields = stat.slice(stat.lastIndexOf(")") + 2).split(/\s+/);
      return {
        rss_bytes: Number(statm[1]) * 4096,
        cpu_seconds: (Number(fields[11]) + Number(fields[12])) / 100,
      };
    }
    const out = execFileSync("ps", ["-o", "rss=,time=", "-p", String(pid)], { encoding: "utf8" }).trim();
    const [rssKb, time] = out.split(/\s+/);
    // macOS `ps -o time=` prints `MM:SS.ss` (e.g. `0:00.14`) while Linux prints `[HH:]MM:SS`.
    // Reducing base-60 handles both without misreading `0:00.14` as 8.4 seconds.
    const cpuSeconds = time
      .split(":")
      .map(Number)
      .reduce((total, part) => total * 60 + (Number.isFinite(part) ? part : 0), 0);
    return {
      rss_bytes: Number(rssKb) * 1024,
      cpu_seconds: Number.isFinite(cpuSeconds) ? cpuSeconds : 0,
    };
  } catch {
    return { rss_bytes: 0, cpu_seconds: 0 };
  }
}

function pushLatency(list, value) {
  if (list.length < LATENCY_CAP) list.push(value);
}

async function mapPool(total, concurrency, fn) {
  const results = new Array(total);
  let next = 0;
  const workers = Array.from({ length: Math.min(Math.max(1, concurrency), total) }, async () => {
    while (true) {
      const index = next;
      next += 1;
      if (index >= total) return;
      results[index] = await fn(index);
    }
  });
  await Promise.all(workers);
  return results;
}

async function post(host, pathname, body) {
  const response = await fetch(`${host}${pathname}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body ?? {}),
    signal: AbortSignal.timeout(30000),
  });
  return response.json();
}

async function metrics(host) {
  const response = await fetch(`${host}/admin/metrics`, { signal: AbortSignal.timeout(10000) });
  return (await response.json()).metrics;
}

async function waitFor(condition, timeout, label) {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return;
    await sleep(5);
  }
  throw new Error(`timeout waiting for ${label}`);
}

async function waitPort(port, timeout = 15000) {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    const ok = await new Promise((resolve) => {
      const socket = net.connect({ port, host: "127.0.0.1" });
      socket.setTimeout(500);
      socket.once("connect", () => {
        socket.destroy();
        resolve(true);
      });
      socket.once("error", () => {
        socket.destroy();
        resolve(false);
      });
      socket.once("timeout", () => {
        socket.destroy();
        resolve(false);
      });
    });
    if (ok) return;
    await sleep(50);
  }
  throw new Error(`port ${port} did not open`);
}

async function waitHttp(host, timeout = 20000) {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    try {
      const response = await fetch(`${host}/admin/metrics`, { signal: AbortSignal.timeout(2000) });
      await response.text();
      if (response.ok) return;
    } catch {}
    await sleep(50);
  }
  throw new Error(`server did not start at ${host}`);
}

function spawnServer(port, extraEnv = {}) {
  const child = spawn(exe, [], {
    env: {
      ...process.env,
      PORT: String(port),
      PING_INTERVAL_MS: "30000",
      PING_TIMEOUT_MS: "20000",
      RECOVERY_MS: "60000",
      ...extraEnv,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.__log = "";
  child.stdout.on("data", (chunk) => (child.__log += chunk));
  child.stderr.on("data", (chunk) => (child.__log += chunk));
  children.add(child);
  child.once("exit", () => children.delete(child));
  return { child, host: `http://127.0.0.1:${port}`, port };
}

async function stopServer(server) {
  if (!server?.child || server.child.killed) return;
  try {
    server.child.kill();
  } catch {}
  await sleep(150);
}

function startRedis(port, dir) {
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
  tempDirs.add(dir);
  const child = spawn(redisServer, ["--port", String(port), "--save", "", "--appendonly", "no"], {
    cwd: dir,
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.__log = "";
  child.stdout.on("data", (chunk) => (child.__log += chunk));
  child.stderr.on("data", (chunk) => (child.__log += chunk));
  children.add(child);
  child.once("exit", () => children.delete(child));
  return child;
}

function emitAck(socket, event, ...args) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`ack timeout for "${event}"`)), 15000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

function openSocket(host, options = {}) {
  const { __room, ...ioOptions } = options;
  const socket = io(host, {
    transports: ["websocket"],
    reconnection: false,
    forceNew: true,
    timeout: CONNECT_TIMEOUT_MS,
    ...ioOptions,
  });
  const connected = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error(`connect timeout to ${host}`));
    }, CONNECT_TIMEOUT_MS);
    socket.once("connect", () => {
      clearTimeout(timer);
      resolve();
    });
    socket.once("connect_error", (error) => {
      clearTimeout(timer);
      socket.close();
      reject(error);
    });
  });
  return { socket, connected };
}

async function connectMany(total, hostFor, optionsFor, setup, onConnected) {
  return mapPool(total, CONNECT_CONCURRENCY, async (index) => {
    const host = typeof hostFor === "function" ? hostFor(index) : hostFor;
    const options = optionsFor ? optionsFor(index) : {};
    const { socket, connected } = openSocket(host, options);
    if (setup) setup(socket, index);
    try {
      await connected;
      const room = options.__room;
      if (room) await emitAck(socket, "join", room);
      if (onConnected) await onConnected(socket, index);
      return socket;
    } catch (error) {
      socket.close();
      throw error;
    }
  });
}

function closeAll(sockets) {
  for (const socket of sockets) {
    try {
      socket.close();
    } catch {}
  }
}

function trackSimple(socket, state, event, onArgs) {
  socket.on(event, (...args) => {
    state.received += 1;
    onArgs(args, state);
  });
}

function serverDelta(before, after) {
  const delta = {};
  for (const key of Object.keys(after)) {
    if (typeof after[key] === "number" && typeof before[key] === "number") {
      delta[key] = after[key] - before[key];
    }
  }
  return delta;
}

function broadcastAvgMs(delta) {
  if (!delta.broadcast_duration_count) return 0;
  return Number((delta.broadcast_duration_ns / delta.broadcast_duration_count / 1e6).toFixed(3));
}

// ---------------------------------------------------------------------------------------------
// Scenario: idle long connections
// ---------------------------------------------------------------------------------------------
async function runIdle() {
  const results = [];
  const port = allocatePort();
  const server = spawnServer(port);
  await waitHttp(server.host);
  const host = server.host;
  try {
    for (const count of DEFAULTS.idle.counts) {
      const beforeStats = processStats(server.child.pid);
      const t0 = nowMs();
      const sockets = await connectMany(count, host);
      const connectMs = nowMs() - t0;
      await sleep(500);
      const afterStats = processStats(server.child.pid);
      const m = await metrics(host);
      assert.equal(m.sockets_active, count, `expected ${count} active sockets, got ${m.sockets_active}`);
      assert.equal(m.connections_active, count);
      results.push({
        clients: count,
        connect_ms: Number(connectMs.toFixed(1)),
        connects_per_sec: Number((count / (connectMs / 1000)).toFixed(1)),
        rss_bytes: afterStats.rss_bytes,
        rss_mib: Number((afterStats.rss_bytes / 1048576).toFixed(1)),
        rss_kib_per_connection: Number((afterStats.rss_bytes / count / 1024).toFixed(1)),
        server_cpu_seconds: Number(Math.max(0, afterStats.cpu_seconds - beforeStats.cpu_seconds).toFixed(3)),
        sockets_active: m.sockets_active,
        connections_active: m.connections_active,
      });
      closeAll(sockets);
      await waitFor(async () => (await metrics(host)).connections_active === 0, 15000, "idle sockets close");
      await sleep(150);
    }
  } finally {
    await stopServer(server);
  }
  return { scenario: "idle", results };
}

// ---------------------------------------------------------------------------------------------
// Scenario: single-room broadcast fan-out
// ---------------------------------------------------------------------------------------------
async function runBroadcast() {
  const { clients, rounds, payloadBytes } = DEFAULTS.broadcast;
  const port = allocatePort();
  const server = spawnServer(port);
  await waitHttp(server.host);
  const host = server.host;
  const sockets = [];
  const procBefore = processStats(server.child.pid);
  try {
    const states = Array.from({ length: clients }, () => ({
      received: 0,
      duplicates: 0,
      seen: new Set(),
      latencies: [],
    }));
    const t0 = nowMs();
    const connected = await connectMany(
      clients,
      host,
      () => ({ __room: "matrix-broadcast" }),
      (socket, index) => {
        const state = states[index];
        socket.on("matrix", (round, sentAt) => {
          state.received += 1;
          if (state.seen.has(round)) state.duplicates += 1;
          else state.seen.add(round);
          if (typeof sentAt === "number") pushLatency(state.latencies, Math.max(0, nowMs() - sentAt));
        });
      },
    );
    sockets.push(...connected);
    const connectMs = nowMs() - t0;
    const before = await metrics(host);
    const payload = "x".repeat(payloadBytes);
    const roundLatencies = [];
    const benchStart = nowMs();
    for (let round = 0; round < rounds; round += 1) {
      const sentAt = nowMs();
      const roundStart = nowMs();
      const response = await post(host, "/admin/broadcast", {
        event: "matrix",
        room: "matrix-broadcast",
        args: [round, sentAt, payload],
      });
      assert.equal(response.ok, true, JSON.stringify(response));
      await waitFor(
        () => states.reduce((sum, state) => sum + state.received, 0) >= clients * (round + 1),
        Math.max(15000, CONNECT_TIMEOUT_MS),
        `broadcast round ${round}`,
      );
      roundLatencies.push(nowMs() - roundStart);
    }
    const benchMs = nowMs() - benchStart;
    const totalMs = nowMs() - t0;
    const after = await metrics(host);
    const procAfter = processStats(server.child.pid);
    const delta = serverDelta(before, after);
    const totalReceived = states.reduce((sum, state) => sum + state.received, 0);
    const duplicates = states.reduce((sum, state) => sum + state.duplicates, 0);
    const expected = clients * rounds;
    assert.equal(totalReceived, expected, `missing broadcasts: ${expected - totalReceived}`);
    assert.equal(duplicates, 0);
    const latencies = states.flatMap((state) => state.latencies);
    return {
      scenario: "broadcast",
      clients,
      rounds,
      payload_bytes: payloadBytes,
      connect_ms: Number(connectMs.toFixed(1)),
      bench_ms: Number(benchMs.toFixed(1)),
      total_ms: Number(totalMs.toFixed(1)),
      expected_deliveries: expected,
      delivered: totalReceived,
      missing: expected - totalReceived,
      duplicates,
      deliveries_per_sec: Number((totalReceived / (benchMs / 1000)).toFixed(1)),
      round_latency_ms: latencySummary(roundLatencies),
      delivery_latency_ms: latencySummary(latencies),
      server_broadcast_avg_ms: broadcastAvgMs(delta),
      events_emitted_delta: delta.events_emitted,
      dropped_outbound_delta: delta.dropped_outbound,
      outbound_queue_bytes: after.outbound_queue_bytes,
      server_rss_mib: Number((procAfter.rss_bytes / 1048576).toFixed(1)),
      server_cpu_seconds: Number(Math.max(0, procAfter.cpu_seconds - procBefore.cpu_seconds).toFixed(3)),
    };
  } finally {
    closeAll(sockets);
    await stopServer(server);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: many rooms x clients per room
// ---------------------------------------------------------------------------------------------
async function runRooms() {
  const { rooms, perRoom, rounds, postConcurrency } = DEFAULTS.rooms;
  const total = rooms * perRoom;
  const port = allocatePort();
  const server = spawnServer(port);
  await waitHttp(server.host);
  const host = server.host;
  const sockets = [];
  const procBefore = processStats(server.child.pid);
  try {
    const states = Array.from({ length: total }, () => ({
      received: 0,
      duplicates: 0,
      crossTalk: 0,
      seen: new Set(),
      latencies: [],
    }));
    const t0 = nowMs();
    const connected = await connectMany(
      total,
      host,
      (index) => ({ __room: `matrix-room-${Math.floor(index / perRoom)}` }),
      (socket, index) => {
        const expectedRoom = `matrix-room-${Math.floor(index / perRoom)}`;
        const state = states[index];
        socket.on("matrix-room", (room, round, sentAt) => {
          state.received += 1;
          if (room !== expectedRoom) state.crossTalk += 1;
          const key = `${room}:${round}`;
          if (state.seen.has(key)) state.duplicates += 1;
          else state.seen.add(key);
          if (typeof sentAt === "number") pushLatency(state.latencies, Math.max(0, nowMs() - sentAt));
        });
      },
    );
    sockets.push(...connected);
    const connectMs = nowMs() - t0;
    const before = await metrics(host);
    const roundLatencies = [];
    const benchStart = nowMs();
    for (let round = 0; round < rounds; round += 1) {
      const roundStart = nowMs();
      await mapPool(rooms, postConcurrency, async (roomIndex) => {
        const room = `matrix-room-${roomIndex}`;
        const response = await post(host, "/admin/broadcast", {
          event: "matrix-room",
          room,
          args: [room, round, nowMs()],
        });
        assert.equal(response.ok, true, JSON.stringify(response));
      });
      await waitFor(
        () => states.reduce((sum, state) => sum + state.received, 0) >= total * (round + 1),
        Math.max(30000, CONNECT_TIMEOUT_MS),
        `rooms round ${round}`,
      );
      roundLatencies.push(nowMs() - roundStart);
    }
    const benchMs = nowMs() - benchStart;
    const totalMs = nowMs() - t0;
    const after = await metrics(host);
    const procAfter = processStats(server.child.pid);
    const delta = serverDelta(before, after);
    const expected = rooms * perRoom * rounds;
    const delivered = states.reduce((sum, state) => sum + state.received, 0);
    const duplicates = states.reduce((sum, state) => sum + state.duplicates, 0);
    const crossTalk = states.reduce((sum, state) => sum + state.crossTalk, 0);
    assert.equal(delivered, expected, `missing room deliveries: ${expected - delivered}`);
    assert.equal(duplicates, 0);
    assert.equal(crossTalk, 0, `cross-room deliveries: ${crossTalk}`);
    return {
      scenario: "rooms",
      rooms,
      clients_per_room: perRoom,
      total_clients: total,
      rounds,
      connect_ms: Number(connectMs.toFixed(1)),
      bench_ms: Number(benchMs.toFixed(1)),
      total_ms: Number(totalMs.toFixed(1)),
      expected_deliveries: expected,
      delivered,
      missing: expected - delivered,
      duplicates,
      cross_talk: crossTalk,
      deliveries_per_sec: Number((delivered / (benchMs / 1000)).toFixed(1)),
      round_latency_ms: latencySummary(roundLatencies),
      delivery_latency_ms: latencySummary(states.flatMap((state) => state.latencies)),
      server_broadcast_avg_ms: broadcastAvgMs(delta),
      events_emitted_delta: delta.events_emitted,
      dropped_outbound_delta: delta.dropped_outbound,
      server_rss_mib: Number((procAfter.rss_bytes / 1048576).toFixed(1)),
      server_cpu_seconds: Number(Math.max(0, procAfter.cpu_seconds - procBefore.cpu_seconds).toFixed(3)),
    };
  } finally {
    closeAll(sockets);
    await stopServer(server);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: binary payload sizes
// ---------------------------------------------------------------------------------------------
function asBuffer(value) {
  if (Buffer.isBuffer(value)) return value;
  if (value instanceof ArrayBuffer) return Buffer.from(value);
  if (ArrayBuffer.isView(value)) return Buffer.from(value.buffer, value.byteOffset, value.byteLength);
  return null;
}

async function runBinary() {
  const { clients, sizes, rounds } = DEFAULTS.binary;
  const port = allocatePort();
  const server = spawnServer(port);
  await waitHttp(server.host);
  const host = server.host;
  const sockets = [];
  const procBefore = processStats(server.child.pid);
  try {
    const bySize = new Map();
    const state = { badPayloads: 0, bySize };
    for (const size of sizes) {
      bySize.set(size, { received: new Map(), latencies: [] });
    }
    const t0 = nowMs();
    const connected = await connectMany(
      clients,
      host,
      () => ({ __room: "matrix-binary" }),
      (socket) => {
        socket.on("matrix-binary", (size, round, sentAt, data) => {
          const entry = state.bySize.get(size);
          if (!entry) {
            state.badPayloads += 1;
            return;
          }
          const buf = asBuffer(data);
          if (!buf || buf.length !== size || buf[0] !== 0x01 || buf[size - 1] !== 0xfe) {
            state.badPayloads += 1;
            return;
          }
          entry.received.set(round, (entry.received.get(round) || 0) + 1);
          if (typeof sentAt === "number") pushLatency(entry.latencies, Math.max(0, nowMs() - sentAt));
        });
      },
    );
    sockets.push(...connected);
    const connectMs = nowMs() - t0;
    const before = await metrics(host);
    const results = [];
    for (const size of sizes) {
      const payload = Buffer.alloc(size, 0xab);
      payload[0] = 0x01;
      payload[size - 1] = 0xfe;
      const base64 = payload.toString("base64");
      const entry = bySize.get(size);
      const roundLatencies = [];
      const startMs = nowMs();
      for (let round = 0; round < rounds; round += 1) {
        const sentAt = nowMs();
        const roundStart = nowMs();
        const response = await post(host, "/admin/broadcast", {
          event: "matrix-binary",
          room: "matrix-binary",
          args: [size, round, sentAt, { $sio_binary: base64 }],
        });
        assert.equal(response.ok, true, JSON.stringify(response));
        await waitFor(
          () => (entry.received.get(round) || 0) >= clients,
          Math.max(30000, CONNECT_TIMEOUT_MS),
          `binary ${size} round ${round}`,
        );
        roundLatencies.push(nowMs() - roundStart);
      }
      const elapsedMs = nowMs() - startMs;
      const delivered = rounds * clients;
      const missing = delivered - [...entry.received.values()].reduce((sum, value) => sum + value, 0);
      assert.equal(missing, 0, `binary ${size} missing ${missing}`);
      results.push({
        size_bytes: size,
        clients,
        rounds,
        delivered,
        missing,
        bad_payloads: state.badPayloads,
        elapsed_ms: Number(elapsedMs.toFixed(1)),
        mib_per_sec: Number(((delivered * size) / (elapsedMs / 1000) / 1048576).toFixed(2)),
        round_latency_ms: latencySummary(roundLatencies),
        delivery_latency_ms: latencySummary(entry.latencies),
      });
    }
    const after = await metrics(host);
    const procAfter = processStats(server.child.pid);
    const delta = serverDelta(before, after);
    assert.equal(state.badPayloads, 0, `corrupted binary payloads: ${state.badPayloads}`);
    return {
      scenario: "binary",
      connect_ms: Number(connectMs.toFixed(1)),
      results,
      events_emitted_delta: delta.events_emitted,
      dropped_outbound_delta: delta.dropped_outbound,
      outbound_queue_bytes: after.outbound_queue_bytes,
      server_rss_mib: Number((procAfter.rss_bytes / 1048576).toFixed(1)),
      server_cpu_seconds: Number(Math.max(0, procAfter.cpu_seconds - procBefore.cpu_seconds).toFixed(3)),
    };
  } finally {
    closeAll(sockets);
    await stopServer(server);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: slow clients (long-polling clients that never poll) + healthy WebSocket clients
// ---------------------------------------------------------------------------------------------
async function openSlowPollingClient(host, room) {
  const open = await (await fetch(`${host}/socket.io/?EIO=4&transport=polling`)).text();
  assert.ok(open.startsWith("0"), `expected Engine.IO open packet, got ${open.slice(0, 40)}`);
  const { sid } = JSON.parse(open.slice(1));
  const postRaw = (body) =>
    fetch(`${host}/socket.io/?EIO=4&transport=polling&sid=${encodeURIComponent(sid)}`, {
      method: "POST",
      body,
    }).then((response) => response.text());
  assert.equal(await postRaw("40"), "ok");
  assert.equal(await postRaw(`42["join","${room}"]`), "ok");
  return sid;
}

async function runSlow() {
  const { healthy, ratio, messages, payloadBytes, maxOutboundBytes } = DEFAULTS.slow;
  const slowCount = Math.max(1, Math.floor(healthy * ratio));
  const port = allocatePort();
  const server = spawnServer(port, {
    MAX_OUTBOUND_BYTES: String(maxOutboundBytes),
    MAX_OUTBOUND_QUEUE: "100000",
    MAX_INBOUND_QUEUE: "100000",
  });
  await waitHttp(server.host);
  const host = server.host;
  const sockets = [];
  const procBefore = processStats(server.child.pid);
  try {
    const room = "matrix-slow";
    const slowSids = await mapPool(slowCount, 16, () => openSlowPollingClient(host, room));
    const state = {
      received: 0,
      duplicates: 0,
      counts: new Map(),
      latencies: [],
    };
    const connected = await connectMany(
      healthy,
      host,
      () => ({ __room: room }),
      (socket) => {
        socket.on("matrix-slow", (seq, sentAt) => {
          state.received += 1;
          const previous = state.counts.get(seq) || 0;
          if (previous >= healthy) state.duplicates += 1;
          state.counts.set(seq, previous + 1);
          if (typeof sentAt === "number") pushLatency(state.latencies, Math.max(0, nowMs() - sentAt));
        });
      },
    );
    sockets.push(...connected);
    await sleep(250);
    const before = await metrics(host);
    const payload = "y".repeat(payloadBytes);
    const t0 = nowMs();
    for (let i = 0; i < messages; i += 1) {
      const response = await post(host, "/admin/broadcast", {
        event: "matrix-slow",
        room,
        args: [i, nowMs(), payload],
      });
      assert.equal(response.ok, true, JSON.stringify(response));
    }
    const expected = healthy * messages;
    await waitFor(
      () => state.received >= expected,
      Math.max(30000, CONNECT_TIMEOUT_MS),
      "slow scenario healthy delivery",
    );
    await sleep(250);
    const elapsedMs = nowMs() - t0;
    const after = await metrics(host);
    const procAfter = processStats(server.child.pid);
    const delta = serverDelta(before, after);
    assert.equal(state.received, expected, `healthy missing ${expected - state.received}`);
    assert.equal(state.duplicates, 0);
    assert.ok(delta.dropped_outbound >= slowCount, `expected slow drops >= ${slowCount}, got ${delta.dropped_outbound}`);
    assert.ok(
      before.sockets_active - after.sockets_active >= slowCount,
      `expected slow sockets closed >= ${slowCount}, active delta=${before.sockets_active - after.sockets_active}`,
    );
    return {
      scenario: "slow",
      healthy_clients: healthy,
      slow_clients: slowCount,
      slow_sids: slowSids.length,
      messages,
      payload_bytes: payloadBytes,
      max_outbound_bytes: maxOutboundBytes,
      elapsed_ms: Number(elapsedMs.toFixed(1)),
      healthy_delivered: state.received,
      healthy_missing: expected - state.received,
      duplicates: state.duplicates,
      delivery_latency_ms: latencySummary(state.latencies),
      dropped_outbound_delta: delta.dropped_outbound,
      sockets_closed_delta: before.sockets_active - after.sockets_active,
      outbound_queue_bytes: after.outbound_queue_bytes,
      server_rss_mib: Number((procAfter.rss_bytes / 1048576).toFixed(1)),
      server_cpu_seconds: Number(Math.max(0, procAfter.cpu_seconds - procBefore.cpu_seconds).toFixed(3)),
    };
  } finally {
    closeAll(sockets);
    await stopServer(server);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: Redis cluster with 2 / 4 / 8 nodes
// ---------------------------------------------------------------------------------------------
async function runCluster() {
  assert.ok(existsSync(redisServer), `redis-server not found: ${redisServer}`);
  const { nodes, clientsPerNode, rounds } = DEFAULTS.cluster;
  const redisPort = allocatePort();
  const tmpDir = path.join(__dirname, ".redis-tmp-matrix");
  const redis = startRedis(redisPort, tmpDir);
  try {
    await waitPort(redisPort);
    const results = [];
    for (const nodeCount of nodes) {
      const stream = `matrix-stream-${Date.now()}-${nodeCount}`;
      const servers = [];
      const sockets = [];
      try {
        const nodePorts = Array.from({ length: nodeCount }, () => allocatePort());
        for (const port of nodePorts) {
          servers.push(
            spawnServer(port, {
              REDIS_URL: `redis://127.0.0.1:${redisPort}/0`,
              STREAM: stream,
              STREAM_MAX_LEN: "20000",
              HEARTBEAT_MS: "300",
              NODE_TTL_MS: "3000",
              REQUEST_TIMEOUT_MS: "4000",
            }),
          );
        }
        await Promise.all(servers.map((server) => waitHttp(server.host)));
        await sleep(700);
        const hosts = servers.map((server) => server.host);
        const clients = nodeCount * clientsPerNode;
        const states = Array.from({ length: clients }, () => ({
          received: 0,
          duplicates: 0,
          seen: new Set(),
          latencies: [],
        }));
        const t0 = nowMs();
        const connected = await connectMany(
          clients,
          (index) => hosts[index % nodeCount],
          () => ({ __room: "matrix-cluster" }),
          (socket, index) => {
            const state = states[index];
            socket.on("matrix-cluster", (round, sentAt) => {
              state.received += 1;
              if (state.seen.has(round)) state.duplicates += 1;
              else state.seen.add(round);
              if (typeof sentAt === "number") pushLatency(state.latencies, Math.max(0, nowMs() - sentAt));
            });
          },
        );
        sockets.push(...connected);
        const connectMs = nowMs() - t0;
        const beforeMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const procBefore = servers.map((server) => processStats(server.child.pid));
        const roundLatencies = [];
        const benchStart = nowMs();
        for (let round = 0; round < rounds; round += 1) {
          const host = hosts[round % nodeCount];
          const sentAt = nowMs();
          const roundStart = nowMs();
          const response = await post(host, "/admin/broadcast", {
            event: "matrix-cluster",
            room: "matrix-cluster",
            args: [round, sentAt, "cluster"],
          });
          assert.equal(response.ok, true, JSON.stringify(response));
          await waitFor(
            () => states.reduce((sum, state) => sum + state.received, 0) >= clients * (round + 1),
            Math.max(30000, CONNECT_TIMEOUT_MS),
            `cluster ${nodeCount} nodes round ${round}`,
          );
          roundLatencies.push(nowMs() - roundStart);
        }
        const benchMs = nowMs() - benchStart;
        const totalMs = nowMs() - t0;
        const afterMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const procAfter = servers.map((server) => processStats(server.child.pid));
        const deltas = afterMetrics.map((after, index) => serverDelta(beforeMetrics[index], after));
        const totalReceived = states.reduce((sum, state) => sum + state.received, 0);
        const duplicates = states.reduce((sum, state) => sum + state.duplicates, 0);
        const expected = clients * rounds;
        assert.equal(totalReceived, expected, `cluster missing ${expected - totalReceived}`);
        assert.equal(duplicates, 0);
        const clusterPublished = deltas.reduce((sum, delta) => sum + (delta.cluster_published || 0), 0);
        const clusterReceived = deltas.reduce((sum, delta) => sum + (delta.cluster_received || 0), 0);
        assert.ok(clusterPublished >= rounds, `expected cluster publishes >= ${rounds}, got ${clusterPublished}`);
        assert.ok(clusterReceived > 0, "expected remote nodes to consume stream entries");
        results.push({
          nodes: nodeCount,
          clients,
          clients_per_node: clientsPerNode,
          rounds,
          connect_ms: Number(connectMs.toFixed(1)),
          bench_ms: Number(benchMs.toFixed(1)),
          total_ms: Number(totalMs.toFixed(1)),
          expected_deliveries: expected,
          delivered: totalReceived,
          missing: expected - totalReceived,
          duplicates,
          deliveries_per_sec: Number((totalReceived / (benchMs / 1000)).toFixed(1)),
          round_latency_ms: latencySummary(roundLatencies),
          delivery_latency_ms: latencySummary(states.flatMap((state) => state.latencies)),
          cluster_published_delta: clusterPublished,
          cluster_received_delta: clusterReceived,
          redis_stream_lag: afterMetrics.map((m) => m.redis_stream_lag),
          redis_errors_delta: deltas.reduce((sum, delta) => sum + (delta.redis_errors || 0), 0),
          node_events_emitted_delta: deltas.reduce((sum, delta) => sum + (delta.events_emitted || 0), 0),
          server_rss_mib_total: Number(
            (procAfter.reduce((sum, stats) => sum + stats.rss_bytes, 0) / 1048576).toFixed(1),
          ),
          server_cpu_seconds_total: Number(
            procAfter
              .reduce(
                (sum, stats, index) => sum + Math.max(0, stats.cpu_seconds - procBefore[index].cpu_seconds),
                0,
              )
              .toFixed(3),
          ),
        });
      } finally {
        closeAll(sockets);
        await Promise.all(servers.map((server) => stopServer(server)));
        await sleep(250);
      }
    }
    return { scenario: "cluster", redis_port: redisPort, results };
  } finally {
    try {
      redis.kill();
    } catch {}
    await sleep(200);
    rmSync(tmpDir, { recursive: true, force: true });
    tempDirs.delete(tmpDir);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: simultaneous reconnect / connection-state recovery storm
// ---------------------------------------------------------------------------------------------
async function runReconnect() {
  const { clients } = DEFAULTS.reconnect;
  const port = allocatePort();
  const server = spawnServer(port, { RECOVERY_MS: "60000" });
  await waitHttp(server.host);
  const host = server.host;
  const sockets = [];
  const procBefore = processStats(server.child.pid);
  try {
    const states = Array.from({ length: clients }, () => ({ connects: 0, recovered: false }));
    const connected = await connectMany(
      clients,
      host,
      () => ({
        reconnection: true,
        reconnectionDelay: 500,
        reconnectionDelayMax: 1000,
        __room: "matrix-reconnect",
      }),
      (socket, index) => {
        const state = states[index];
        socket.on("connect", () => {
          state.connects += 1;
          state.recovered = socket.recovered === true;
        });
      },
    );
    sockets.push(...connected);
    // Produce one recoverable broadcast so every client has a recovery offset.
    const warm = await post(host, "/admin/broadcast", {
      event: "matrix-reconnect",
      room: "matrix-reconnect",
      args: [1],
    });
    assert.equal(warm.ok, true, JSON.stringify(warm));
    await sleep(300);
    const before = await metrics(host);
    const sids = connected.map((socket) => socket.io.engine.id);
    const triggerStart = nowMs();
    await mapPool(sids.length, 100, async (index) => {
      const response = await post(host, "/admin/engine-close", { sid: sids[index] });
      assert.equal(response.ok, true, JSON.stringify(response));
    });
    await waitFor(
      () => sockets.every((socket) => socket.connected) && states.every((state) => state.connects >= 2),
      Math.max(60000, CONNECT_TIMEOUT_MS),
      "reconnect storm",
    );
    const reconnectMs = nowMs() - triggerStart;
    await sleep(200);
    const after = await metrics(host);
    const procAfter = processStats(server.child.pid);
    const delta = serverDelta(before, after);
    const recovered = states.filter((state) => state.recovered).length;
    assert.equal(recovered, clients, `expected all clients recovered, got ${recovered}/${clients}`);
    assert.equal(delta.recovery_success, clients, `recovery_success delta=${delta.recovery_success}`);
    return {
      scenario: "reconnect",
      clients,
      reconnect_ms: Number(reconnectMs.toFixed(1)),
      reconnects_per_sec: Number((clients / (reconnectMs / 1000)).toFixed(1)),
      recovered,
      failed_recoveries: clients - recovered,
      recovery_success_delta: delta.recovery_success,
      recovery_missed_packets_delta: delta.recovery_missed_packets,
      dropped_outbound_delta: delta.dropped_outbound,
      sockets_active: after.sockets_active,
      server_rss_mib: Number((procAfter.rss_bytes / 1048576).toFixed(1)),
      server_cpu_seconds: Number(Math.max(0, procAfter.cpu_seconds - procBefore.cpu_seconds).toFixed(3)),
    };
  } finally {
    closeAll(sockets);
    await stopServer(server);
  }
}

// ---------------------------------------------------------------------------------------------
// Scenario: cross-node connection-state recovery with offline replay + replay budget fallback
// ---------------------------------------------------------------------------------------------
async function runRecovery() {
  assert.ok(existsSync(redisServer), `redis-server not found: ${redisServer}`);
  const {
    clients,
    offlineBroadcasts,
    budgetClients,
    budgetMessages,
    budgetPayloadBytes,
    replayBudgetBytes,
  } = DEFAULTS.recovery;
  const redisPort = allocatePort();
  const tmpDir = path.join(__dirname, ".redis-tmp-recovery");
  const redis = startRedis(redisPort, tmpDir);
  const results = [];
  try {
    await waitPort(redisPort);

    // --- 1. Disconnect -> alternating normal/.local broadcasts -> reconnect to the other node.
    {
      const stream = `matrix-recovery-${Date.now()}`;
      const servers = [0, 1].map(() =>
        spawnServer(allocatePort(), {
          REDIS_URL: `redis://127.0.0.1:${redisPort}/0`,
          STREAM: stream,
          STREAM_MAX_LEN: "20000",
          HEARTBEAT_MS: "300",
          NODE_TTL_MS: "3000",
          REQUEST_TIMEOUT_MS: "4000",
        }),
      );
      const sockets = [];
      try {
        await Promise.all(servers.map((server) => waitHttp(server.host)));
        await sleep(700);
        const hosts = servers.map((server) => server.host);
        const room = "matrix-recovery";
        const states = Array.from({ length: clients }, (_, index) => ({
          node: index % 2,
          connects: 0,
          disconnected: false,
          recovered: false,
          firstSid: null,
          cursorAfterWarmup: null,
          normalSeqs: [],
          localSeqs: [],
        }));
        const connected = await connectMany(
          clients,
          (index) => hosts[index % 2],
          () => ({ __room: room }),
          (socket, index) => {
            const state = states[index];
            socket.on("matrix-recovery", (seq) => state.normalSeqs.push(seq));
            socket.on("matrix-recovery-local", (node) => state.localSeqs.push(node));
            socket.on("disconnect", () => {
              state.disconnected = true;
            });
            socket.on("connect", () => {
              state.connects += 1;
              state.disconnected = false;
              state.recovered = socket.recovered === true;
              if (state.connects === 1) state.firstSid = socket.id;
            });
          },
        );
        sockets.push(...connected);

        // Warm-up normal broadcast: teaches every client a valid recovery cursor.
        const warm = await post(hosts[0], "/admin/broadcast", {
          event: "matrix-recovery",
          room,
          args: [1],
        });
        assert.equal(warm.ok, true, JSON.stringify(warm));
        await waitFor(
          () => states.every((state) => state.normalSeqs.includes(1)),
          Math.max(30000, CONNECT_TIMEOUT_MS),
          "recovery warm-up broadcast",
        );
        for (let i = 0; i < clients; i += 1) {
          states[i].cursorAfterWarmup = connected[i]._lastOffset;
        }

        // One `.local()` broadcast per node while online: reaches only local clients and
        // must not replace the client's valid stream recovery cursor.
        for (let node = 0; node < 2; node += 1) {
          const response = await post(hosts[node], "/admin/broadcast", {
            event: "matrix-recovery-local",
            room,
            args: [node],
            local: true,
          });
          assert.equal(response.ok, true, JSON.stringify(response));
        }
        await waitFor(
          () => states.every((state) => state.localSeqs.length >= 1),
          15000,
          "online .local() broadcasts",
        );
        await sleep(100);
        for (let i = 0; i < clients; i += 1) {
          assert.deepEqual(
            states[i].localSeqs,
            [states[i].node],
            `client ${i} must only see its own node's .local() broadcast`,
          );
          assert.equal(
            connected[i]._lastOffset,
            states[i].cursorAfterWarmup,
            `client ${i} recovery cursor must survive .local()`,
          );
        }

        const beforeMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const recoveryStart = nowMs();
        const engineSids = connected.map((socket) => socket.io.engine.id);
        await mapPool(clients, 100, async (index) => {
          const response = await post(hosts[states[index].node], "/admin/engine-close", {
            sid: engineSids[index],
          });
          assert.equal(response.ok, true, JSON.stringify(response));
        });
        await Promise.all(
          hosts.map((host) =>
            waitFor(
              async () => (await metrics(host)).sockets_active === 0,
              20000,
              "sockets closed before offline broadcasts",
            ),
          ),
        );
        await waitFor(
          () => states.every((state) => state.disconnected),
          20000,
          "clients observed disconnect before offline broadcasts",
        );

        // Broadcast while every client is offline: alternate normal cluster broadcasts
        // (replayable) with `.local()` broadcasts (not persisted, must not be replayed).
        const normalCount = Math.ceil(offlineBroadcasts / 2);
        let nextNormalSeq = 2;
        for (let i = 0; i < offlineBroadcasts; i += 1) {
          const host = hosts[i % 2];
          const local = i % 2 === 1;
          const body = local
            ? { event: "matrix-recovery-local", room, args: [100 + i], local: true }
            : { event: "matrix-recovery", room, args: [nextNormalSeq++] };
          const response = await post(host, "/admin/broadcast", body);
          assert.equal(response.ok, true, JSON.stringify(response));
        }

        // Reconnect every client manually to the other cluster node, keeping the same
        // socket.io-client instance so its pid/offset recovery credentials are reused.
        await mapPool(clients, 100, async (index) => {
          const socket = connected[index];
          socket.io.uri = hosts[1 - states[index].node];
          socket.connect();
        });

        await waitFor(
          () =>
            states.every(
              (state, index) => state.connects >= 2 && connected[index].connected,
            ),
          Math.max(60000, CONNECT_TIMEOUT_MS),
          "cross-node recovery reconnect",
        );
        await waitFor(
          () => states.every((state) => state.normalSeqs.length >= 1 + normalCount),
          30000,
          "offline missed broadcasts replayed",
        );
        await sleep(200);
        const reconnectMs = nowMs() - recoveryStart;

        const expectedNormal = Array.from({ length: 1 + normalCount }, (_, i) => i + 1);
        let recovered = 0;
        for (let i = 0; i < clients; i += 1) {
          const state = states[i];
          const socket = connected[i];
          assert.equal(state.recovered, true, `client ${i} must recover on the other node`);
          assert.equal(socket.recovered, true, `client ${i} socket.recovered must be true`);
          assert.equal(socket.id, state.firstSid, `client ${i} socket id must be restored`);
          assert.deepEqual(
            state.localSeqs,
            [state.node],
            `client ${i} must not replay offline .local() broadcasts`,
          );
          assert.deepEqual(
            state.normalSeqs,
            expectedNormal,
            `client ${i} must receive every offline normal broadcast in order exactly once`,
          );
          recovered += 1;
        }
        const deliveredMissed = states.reduce(
          (sum, state) => sum + Math.max(0, state.normalSeqs.length - 1),
          0,
        );

        // Room membership must be restored: a new room broadcast must reach every recovered
        // client through the namespace room index on its new node.
        const finalSeq = nextNormalSeq;
        const finalResponse = await post(hosts[0], "/admin/broadcast", {
          event: "matrix-recovery",
          room,
          args: [finalSeq],
        });
        assert.equal(finalResponse.ok, true, JSON.stringify(finalResponse));
        await waitFor(
          () => states.every((state) => state.normalSeqs.includes(finalSeq)),
          20000,
          "post-recovery room broadcast",
        );
        await sleep(100);
        const expectedAfterFinal = [...expectedNormal, finalSeq];
        for (let i = 0; i < clients; i += 1) {
          assert.deepEqual(
            states[i].normalSeqs,
            expectedAfterFinal,
            `client ${i} room membership must survive recovery (no duplicates/missing)`,
          );
        }

        const afterMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const deltas = afterMetrics.map((after, index) =>
          serverDelta(beforeMetrics[index], after),
        );
        const recoverySuccess = deltas.reduce(
          (sum, delta) => sum + (delta.recovery_success || 0),
          0,
        );
        const recoveryMissed = deltas.reduce(
          (sum, delta) => sum + (delta.recovery_missed_packets || 0),
          0,
        );
        assert.equal(
          recoverySuccess,
          clients,
          `recovery_success delta=${recoverySuccess}, expected ${clients}`,
        );
        assert.equal(
          recoveryMissed,
          clients * normalCount,
          `recovery_missed_packets delta=${recoveryMissed}, expected ${clients * normalCount}`,
        );
        assert.equal(deliveredMissed, clients * normalCount);

        results.push({
          kind: "cluster_offline_replay",
          nodes: 2,
          clients,
          offline_broadcasts: offlineBroadcasts,
          normal_broadcasts_offline: normalCount,
          local_broadcasts_offline: offlineBroadcasts - normalCount,
          expected_missed_per_client: normalCount,
          delivered_offline_messages: deliveredMissed,
          missing_offline_messages: clients * normalCount - deliveredMissed,
          duplicates: 0,
          recovered,
          failed_recoveries: clients - recovered,
          recovery_success_delta: recoverySuccess,
          recovery_missed_packets_delta: recoveryMissed,
          room_restored: true,
          reconnect_and_replay_ms: Number(reconnectMs.toFixed(1)),
        });
      } finally {
        closeAll(sockets);
        await Promise.all(servers.map((server) => stopServer(server)));
        await sleep(200);
      }
    }

    // --- 2. Missed replay exceeds the byte budget: fall back to a normal reconnect.
    {
      assert.ok(
        budgetMessages * budgetPayloadBytes > replayBudgetBytes,
        "overflow subcase requires budgetMessages * budgetPayloadBytes > replayBudgetBytes",
      );
      const stream = `matrix-recovery-budget-${Date.now()}`;
      const servers = [0, 1].map(() =>
        spawnServer(allocatePort(), {
          REDIS_URL: `redis://127.0.0.1:${redisPort}/0`,
          STREAM: stream,
          STREAM_MAX_LEN: "20000",
          HEARTBEAT_MS: "300",
          NODE_TTL_MS: "3000",
          REQUEST_TIMEOUT_MS: "4000",
          MAX_RECOVERY_REPLAY_BYTES: String(replayBudgetBytes),
        }),
      );
      const sockets = [];
      try {
        await Promise.all(servers.map((server) => waitHttp(server.host)));
        await sleep(700);
        const hosts = servers.map((server) => server.host);
        const room = "matrix-recovery-budget";
        const states = Array.from({ length: budgetClients }, (_, index) => ({
          node: index % 2,
          connects: 0,
          disconnected: false,
          recovered: false,
          firstSid: null,
          normalSeqs: [],
        }));
        const connected = await connectMany(
          budgetClients,
          (index) => hosts[index % 2],
          () => ({ __room: room }),
          (socket, index) => {
            const state = states[index];
            socket.on("matrix-budget", (seq) => state.normalSeqs.push(seq));
            socket.on("disconnect", () => {
              state.disconnected = true;
            });
            socket.on("connect", () => {
              state.connects += 1;
              state.disconnected = false;
              state.recovered = socket.recovered === true;
              if (state.connects === 1) state.firstSid = socket.id;
            });
          },
        );
        sockets.push(...connected);
        const warm = await post(hosts[0], "/admin/broadcast", {
          event: "matrix-budget",
          room,
          args: [1],
        });
        assert.equal(warm.ok, true, JSON.stringify(warm));
        await waitFor(
          () => states.every((state) => state.normalSeqs.includes(1)),
          Math.max(30000, CONNECT_TIMEOUT_MS),
          "budget warm-up broadcast",
        );
        const beforeMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const engineSids = connected.map((socket) => socket.io.engine.id);
        await mapPool(budgetClients, 100, async (index) => {
          const response = await post(hosts[states[index].node], "/admin/engine-close", {
            sid: engineSids[index],
          });
          assert.equal(response.ok, true, JSON.stringify(response));
        });
        await Promise.all(
          hosts.map((host) =>
            waitFor(
              async () => (await metrics(host)).sockets_active === 0,
              20000,
              "budget sockets closed",
            ),
          ),
        );
        await waitFor(
          () => states.every((state) => state.disconnected),
          20000,
          "budget clients observed disconnect",
        );

        const pad = "z".repeat(budgetPayloadBytes);
        for (let i = 0; i < budgetMessages; i += 1) {
          const response = await post(hosts[i % 2], "/admin/broadcast", {
            event: "matrix-budget",
            room,
            args: [i + 2, pad],
          });
          assert.equal(response.ok, true, JSON.stringify(response));
        }
        await mapPool(budgetClients, 100, async (index) => {
          const socket = connected[index];
          socket.io.uri = hosts[1 - states[index].node];
          socket.connect();
        });

        await waitFor(
          () =>
            states.every(
              (state, index) => state.connects >= 2 && connected[index].connected,
            ),
          Math.max(60000, CONNECT_TIMEOUT_MS),
          "budget overflow reconnect",
        );
        await sleep(300);
        let recovered = 0;
        for (let i = 0; i < budgetClients; i += 1) {
          const state = states[i];
          const socket = connected[i];
          assert.equal(
            socket.recovered,
            false,
            `client ${i} must fall back to a normal reconnect when replay exceeds the budget`,
          );
          assert.notEqual(socket.id, state.firstSid, `client ${i} must get a new socket id`);
          assert.deepEqual(
            state.normalSeqs,
            [1],
            `client ${i} must not receive a partial replay`,
          );
          if (socket.recovered) recovered += 1;
        }
        await mapPool(budgetClients, CONNECT_CONCURRENCY, async (index) => {
          const [who] = await emitAck(connected[index], "whoami");
          assert.equal(who.recovered, false);
          assert.ok(
            !who.rooms.includes(room),
            `client ${index} room membership must not be restored on a fresh session`,
          );
        });
        const afterMetrics = await Promise.all(hosts.map((host) => metrics(host)));
        const deltas = afterMetrics.map((after, index) =>
          serverDelta(beforeMetrics[index], after),
        );
        const recoverySuccess = deltas.reduce(
          (sum, delta) => sum + (delta.recovery_success || 0),
          0,
        );
        const recoveryMissed = deltas.reduce(
          (sum, delta) => sum + (delta.recovery_missed_packets || 0),
          0,
        );
        assert.equal(recoverySuccess, 0);
        assert.equal(recoveryMissed, 0);
        results.push({
          kind: "replay_budget_overflow",
          nodes: 2,
          clients: budgetClients,
          offline_broadcasts: budgetMessages,
          payload_bytes: budgetPayloadBytes,
          replay_budget_bytes: replayBudgetBytes,
          recovered,
          fallback_normal_reconnects: budgetClients - recovered,
          recovery_success_delta: recoverySuccess,
          recovery_missed_packets_delta: recoveryMissed,
          partial_replay_delivered: 0,
          room_restored: false,
        });
      } finally {
        closeAll(sockets);
        await Promise.all(servers.map((server) => stopServer(server)));
        await sleep(200);
      }
    }
    return { scenario: "recovery", redis_port: redisPort, results };
  } finally {
    try {
      redis.kill();
    } catch {}
    await sleep(200);
    rmSync(tmpDir, { recursive: true, force: true });
    tempDirs.delete(tmpDir);
  }
}

// ---------------------------------------------------------------------------------------------

const RUNNERS = {
  idle: runIdle,
  broadcast: runBroadcast,
  rooms: runRooms,
  binary: runBinary,
  slow: runSlow,
  cluster: runCluster,
  reconnect: runReconnect,
  recovery: runRecovery,
};

async function main() {
  if (!existsSync(exe)) {
    throw new Error(`example binary not found: ${exe} (run: cargo build --release --features redis-stream --example chat_server)`);
  }
  for (const scenario of SCENARIOS) {
    if (!RUNNERS[scenario]) {
      throw new Error(`unknown scenario: ${scenario} (choose from ${Object.keys(RUNNERS).join(",")})`);
    }
  }
  console.log(`laravel-socketio matrix profile=${PROFILE} scenarios=${SCENARIOS.join(",")} exe=${exe}`);
  const startedAt = new Date().toISOString();
  const results = [];
  for (const scenario of SCENARIOS) {
    console.log(`\n=== ${scenario} ===`);
    const scenarioStart = nowMs();
    try {
      const result = await RUNNERS[scenario]();
      result.elapsed_ms = Number((nowMs() - scenarioStart).toFixed(1));
      results.push(result);
      console.log(JSON.stringify(result, null, 2));
    } catch (error) {
      console.error(`scenario ${scenario} failed:`, error);
      const failed = {
        scenario,
        error: error?.stack || String(error),
      };
      results.push(failed);
      process.exitCode = 1;
    }
  }
  const report = {
    profile: PROFILE,
    started_at: startedAt,
    finished_at: new Date().toISOString(),
    platform: `${process.platform}-${process.arch}`,
    node: process.version,
    cpus: os.cpus().length,
    total_memory_bytes: os.totalmem(),
    exe,
    results,
  };
  const output = process.env.MATRIX_OUTPUT || path.join(__dirname, ".matrix-results.json");
  writeFileSync(output, JSON.stringify(report, null, 2));
  console.log(`\nmatrix report written to ${output}`);
  const failed = results.filter((entry) => entry.error);
  if (failed.length > 0) {
    console.error(`\n${failed.length}/${results.length} scenarios failed`);
    process.exitCode = 1;
  } else {
    console.log(`\n${results.length}/${results.length} scenarios passed`);
  }
}

main().catch((error) => {
  console.error(error);
  cleanupAll();
  process.exit(1);
});