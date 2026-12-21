// Zero-dependency benchmark harness for laravel-socketio (uses socket.io-client from tests/e2e).
//
// Build a release server first for representative numbers:
//   cargo build --release --features redis-stream --example chat_server
//   node tests/e2e/bench.mjs
//
// Env knobs:
//   CHAT_SERVER        path to the chat_server binary (defaults to target/release if present,
//                      otherwise target/debug)
//   PORT               port for the benchmark server (default 3199)
//   BENCH_CONNECTS     sequential WebSocket handshakes (default 50)
//   BENCH_ITERS        sequential WebSocket ack round trips (default 500)
//   BENCH_INBOUND      fire-and-forget inbound + direct reply events (default 2000)
//   BENCH_CLIENTS      clients in the broadcast room (default 20)
//   BENCH_ROUNDS       broadcast fan-out rounds (default 50)
//   BENCH_POLL_ITERS   sequential long-polling ack round trips (default 100)
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { io } from "socket.io-client";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exeName = `chat_server${process.platform === "win32" ? ".exe" : ""}`;
const releaseExe = path.join(root, "target", "release", "examples", exeName);
const debugExe = path.join(root, "target", "debug", "examples", exeName);
const exe = process.env.CHAT_SERVER || (existsSync(releaseExe) ? releaseExe : debugExe);
const PORT = Number(process.env.PORT || 3199);
const BASE = `http://127.0.0.1:${PORT}`;
const envInt = (name, fallback) => {
  const value = Number.parseInt(process.env[name] ?? "", 10);
  return Number.isFinite(value) && value >= 0 ? value : fallback;
};
const CONNECTS = envInt("BENCH_CONNECTS", 50);
const ITERS = envInt("BENCH_ITERS", 500);
const INBOUND = envInt("BENCH_INBOUND", 2000);
const CLIENTS = Math.max(1, envInt("BENCH_CLIENTS", 20));
const ROUNDS = envInt("BENCH_ROUNDS", 50);
const POLL_ITERS = envInt("BENCH_POLL_ITERS", 100);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
const nowMs = () => Number(process.hrtime.bigint()) / 1e6;

function percentile(sorted, p) {
  if (sorted.length === 0) return 0;
  const index = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[index];
}

function summarize(samples) {
  const sorted = [...samples].sort((a, b) => a - b);
  const mean = samples.reduce((sum, value) => sum + value, 0) / (samples.length || 1);
  return { n: samples.length, mean, p50: percentile(sorted, 50), p95: percentile(sorted, 95), p99: percentile(sorted, 99) };
}

function report(label, samples, extra = "") {
  const s = summarize(samples);
  console.log(
    `${label.padEnd(34)} n=${String(s.n).padStart(5)}  mean=${s.mean.toFixed(3)} ms  p50=${s.p50.toFixed(3)} ms  p95=${s.p95.toFixed(3)} ms  p99=${s.p99.toFixed(3)} ms${extra}`,
  );
}

function connect(transport, options = {}) {
  return new Promise((resolve, reject) => {
    const socket = io(BASE, { reconnection: false, timeout: 8000, transports: [transport], ...options });
    const timer = setTimeout(() => {
      socket.close();
      reject(new Error(`${transport} connect timeout`));
    }, 10000);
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

function emitAck(socket, event, ...args) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`ack timeout for "${event}"`)), 10000);
    socket.emit(event, ...args, (...ackArgs) => {
      clearTimeout(timer);
      resolve(ackArgs);
    });
  });
}

async function waitFor(condition, timeout = 15000, label = "condition") {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    if (await condition()) return;
    await sleep(25);
  }
  throw new Error(`timeout waiting for ${label}`);
}

async function main() {
  if (!existsSync(exe)) {
    throw new Error(`example binary not found: ${exe} (run: cargo build --release --features redis-stream --example chat_server)`);
  }
  console.log(`benchmark server: ${exe}`);
  console.log(`node ${process.version} | connects=${CONNECTS} ack=${ITERS} inbound=${INBOUND} clients=${CLIENTS} rounds=${ROUNDS} polling=${POLL_ITERS}`);

  const server = spawn(exe, [], {
    env: { ...process.env, PORT: String(PORT), PING_INTERVAL_MS: "25000", PING_TIMEOUT_MS: "20000", STREAM_MAX_LEN: "1000" },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let serverLog = "";
  server.stdout.on("data", (chunk) => (serverLog += chunk));
  server.stderr.on("data", (chunk) => (serverLog += chunk));

  const sockets = [];
  try {
    await waitFor(async () => {
      try {
        const response = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling`);
        await response.text();
        return response.ok;
      } catch {
        return false;
      }
    }, 15000, "server startup");

    // Give the JIT and connection pools a short warm-up.
    for (let i = 0; i < 10; i++) {
      const warm = await connect("websocket");
      await emitAck(warm, "ack-me", i);
      warm.close();
    }

    // 1. WebSocket connection establishment (handshake + namespace CONNECT).
    const connectSamples = [];
    for (let i = 0; i < CONNECTS; i++) {
      const start = nowMs();
      const socket = await connect("websocket");
      connectSamples.push(nowMs() - start);
      socket.close();
    }
    report("WebSocket connect", connectSamples);

    // 2. WebSocket ack round trip (inbound parse + handler + outbound encode).
    const ws = await connect("websocket");
    sockets.push(ws);
    const rttSamples = [];
    for (let i = 0; i < ITERS; i++) {
      const start = nowMs();
      await emitAck(ws, "ack-me", { seq: i });
      rttSamples.push(nowMs() - start);
    }
    report("WS ack round trip", rttSamples, `  (${(ITERS / (rttSamples.reduce((a, b) => a + b, 0) / 1000)).toFixed(0)} msg/s sequential)`);
    ws.close();

    // 3. Pipelined inbound events + direct replies (per-socket ordered queue + egress).
    if (INBOUND > 0) {
      const pipe = await connect("websocket");
      sockets.push(pipe);
      let received = 0;
      let done;
      const allReceived = new Promise((resolve) => (done = resolve));
      pipe.on("direct", () => {
        received += 1;
        if (received === INBOUND) done();
      });
      await emitAck(pipe, "join", "bench-inbound");
      const start = nowMs();
      for (let i = 0; i < INBOUND; i++) pipe.emit("to-me", i);
      await Promise.race([
        allReceived,
        sleep(30000).then(() => {
          throw new Error(`inbound benchmark timed out at ${received}/${INBOUND}`);
        }),
      ]);
      const elapsed = (nowMs() - start) / 1000;
      console.log(`${"Inbound+direct throughput".padEnd(34)} ${INBOUND} events in ${elapsed.toFixed(3)} s  (${(INBOUND / elapsed).toFixed(0)} events/s)`);
      pipe.close();
    }

    // 4. Room broadcast fan-out: one broadcast delivered to every client in the room.
    if (ROUNDS > 0 && CLIENTS > 0) {
      const room = "bench-room";
      const clients = await Promise.all(Array.from({ length: CLIENTS }, () => connect("websocket")));
      sockets.push(...clients);
      await Promise.all(clients.map((socket) => emitAck(socket, "join", room)));
      const roundSamples = [];
      const payload = "x".repeat(64);
      for (let round = 0; round < ROUNDS; round++) {
        const pending = clients.map(
          (socket) =>
            new Promise((resolve, reject) => {
              const timer = setTimeout(() => reject(new Error(`broadcast timeout on round ${round}`)), 10000);
              socket.once("bench-broadcast", (...args) => {
                clearTimeout(timer);
                if (args[0] !== round) reject(new Error(`broadcast out of order: expected ${round}, got ${args[0]}`));
                else resolve();
              });
            }),
        );
        const start = nowMs();
        const response = await fetch(`${BASE}/admin/room/${room}/emit`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ event: "bench-broadcast", args: [round, payload] }),
        });
        const result = await response.json();
        if (!result.ok) throw new Error(`admin emit failed: ${JSON.stringify(result)}`);
        await Promise.all(pending);
        roundSamples.push(nowMs() - start);
      }
      const totalDeliveries = ROUNDS * CLIENTS;
      const totalSeconds = roundSamples.reduce((sum, value) => sum + value, 0) / 1000;
      report(
        `Room fan-out (${CLIENTS} clients)`,
        roundSamples,
        `  (${(totalDeliveries / totalSeconds).toFixed(0)} deliveries/s)`,
      );
      for (const socket of clients) socket.close();
    }

    // 5. Long-polling ack round trip (two HTTP requests per ack).
    if (POLL_ITERS > 0) {
      const poll = await connect("polling");
      sockets.push(poll);
      const samples = [];
      for (let i = 0; i < POLL_ITERS; i++) {
        const start = nowMs();
        await emitAck(poll, "ack-me", i);
        samples.push(nowMs() - start);
      }
      report("Polling ack round trip", samples);
      poll.close();
    }
  } finally {
    for (const socket of sockets) socket.close();
    server.kill();
    await sleep(200);
    if (server.exitCode && server.exitCode !== 0) {
      console.log(`\n--- server output ---\n${serverLog.slice(-2000)}`);
    }
  }
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});