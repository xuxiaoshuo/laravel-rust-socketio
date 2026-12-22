// End-to-end tests for laravel-socketio using the official socket.io-client (v4).
//
// Usage: node run.mjs   (spawns target/debug/examples/chat_server on a free port)
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import assert from "node:assert/strict";
import { io } from "socket.io-client";

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const root = path.resolve(__dirname, "../..");
const exe = process.env.CHAT_SERVER || path.join(root, "target", "debug", "examples", `chat_server${process.platform === "win32" ? ".exe" : ""}`);
const PORT = Number(process.env.PORT || 3187);
const BASE = `http://127.0.0.1:${PORT}`;
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// --- event helpers -------------------------------------------------------------------------

// Records every incoming event so tests never miss one that arrives before they start waiting.
// Reserved events (connect / connect_error / disconnect) bypass onAny, so they are hooked too.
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

// When connection state recovery is enabled the server appends an offset ("<ms>-<seq>") as
// the last argument of every broadcast event (same as the official server). Tests that
// assert event payloads strip it.
function stripOffset(args) {
  const copy = [...args];
  if (copy.length > 0 && typeof copy[copy.length - 1] === "string" && /^\d+-\d+$/.test(copy[copy.length - 1])) {
    copy.pop();
  }
  return copy;
}

function drainEvent(socket, event) {
  socket.__buffer?.delete(event);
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

// Emit with an acknowledgement callback and resolve with ALL acknowledgement arguments.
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
    const socket = recordEvents(io(url, { reconnection: false, timeout: 5000, ...options }));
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

async function serverMetrics() {
  const response = await fetch(`${BASE}/admin/metrics`);
  return (await response.json()).metrics;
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

// --- raw protocol checks (no socket.io-client) ----------------------------------------------

async function rawProtocolTests() {
  // Handshake
  const openResponse = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&t=abc`);
  assert.equal(openResponse.status, 200);
  const openBody = await openResponse.text();
  assert.ok(openBody.startsWith("0"), `open packet expected, got: ${openBody}`);
  const info = JSON.parse(openBody.slice(1));
  assert.ok(info.sid && info.sid.length >= 16);
  assert.deepEqual(info.upgrades, ["websocket"]);
  assert.equal(typeof info.pingInterval, "number");
  assert.equal(typeof info.pingTimeout, "number");
  assert.equal(info.maxPayload, 1000000);
  assert.ok(openResponse.headers.get("access-control-allow-origin"));

  // Socket.IO CONNECT over polling
  const postResponse = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`, {
    method: "POST",
    body: "40",
  });
  assert.equal(postResponse.status, 200);
  assert.equal(await postResponse.text(), "ok");
  const pollResponse = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`);
  const pollBody = await pollResponse.text();
  const packets = pollBody.split("\x1e");
  const connectReply = packets.find((packet) => packet.startsWith("40{"));
  assert.ok(connectReply, `CONNECT reply expected: ${pollBody}`);
  const connectData = JSON.parse(connectReply.slice(2));
  assert.ok(connectData.sid);
  assert.ok(connectData.pid, "recovery pid expected when connection state recovery is enabled");
  assert.ok(packets.some((packet) => packet.startsWith('42["welcome"')), `welcome expected: ${pollBody}`);

  // Event with an ack id is answered with an ACK packet; several packets in one payload.
  const ackRequest = `421["whoami"]\x1e42["room","nowhere","x"]`;
  const eventPost = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`, {
    method: "POST",
    body: ackRequest,
  });
  assert.equal(await eventPost.text(), "ok");
  const ackPoll = await (await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`)).text();
  assert.ok(ackPoll.split("\x1e").some((packet) => packet.startsWith("431[")), `ACK packet expected: ${ackPoll}`);

  // A binary broadcast delivered while a long-polling GET is pending arrives in that same
  // payload: text packet plus its attachment together (never split across polls).
  const pendingPoll = fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`).then((response) => response.text());
  await sleep(60);
  const broadcast = await post(BASE, "/admin/broadcast", {
    event: "poll-bin",
    room: connectData.sid,
    args: [{ $sio_binary: Buffer.from([1, 2, 3, 4]).toString("base64") }],
  });
  assert.equal(broadcast.ok, true);
  const binaryPackets = (await pendingPoll).split("\x1e");
  assert.ok(binaryPackets[0].startsWith("451-[\"poll-bin\","), `binary event text expected first: ${binaryPackets[0]}`);
  assert.equal(binaryPackets[1], "bAQIDBA==", `attachment expected in the same payload: ${binaryPackets.join("|")}`);

  // Close the session cleanly.
  await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=${info.sid}`, { method: "POST", body: "1" });

  // Engine.IO error responses
  const badTransport = await fetch(`${BASE}/socket.io/?EIO=4&transport=webtransport`);
  assert.equal(badTransport.status, 400);
  assert.equal((await badTransport.json()).code, 0);
  const unknownSid = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling&sid=does-not-exist`);
  assert.equal(unknownSid.status, 400);
  assert.equal((await unknownSid.json()).code, 1);
  const badVersion = await fetch(`${BASE}/socket.io/?EIO=3&transport=polling`);
  assert.equal(badVersion.status, 400);
  assert.equal((await badVersion.json()).code, 5);
  const badMethod = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling`, { method: "POST", body: "1" });
  assert.equal(badMethod.status, 400);
  assert.equal((await badMethod.json()).code, 2);

  // CORS preflight
  const preflight = await fetch(`${BASE}/socket.io/?EIO=4&transport=polling`, {
    method: "OPTIONS",
    headers: { origin: "http://example.test", "access-control-request-method": "POST" },
  });
  assert.equal(preflight.status, 204);
  assert.ok(preflight.headers.get("access-control-allow-origin"));
  assert.ok(preflight.headers.get("access-control-allow-methods")?.includes("POST"));
}

async function main() {
  if (!existsSync(exe)) {
    throw new Error(`example binary not found: ${exe} (run: cargo build --features redis-stream --example chat_server)`);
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

    await test("raw Engine.IO v4 / Socket.IO v5 polling protocol", rawProtocolTests);

    await test("polling-only transport + welcome", async () => {
      const socket = await connect(BASE, { transports: ["polling"] });
      assert.equal(socket.io.engine.transport.name, "polling");
      const [sid, nsp] = await waitEvent(socket, "welcome");
      assert.equal(sid, socket.id);
      assert.equal(nsp, "/");
      socket.close();
    });

    await test("websocket-only transport", async () => {
      const socket = await connect(BASE, { transports: ["websocket"] });
      assert.equal(socket.io.engine.transport.name, "websocket");
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);
      assert.equal(who.nsp, "/");
      assert.ok(who.rooms.includes(socket.id));
      socket.close();
    });

    await test("default transport upgrades from polling to websocket", async () => {
      const socket = await connect(BASE);
      // The client starts on polling and upgrades to websocket right after connecting.
      assert.ok(["polling", "websocket"].includes(socket.io.engine.transport.name));
      await waitFor(() => socket.io.engine.transport.name === "websocket", 5000, "upgrade to websocket");
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);
      socket.close();
    });

    await test("auth, query and handshake headers are exposed", async () => {
      const socket = await connect(BASE, {
        query: { room: "lobby" },
        extraHeaders: { "x-test": "yes" },
      });
      await sleep(150); // let the upgrade finish
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.auth.token ?? undefined, undefined);
      assert.equal(who.query.room, "lobby");
      assert.equal(who.query.EIO, "4");
      assert.equal(who.xTest, "yes");
      assert.ok(who.url.startsWith("/socket.io/"));
      assert.ok(who.address.length > 0);
      socket.close();

      // auth payload of the CONNECT packet
      const authed = await connect(BASE, { auth: { token: "secret-token", role: "tester" } });
      const [whoAuthed] = await emitAck(authed, "whoami");
      assert.deepEqual(whoAuthed.auth, { token: "secret-token", role: "tester" });
      authed.close();
    });

    await test("middleware rejection sends CONNECT_ERROR with data", async () => {
      const socket = recordEvents(io(BASE, { reconnection: false, auth: { token: "reject" } }));
      const [error] = await waitEvent(socket, "connect_error", 5000);
      assert.equal(error.message, "unauthorized");
      assert.deepEqual(error.data, { reason: "bad token" });
      socket.close();
    });

    await test("namespaces: /admin, unknown namespace, dynamic namespace", async () => {
      const admin = await connect(`${BASE}/admin`, { auth: { token: "ok" } });
      const [greeting] = await waitEvent(admin, "admin-welcome");
      assert.equal(greeting, "hello admin");
      const ack = await emitAck(admin, "admin-echo", 1, "two");
      assert.deepEqual(ack, ["admin-echo", 1, "two"]);
      admin.close();

      const unknown = recordEvents(io(`${BASE}/nope`, { reconnection: false }));
      const [error] = await waitEvent(unknown, "connect_error", 5000);
      assert.equal(error.message, "Invalid namespace");
      unknown.close();

      const dynamic = await connect(`${BASE}/dynamic-42`, { auth: { token: "ok" } });
      const [dynamicGreeting] = await waitEvent(dynamic, "dynamic-welcome");
      assert.equal(dynamicGreeting, "/dynamic-42");
      dynamic.close();
    });

    await test("rooms: socket.to(room), socket.broadcast, io.emit, except", async () => {
      const a = await connect(BASE, { auth: { token: "a" } });
      const b = await connect(BASE, { auth: { token: "b" } });
      const c = await connect(BASE, { auth: { token: "c" } });

      assert.deepEqual(await emitAck(a, "join", "r1"), ["joined"]);
      assert.deepEqual(await emitAck(b, "join", "r1"), ["joined"]);

      let aGotRoomMessage = false;
      a.on("room-message", () => (aGotRoomMessage = true));
      a.emit("room", "r1", { text: "hi room" });
      const [message] = stripOffset(await waitEvent(b, "room-message"));
      assert.deepEqual(message, { text: "hi room" });
      await sleep(150);
      assert.equal(aGotRoomMessage, false, "sender must not receive its own socket.to(room) emit");

      // socket.broadcast.emit: everyone except the sender
      let aGotBroadcast = false;
      a.on("broadcast", () => (aGotBroadcast = true));
      a.emit("broadcast-except-me", "hello", 1);
      assert.deepEqual(stripOffset(await waitEvent(b, "broadcast")), ["hello", 1]);
      assert.deepEqual(stripOffset(await waitEvent(c, "broadcast")), ["hello", 1]);
      await sleep(150);
      assert.equal(aGotBroadcast, false, "sender must not receive socket.broadcast");

      // io.emit from the server (HTTP admin)
      const result = await post(BASE, "/admin/broadcast", { event: "all", args: [{ n: 1 }] });
      assert.equal(result.ok, true);
      for (const socket of [a, b, c]) assert.deepEqual(stripOffset(await waitEvent(socket, "all")), [{ n: 1 }]);

      // except(room): a and b are in r1 → excluded, only c receives
      let aGotFiltered = false;
      let bGotFiltered = false;
      a.on("filtered", () => (aGotFiltered = true));
      b.on("filtered", () => (bGotFiltered = true));
      await post(BASE, "/admin/broadcast", { event: "filtered", args: ["x"], except: ["r1"] });
      assert.deepEqual(stripOffset(await waitEvent(c, "filtered")), ["x"]);
      await sleep(150);
      assert.equal(aGotFiltered, false, "except(room) must exclude members (a)");
      assert.equal(bGotFiltered, false, "except(room) must exclude members (b)");

      // socket.emit to self ("direct")
      a.emit("to-me", "only-me", 2);
      assert.deepEqual(await waitEvent(a, "direct"), ["only-me", 2]);

      a.close();
      b.close();
      c.close();
    });

    await test("acknowledgements: client → server and server → client", async () => {
      const socket = await connect(BASE);
      const ack = await emitAck(socket, "ack-me", { hello: "world" });
      assert.deepEqual(ack, [{ pong: { hello: "world" } }, "extra"]);

      // server → client ack, direct emit to one socket
      socket.on("direct-ack", (value, callback) => callback(`client got ${value}`));
      const result = await post(BASE, "/admin/broadcast", { event: "direct-ack", args: ["ping"], room: socket.id, ack: true, timeout_ms: 1500 });
      assert.equal(result.ok, true);
      assert.deepEqual(result.acks, [["client got ping"]]);

      // server → client ack timeout when the client never acknowledges
      socket.on("no-ack", () => {});
      const timeoutResult = await post(BASE, "/admin/broadcast", { event: "no-ack", room: socket.id, ack: true, timeout_ms: 200 });
      assert.equal(timeoutResult.ok, false);
      assert.ok(timeoutResult.error.includes("timed out") || timeoutResult.error.includes("timeout"), timeoutResult.error);
      socket.close();
    });

    await test("binary payloads (client → server → client)", async () => {
      const socket = await connect(BASE);
      const payload = Buffer.from([1, 2, 3, 4, 250]);
      socket.emit("binary", payload, "tag");
      const [bytes, tag, count] = await waitEvent(socket, "binary-back");
      assert.ok(Buffer.isBuffer(bytes), "binary reply must be a Buffer");
      assert.deepEqual([...bytes], [250, 4, 3, 2, 1]);
      assert.equal(tag, "tag");
      assert.equal(count, 2);
      socket.close();
    });

    await test("socket.data + fetchSockets + socketsJoin / socketsLeave / disconnectSockets", async () => {
      const a = await connect(BASE, { auth: { token: "alice" } });
      const b = await connect(BASE, { auth: { token: "bob" } });
      assert.deepEqual(await emitAck(a, "set-data", { user: "alice" }), [{ user: "alice" }]);
      await emitAck(b, "set-data", { user: "bob" });
      await emitAck(a, "join", "team");
      await emitAck(b, "join", "team");

      const fetched = await post(BASE, "/admin/fetch", { room: "team" });
      assert.equal(fetched.ok, true);
      assert.equal(fetched.sockets.length, 2);
      const alice = fetched.sockets.find((socket) => socket.id === a.id);
      const bob = fetched.sockets.find((socket) => socket.id === b.id);
      assert.ok(alice && bob);
      assert.deepEqual(alice.data, { user: "alice" });
      assert.ok(alice.rooms.includes("team"));
      assert.equal(alice.handshake.auth.token, "alice");

      // bob joins "vip" via socketsJoin (targeting bob's own room)
      const joinResult = await post(BASE, "/admin/sockets-join", { room: b.id, rooms_to_join: ["vip"] });
      assert.equal(joinResult.ok, true);
      let [who] = await emitAck(b, "whoami");
      assert.ok(who.rooms.includes("vip"), `expected vip in ${who.rooms}`);
      const [aWho] = await emitAck(a, "whoami");
      assert.ok(!aWho.rooms.includes("vip"), "other sockets must not have joined");

      const vipA = waitEvent(a, "vip-msg", 400);
      await post(BASE, "/admin/broadcast", { event: "vip-msg", room: "vip" });
      assert.deepEqual(stripOffset(await waitEvent(b, "vip-msg")), []);
      await assert.rejects(vipA, /timeout/, "only the vip socket must receive the event");

      // socketsLeave on the "team" room
      await post(BASE, "/admin/sockets-leave", { room: "team", rooms_to_leave: ["team"] });
      await sleep(100);
      [who] = await emitAck(a, "whoami");
      assert.ok(!who.rooms.includes("team"), "team room should be left");
      const fetchedAfter = await post(BASE, "/admin/fetch", { room: "team" });
      assert.equal(fetchedAfter.sockets.length, 0);

      // disconnectSockets on a dedicated room
      const c = await connect(BASE);
      await emitAck(c, "join", "kick");
      await post(BASE, "/admin/disconnect", { room: "kick" });
      const [reason] = await waitEvent(c, "disconnect");
      assert.equal(reason, "io server disconnect");

      // local flag: only sockets of this node
      let localCount = 0;
      a.on("local-event", () => localCount++);
      await post(BASE, "/admin/broadcast", { event: "local-event", local: true });
      await sleep(150);
      assert.equal(localCount, 1);

      // disconnectSockets(close = true) closes the low-level connection: no auto-reconnect
      const d = recordEvents(io(BASE, { reconnection: true, reconnectionDelay: 100 }));
      await waitEvent(d, "connect");
      await emitAck(d, "join", "kick-close");
      await post(BASE, "/admin/disconnect", { room: "kick-close", close: true });
      await waitEvent(d, "disconnect");
      await sleep(400);
      assert.equal(d.connected, false, "client must not reconnect after disconnectSockets(true)");
      d.close();

      a.close();
      b.close();
    });

    await test("client disconnect event carries reason", async () => {
      const socket = await connect(BASE);
      await waitEvent(socket, "welcome");
      socket.disconnect();
      const [reason] = await waitEvent(socket, "disconnect");
      assert.equal(reason, "io client disconnect");
    });

    await test("connection remains healthy across several server ping/pong cycles", async () => {
      const socket = await connect(BASE, { transports: ["websocket"] });
      await sleep(3200); // pingInterval=1200ms, pingTimeout=1500ms → at least 2 pings
      assert.equal(socket.connected, true);
      const [who] = await emitAck(socket, "whoami");
      assert.equal(who.id, socket.id);
      socket.close();
    });

    await test("connection state recovery restores sid/rooms/data and replays missed events", async () => {
      const socket = recordEvents(
        io(BASE, {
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
        await emitAck(socket, "join", "rec-room");
        await emitAck(socket, "set-data", { counter: 7 });

        // Receive one event so the client learns the current recovery offset.
        await post(BASE, "/admin/broadcast", { event: "tick", args: [1], room: "rec-room" });
        const [value] = await waitEvent(socket, "tick");
        assert.equal(value, 1);

        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        const [reason] = await waitEvent(socket, "disconnect");
        assert.equal(reason, "transport close");

        // Broadcast while the client is away.
        await sleep(100);
        await post(BASE, "/admin/broadcast", { event: "tick", args: [2], room: "rec-room" });
        await post(BASE, "/admin/broadcast", { event: "tick", args: [3], room: "other-room" });

        // Reconnect and verify recovery.
        await waitEvent(socket, "connect", 8000);
        assert.equal(socket.recovered, true, "client should report recovered=true");
        assert.equal(socket.id, firstSid, "socket id must be restored");
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.equal(who.id, firstSid);
        assert.ok(who.rooms.includes("rec-room"), "rooms must be restored");
        assert.deepEqual(who.data, { counter: 7 });

        const [missedValue] = await waitEvent(socket, "tick", 3000);
        assert.equal(missedValue, 2, "event broadcast while disconnected must be replayed");
      } finally {
        socket.close();
      }
    });

    await test("connection state recovery survives a .local() broadcast", async () => {
      const socket = recordEvents(
        io(BASE, {
          reconnection: true,
          reconnectionDelay: 100,
          reconnectionDelayMax: 200,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      const ticks = [];
      socket.on("tick", (value) => ticks.push(value));
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "rec-local");
        await emitAck(socket, "set-data", { counter: 11 });

        // A regular broadcast teaches the client a real recovery offset.
        await post(BASE, "/admin/broadcast", { event: "tick", args: [1], room: "rec-local" });
        assert.equal((await waitEvent(socket, "tick"))[0], 1);
        const cursor = socket._lastOffset;
        assert.match(cursor, /^\d+-\d+$/, "initial recovery cursor must be a real offset");

        // A `.local()` broadcast must also carry a real history offset on the local adapter.
        await post(BASE, "/admin/broadcast", {
          event: "tick",
          args: [2],
          room: "rec-local",
          local: true,
        });
        assert.equal((await waitEvent(socket, "tick"))[0], 2);
        assert.match(
          socket._lastOffset,
          /^\d+-\d+$/,
          ".local() broadcast must advance the cursor to a real history offset",
        );

        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(100);
        await post(BASE, "/admin/broadcast", { event: "tick", args: [3], room: "rec-local" });

        await waitEvent(socket, "connect", 8000);
        assert.equal(socket.recovered, true, "recovery after .local() must succeed");
        assert.equal(socket.id, firstSid);
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.ok(who.rooms.includes("rec-local"), "rooms must be restored after .local()");
        assert.deepEqual(who.data, { counter: 11 });
        assert.equal((await waitEvent(socket, "tick", 3000))[0], 3);
        await sleep(50);
        assert.deepEqual(ticks, [1, 2, 3], "all broadcasts must be delivered exactly once");
      } finally {
        socket.close();
      }
    });

    await test("recovery: trailing-string local and direct events preserve the cursor", async () => {
      const socket = recordEvents(
        io(BASE, {
          reconnection: false,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "cursor-local-room");

        await post(BASE, "/admin/broadcast", { event: "tick", args: [1], room: "cursor-local-room" });
        assert.equal(stripOffset(await waitEvent(socket, "tick"))[0], 1);
        const cursor = socket._lastOffset;
        assert.match(cursor, /^\d+-\d+$/, "initial cursor must be a real offset");

        // LocalAdapter `.local()` events are persisted in its history and carry a real
        // offset, including when the payload itself ends in a string.
        await post(BASE, "/admin/broadcast", {
          event: "local-notice",
          args: ["已读"],
          room: "cursor-local-room",
          local: true,
        });
        const localNotice = await waitEvent(socket, "local-notice");
        assert.equal(localNotice[0], "已读");
        assert.match(localNotice[1], /^\d+-\d+$/, "local broadcast carries a real history offset");
        const localCursor = socket._lastOffset;
        assert.equal(localCursor, localNotice[1]);
        assert.notEqual(localCursor, cursor, ".local() advances to its own history offset");

        // Direct socket.emit is not in history: the last valid cursor is appended so the
        // official client's `_lastOffset` is not replaced by the string payload.
        socket.emit("to-me", "已读");
        assert.deepEqual(await waitEvent(socket, "direct"), ["已读", localCursor]);
        assert.equal(socket._lastOffset, localCursor);

        // A no-argument event also ends in a string on the wire (its event name).
        socket.emit("to-me");
        assert.deepEqual(await waitEvent(socket, "direct"), [localCursor]);
        assert.equal(socket._lastOffset, localCursor);

        // Numeric trailing payloads need no stamp and leave the cursor untouched.
        socket.emit("to-me", "only-me", 2);
        assert.deepEqual(await waitEvent(socket, "direct"), ["only-me", 2]);
        assert.equal(socket._lastOffset, localCursor);

        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(100);
        await post(BASE, "/admin/broadcast", { event: "tick", args: [2], room: "cursor-local-room" });

        socket.connect();
        await waitEvent(socket, "connect", 8000);
        assert.equal(socket.recovered, true, "string/direct events must not poison recovery");
        assert.equal(socket.id, firstSid);
        assert.equal(stripOffset(await waitEvent(socket, "tick", 3000))[0], 2);
        const restoredCursor = socket._lastOffset;
        assert.match(restoredCursor, /^\d+-\d+$/);

        socket.emit("to-me", "恢复后");
        assert.deepEqual(await waitEvent(socket, "direct"), ["恢复后", restoredCursor]);
        assert.equal(socket._lastOffset, restoredCursor);
      } finally {
        socket.close();
      }
    });

    await test("recovery: polling replay of 10 missed messages succeeds", async () => {
      const socket = recordEvents(
        io(BASE, {
          transports: ["polling"],
          reconnection: false,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "poll-replay-room");
        await post(BASE, "/admin/broadcast", { event: "tick", args: [-1], room: "poll-replay-room" });
        assert.equal(stripOffset(await waitEvent(socket, "tick"))[0], -1);
        assert.match(socket._lastOffset, /^\d+-\d+$/, "client must know a valid cursor");

        const before = await serverMetrics();
        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(50);
        for (let i = 1; i <= 10; i++) {
          await post(BASE, "/admin/broadcast", { event: "tick", args: [i], room: "poll-replay-room" });
        }

        socket.connect();
        await waitEvent(socket, "connect", 8000);
        assert.equal(socket.recovered, true, "10 missed messages fit the replay budget");
        assert.equal(socket.id, firstSid);
        for (let i = 1; i <= 10; i++) {
          const args = await waitEvent(socket, "tick", 3000);
          assert.equal(stripOffset(args)[0], i, "replayed messages must arrive in order");
        }
        const after = await serverMetrics();
        assert.equal(after.recovery_success, before.recovery_success + 1);
        assert.equal(after.recovery_missed_packets, before.recovery_missed_packets + 10);
        assert.equal(after.dropped_outbound, before.dropped_outbound);
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, true);
        assert.equal(who.id, firstSid);
      } finally {
        socket.close();
      }
    });

    await test("recovery: polling replay over budget falls back without false success", async () => {
      const socket = recordEvents(
        io(BASE, {
          transports: ["polling"],
          reconnection: false,
          connectionStateRecovery: { maxDisconnectionDuration: 30000 },
        }),
      );
      try {
        await waitEvent(socket, "connect");
        await waitEvent(socket, "welcome");
        const firstSid = socket.id;
        await emitAck(socket, "join", "poll-budget-room");
        await post(BASE, "/admin/broadcast", { event: "tick", args: [-1], room: "poll-budget-room" });
        assert.equal(stripOffset(await waitEvent(socket, "tick"))[0], -1);
        assert.match(socket._lastOffset, /^\d+-\d+$/, "client must know a valid cursor");

        const before = await serverMetrics();
        const closed = await post(BASE, "/admin/engine-close", { sid: socket.io.engine.id });
        assert.equal(closed.ok, true);
        await waitEvent(socket, "disconnect");
        await sleep(50);
        // Default max_recovery_replay_packets/max_outbound_queue are 1024; 1,025 missed
        // messages easily fit the byte budget but need 1,026 frames including CONNECT.
        for (let i = 0; i < 1025; i++) {
          const result = await post(BASE, "/admin/broadcast", {
            event: "tick",
            args: [i],
            room: "poll-budget-room",
          });
          assert.equal(result.ok, true);
        }
        drainEvent(socket, "tick");

        socket.connect();
        await waitEvent(socket, "connect", 10000);
        assert.equal(socket.recovered, false, "over-budget replay must fall back to normal connect");
        assert.notEqual(socket.id, firstSid);
        assert.equal(socket.connected, true);
        const after = await serverMetrics();
        assert.equal(
          after.recovery_success,
          before.recovery_success,
          "over-budget replay must not increment recovery_success",
        );
        assert.equal(after.recovery_missed_packets, before.recovery_missed_packets);
        assert.equal(
          after.dropped_outbound,
          before.dropped_outbound,
          "fallback must not enqueue partially or drop outbound frames",
        );
        await sleep(300);
        assert.equal(socket.connected, true, "fallback connection must stay online");
        assert.equal(socket.__buffer.get("tick")?.length ?? 0, 0, "no partial replay may be delivered");
        const [who] = await emitAck(socket, "whoami");
        assert.equal(who.recovered, false);
        assert.equal(who.id, socket.id);
      } finally {
        socket.close();
      }
    });

    await test("recovery: a fresh reconnect without pid/offset is not recovered", async () => {
      const first = await connect(BASE);
      const firstSid = first.id;
      first.close();
      const second = await connect(BASE);
      assert.notEqual(second.id, firstSid);
      const [who] = await emitAck(second, "whoami");
      assert.equal(who.recovered, false);
      second.close();
    });

    await test("events from one socket are processed in order", async () => {
      const receiver = await connect(BASE);
      const sender = await connect(BASE);
      try {
        const count = 20;
        for (let i = 0; i < count; i++) {
          await emitAck(receiver, "join", `ord-${i}`);
        }
        // Fire-and-forget: "join" followed immediately by "room" for the same room. Each
        // pair must run in order on the server, otherwise the room message is lost.
        for (let i = 0; i < count; i++) {
          sender.emit("join", `ord-${i}`);
          sender.emit("room", `ord-${i}`, i);
        }
        const received = [];
        for (let i = 0; i < count; i++) {
          const [value] = stripOffset(await waitEvent(receiver, "room-message", 5000));
          received.push(value);
        }
        assert.deepEqual(received, Array.from({ length: count }, (_, i) => i));
        // No extra / out-of-order messages arrived afterwards.
        await sleep(100);
        assert.equal(receiver.__buffer.get("room-message")?.length ?? 0, 0);
      } finally {
        receiver.close();
        sender.close();
      }
    });

    await test("dynamic namespaces are reclaimed after the last socket leaves", async () => {
      const list = async () => (await post(BASE, "/admin/namespaces", {})).namespaces;
      const before = await list();
      assert.ok(before.includes("/"), "main namespace should be registered");
      assert.ok(!before.includes("/dynamic-777"), "dynamic namespace should start unregistered");

      const socket = recordEvents(io(`${BASE}/dynamic-777`, { reconnection: false }));
      await waitEvent(socket, "dynamic-welcome");
      const connected = await list();
      assert.ok(connected.includes("/dynamic-777"), "dynamic namespace should be registered while connected");

      socket.close();
      await waitFor(async () => !(await list()).includes("/dynamic-777"), 5000, "dynamic namespace reclamation");

      // A second visit creates it again (the regex template is still in place).
      const again = recordEvents(io(`${BASE}/dynamic-777`, { reconnection: false }));
      await waitEvent(again, "dynamic-welcome");
      assert.ok((await list()).includes("/dynamic-777"));
      again.close();
      await waitFor(async () => !(await list()).includes("/dynamic-777"), 5000, "dynamic namespace reclamation (second)");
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