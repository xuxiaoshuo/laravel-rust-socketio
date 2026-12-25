# laravel-socketio

[![CI](https://github.com/xuxiaoshuo/laravel-rust-socketio/actions/workflows/ci.yml/badge.svg)](https://github.com/xuxiaoshuo/laravel-rust-socketio/actions/workflows/ci.yml)
[![docs.rs](https://img.shields.io/docsrs/laravel-socketio)](https://docs.rs/laravel-socketio)
[![crates.io](https://img.shields.io/crates/v/laravel-socketio.svg)](https://crates.io/crates/laravel-socketio)
[![license](https://img.shields.io/crates/l/laravel-socketio.svg)](LICENSE)

A **Socket.IO server for Rust**, built for [Laravel for Rust](https://laravel.com/rust/docs/packages#introduction) (`laravel-rust` 0.5, axum 0.8) — and usable as a plain `axum` service too.

It implements the **current Socket.IO wire protocols**:

- **Engine.IO v4** (`EIO=4`): HTTP long-polling, WebSocket, and the polling → WebSocket upgrade (`2probe` / `3probe` / `6` noop / `5`).
- **Socket.IO protocol v5** (the protocol spoken by Socket.IO 4.x clients): `CONNECT`, `DISCONNECT`, `EVENT`, `ACK`, `CONNECT_ERROR`, `BINARY_EVENT`, `BINARY_ACK`.

The official `socket.io-client` v4 (tested with 4.8.x) works against it out of the box, including binary payloads and connection state recovery.

## Feature matrix

| Area | What is supported |
| --- | --- |
| Transports | HTTP long-polling, WebSocket, polling → WebSocket upgrade, CORS preflight, `maxPayload` enforcement; optional gzip/deflate polling responses (`http-compression` feature) |
| Namespaces | Static namespaces (`io.of("/admin")`), regex / dynamic namespaces (`io.of_regex("^/dynamic-\\d+$")`) reclaimed automatically after their last socket leaves, `on_new_namespace` |
| Rooms | `socket.join` / `socket.leave`, `socket.rooms()`, `socket.in_room(room)`, implicit room = socket id |
| Events | Bidirectional events processed **in order per socket**, client → server ack (`Ack`), server → client ack (`emit_with_ack`), `emitWithAck` broadcasts, catch-all `on_any` (`onAny`) and `on_any_outgoing` (`onAnyOutgoing`) listeners |
| Binary | `Arg::Binary` attachments, `BINARY_EVENT` / `BINARY_ACK`, raw binary frames (WebSocket) and `b<base64>` (polling) |
| Broadcast flags | `to` / `in_`, `except`, `local`, `volatile`, `timeout` |
| Server APIs | `fetchSockets`, `all_sockets` (`allSockets`), `socketsJoin`, `socketsLeave`, `disconnectSockets`, `serverSideEmit`, `serverSideEmitWithAck` |
| Recovery | Connection state recovery (Socket.IO 4.6+): `pid`, offsets, missed-event replay, `RECOVERABLE_DISCONNECT_REASONS` only (`transport close`, `ping timeout`), `skip_middlewares` option. Histories and replays are bounded by entries, logical bytes and transport frames; replay admission is atomic with the outbound queue, so over-budget replays fall back to a clean normal connection and only count as recovered after enqueue. `.local()` broadcasts use real local-adapter offsets and preserve the valid cluster cursor on Redis; direct string/no-arg events also keep the official client's `_lastOffset` intact. Local offset lookup probes the newest 128 entries first. |
| Connection | Middlewares (`ConnectError` with optional `data`), pre-session `allowRequest` admission hook (HTTP 403 `{"code":4,"message":...}`), `socket.data`, `socket.handshake` (headers, query, auth, address, url, issued) |
| Cluster adapter | **Redis Streams only** (`RedisStreamAdapter`) — no Redis Pub/Sub. Lazy connect (nodes start while Redis is down), automatic reconnect with capped exponential backoff + jitter for heartbeat, stream and reply loops, in-process `LocalAdapter` for single-node and tests. Namespace-sharded streams (`stream_count`), compact metadata, optional plaintext-only entries. |
| Parser | Default JSON Socket.IO parser; optional **MessagePack** parser (`msgpack` feature, compatible with `socket.io-msgpack-parser` v3 / notepack.io, including `undefined` and ArrayBuffer ext-type-0 arguments) |
| Robustness | Bounded Socket.IO decoder (≤1024 binary attachments, JSON nesting limit, MessagePack structural pre-validation with depth ≤64 before allocation), deterministic fuzz-regression tests, five cargo-fuzz targets and Redis kill/restart chaos e2e |
| Backpressure | Bounded per-socket inbound queue (`max_inbound_queue`, default 1024 events / `max_inbound_bytes`, default 8 MiB), per-connection outbound queue (`max_outbound_queue`, default 1024 frames / `max_outbound_bytes`, default 8 MiB), recovery replay (`max_recovery_replay_packets`, default 1024 frames), per-socket pending ACKs (`max_pending_acks`, default 256) and cluster request/response operations (`max_pending_cluster_requests`, default 1024); slow/flooding connections are closed or rejected. Per-connection WebSocket read buffer defaults to 8 KiB (`ws_read_buffer_size`, independent of `max_payload`), down from tungstenite's 128 KiB; write buffer defaults to 8 KiB (`ws_write_buffer_size`). |
| Observability | Lock-free counters/gauges via `Server::metrics()` → `MetricsSnapshot` (+ `to_prometheus()` text format): connections, sockets, events, broadcasts, cluster traffic, queue drops/bytes, pending ACKs/cluster requests, WS upgrades, ack timeouts, Redis errors/reconnects/stream lag (max across shards) and broadcast/handler latency summaries |
| Laravel | `SocketIoServiceProvider`, `SocketIo` (Deref to `Server`), `SocketIoConfig::from_env`, HTTP routes registered automatically |

Not implemented: WebTransport transport, HTTP/2-only features, `connectionStateRecovery` for direct `socket.emit` (same as the official server — only adapter broadcasts are recoverable).

## Usage

### As an axum service

```rust
use laravel_socketio::prelude::*;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut builder = Server::builder()
        .path("/socket.io")
        .ping_interval(Duration::from_secs(25))
        .ping_timeout(Duration::from_secs(20))
        .max_payload(1_000_000);
    // Cluster mode (requires `features = ["redis-stream"]`):
    // builder = builder.adapter(RedisStreamAdapter::connect("redis://127.0.0.1:6379/0", Default::default()).await?);
    let io = builder.build().await;

    io.on_connection(|socket: Socket| async move {
        let _ = socket.emit("welcome", socket.id().to_owned()).await;

        socket.on("chat", |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
            let _ = socket.to("lobby").emit("chat", args).await;
            if let Some(ack) = ack {
                ack.send("delivered");
            }
        });
    });

    let app = axum::Router::new()
        .route("/socket.io", axum::routing::any(endpoint))
        .route("/socket.io/", axum::routing::any(endpoint))
        .route("/socket.io/{*rest}", axum::routing::any(endpoint))
        .with_state(io);
    let listener = tokio::net::TcpListener::bind("0.0.0.0:3000").await?;
    // `.into_make_service_with_connect_info::<std::net::SocketAddr>()` fills `handshake.address`.
    axum::serve(listener, app.into_make_service_with_connect_info::<std::net::SocketAddr>()).await?;
    Ok(())
}

async fn endpoint(
    axum::extract::State(io): axum::extract::State<Server>,
    request: axum::extract::Request,
) -> axum::response::Response {
    io.handle_http(request).await
}
```

### Namespaces, middlewares and events

```rust
use laravel_socketio::prelude::*;
use serde_json::json;

io.use_middleware(|socket: Socket| async move {
    if socket.handshake().auth.get("token").and_then(|v| v.as_str()) == Some("secret") {
        Ok(())
    } else {
        Err(ConnectError::with_data("unauthorized", json!({ "reason": "bad token" })))
    }
});

// Handler arities: (Socket, Vec<Arg>, Option<Ack>) | (Socket, Vec<Arg>) | (Socket)
io.on_connection(|socket: Socket| async move {
    socket.set_data(json!({ "name": "anonymous" }));

    socket.on("join", |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
        if let Some(Arg::Json(serde_json::Value::String(room))) = args.first() {
            socket.join(room.clone());
        }
        if let Some(ack) = ack {
            ack.send("joined");                     // one argument
        }
    });

    // Multiple ack arguments: pass a Vec<Arg> (or a tuple / array of Into<Arg>).
    socket.on("ack-me", |_socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
        if let Some(ack) = ack {
            ack.send(vec![Arg::from(json!({ "pong": true })), Arg::from("extra")]);
        }
    });
});

// Sub-namespace with ack.
let admin = io.of("/admin");
admin.on("ping", |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
    if let Some(ack) = ack {
        ack.send(vec![Arg::from("pong"), Arg::from(socket.nsp().to_owned())]);
    }
});

// Dynamic (regex) namespaces: every matching name gets its own Namespace instance, which is
// reclaimed automatically once its last socket disconnects (the regex template stays).
let dynamic = io.of_regex(r"^/tenant-\d+$")?;
dynamic.on_connection(|socket: Socket| async move {
    let _ = socket.emit("tenant", socket.nsp().to_owned()).await;
});
```

### Broadcasting, ack, socket management

```rust
// Broadcast from the server:
io.to("room-1").except("muted").emit("news", ("hello", 1)).await?;
// `.local()` delivers only to sockets connected to this node. On LocalAdapter it is recorded
// in the local recovery history and replayed like any other broadcast; on RedisStreamAdapter it
// is not published to the cluster stream and is not replayed after reconnect. With recovery
// enabled, a Redis `.local()` event whose payload ends in a string (or has no payload) appends
// each recipient's last valid cluster cursor as a trailing argument so the official client's
// `_lastOffset` is not overwritten; numeric/object/binary payloads are left unchanged.
io.in_("room-1").local().emit("only-this-node", ()).await?;
io.emit("everyone", json!({ "at": 1 })).await?;

// Broadcast with acknowledgements (emitWithAck):
let responses: Vec<Vec<Arg>> = io.to("room-1").timeout(Duration::from_secs(2)).emit_with_ack("question", "1+1?").await?;
// Each entry is one socket's acknowledgement arguments; sockets that did not answer are
// reported in `Error::AckTimeout { responses, timed_out }`.

// Socket management (works across the cluster):
let sockets = io.to("room-1").fetch_sockets().await?;      // Vec<RemoteSocket { id, rooms, data, handshake }>
let all_ids: std::collections::HashSet<String> = io.all_sockets().await?; // allSockets() across the cluster
io.to("room-1").sockets_join(vec!["vip"]).await?;
io.to("vip").sockets_leave(vec!["vip"]).await?;
io.to("room-1").disconnect_sockets(false).await?;         // false = keep the connection, true = close it

// Direct events and server → client ack:
socket.emit("notice", ("hi", 2)).await?;
let reply: Vec<Arg> = socket.emit_with_ack("ping", "now", Duration::from_secs(1)).await?;

// Catch-all listeners (official onAny / onAnyOutgoing):
// on_any runs before the event's specific listeners; handler arities:
// (Socket, String, Vec<Arg>, Option<Ack>) | (Socket, String, Vec<Arg>) | (Socket, String).
socket.on_any(|socket: Socket, event: String, args: Vec<Arg>| async move {
    let _ = (socket.id(), event, args);
});
// on_any_outgoing observes direct socket.emit / emit_with_ack calls, not broadcasts.
socket.on_any_outgoing(|_socket: Socket, event: String, args: Vec<Arg>| async move {
    let _ = (event, args);
});

// serverSideEmit: reaches the other nodes' `on_server_event` listeners.
io.on_server_event("cluster-ping", |event: ServerEvent| async move {
    if let Some(ack) = event.ack {
        ack.send(json!({ "echo": "pong" }));
    }
});
io.server_side_emit("cluster-ping", "hello").await?;
let answers: Vec<Vec<Arg>> = io.server_side_emit_with_ack("cluster-ping", "hello", Duration::from_secs(2)).await?;
```

### Connection state recovery

```rust
let io = Server::builder()
    .connection_state_recovery(Duration::from_secs(120), /* skip_middlewares = */ false)
    .build()
    .await;
```

- The server sends a `pid` in its `CONNECT` reply; every broadcast event carries an extra trailing recovery offset argument (`"<ms>-<seq>"` for `LocalAdapter`, the Redis Stream entry id for `RedisStreamAdapter`), exactly like the official server.
- On reconnect the client sends `auth = { pid, offset }`; when the session is still stored and the offset is still in the history, the server restores the socket id, rooms and `socket.data`, sets `socket.recovered() == true`, and replays the broadcasts missed while offline.
- Only `transport close` and `ping timeout` disconnects are recoverable. A session is consumed by the first successful restore; an invalid/trimmed offset or an over-budget replay leaves recovery rejected without delivering a partial replay.
- Recovery budgets are configurable: `max_recovery_history_entries` (default 10,000, `LocalAdapter`), `max_recovery_history_bytes` (default 128 MiB, `LocalAdapter`), `max_recovery_replay_bytes` (default 8 MiB per recovered session, enforced by the adapter before claiming the session), and `max_recovery_replay_packets` (default 1024 transport frames per replay: the recovered `CONNECT` + missed event frames + binary attachments). The packet budget is also preflighted atomically against the connection's remaining outbound frame and byte capacity (polling bytes are counted after Base64 expansion): the whole replay is accepted and queued in one lock or rejected before any frame is queued. A rejected packet/queue admission falls back to a fresh normal connection without a partial replay, outbound drops or disconnection (the adapter has already claimed the stored session by then). `recovery_success` / `recovery_missed_packets` only increment after the full replay is enqueued.
- Replay lookup in `LocalAdapter` searches the newest 128 history entries backwards first and falls back to the older prefix, keeping short reconnects O(1)-ish instead of scanning up to 10,000 entries under the history mutex.
- `.local()` broadcasts on `LocalAdapter` are recorded in its history with real offsets and replayed after reconnect; on `RedisStreamAdapter` they are delivered only to sockets currently connected to the issuing node, do not enter the shared stream/history, and are not replayed after reconnect. To keep the official client's `_lastOffset` valid, a Redis `.local()` event (or structured `.local()` packet) whose wire payload ends in a string — including events with no payload, where the event name is the last element — has each recipient's last valid recovery offset appended as a trailing argument. Numeric, object and binary trailing payloads are untouched, and events with an ACK id are not stamped because the client's ack callback occupies the trailing slot.
- Only adapter broadcasts (`io.to(...)`, `io.emit(...)`, `socket.to(...)`, `socket.broadcast()`) are recorded and replayed. A direct `socket.emit(...)` is written straight to the transport and is not recoverable — this matches the official server. When recovery is enabled and the socket already knows a valid cursor, direct events that end in a string (or have no payload) also append that offset as an extra trailing argument so `_lastOffset` stays valid; `emit_with_ack` is unaffected. Use object payloads (for example `{"text":"hi"}`) when exact payload arity must not change.

### Handshake admission (`allowRequest`)

`ServerBuilder::allow_request` runs before any Engine.IO session, socket or queue is allocated, for
both long-polling and WebSocket opening requests. Return `Ok(())` to admit or `Err(reason)` to reject
with HTTP 403 and body `{"code":4,"message":reason}` (`"Forbidden"` when the reason is empty).
Follow-up requests carrying an existing `sid` skip the hook.

```rust
let io = Server::builder()
    .allow_request(|handshake| {
        let admitted = handshake.header("authorization") == Some("Bearer secret")
            || handshake.query.get("token").is_some_and(|token| token == "secret");
        async move {
            if admitted { Ok(()) } else { Err("unauthorized") }
        }
    })
    .build()
    .await;
```

The hook sees handshake headers, query parameters, client address, URL and `secure`; the Socket.IO
`auth` payload is only sent later in the `CONNECT` packet, so keep token/role checks that depend on
`handshake.auth` in a namespace middleware.

### Laravel for Rust integration

Enable the `laravel` feature (it implies `redis-stream`):

```toml
[dependencies]
laravel-socketio = { path = "../laravel-socketio", features = ["laravel"] }
```

```rust
use laravel::Application;
use laravel_socketio::laravel::{SocketIo, SocketIoServiceProvider};
use laravel_socketio::prelude::*;

let app = Application::configure()
    .with_providers(|providers| {
        providers.add(SocketIoServiceProvider);
    })
    .booted(|app| async move {
        let io = app.resolve::<SocketIo>().await?;   // Deref<Target = Server>
        io.on_connection(|socket: Socket| async move {
            let _ = socket.emit("welcome", "hi").await;
        });
        Ok(())
    })
    .create();
```

`SocketIoServiceProvider`

- reads [`SocketIoConfig`] from the environment in `config()`,
- registers the `SocketIo` singleton lazily in `register()` (Redis is only contacted when the service is first resolved),
- mounts routes on the configured path: `ANY {path}`, `ANY {path}/`, `ANY {path}/{*rest}`, all served by `SocketIo::handle_http`.

Environment variables:

| Variable | Default | Description |
| --- | --- | --- |
| `SOCKETIO_PATH` | `/socket.io` | HTTP path the endpoint is mounted on |
| `SOCKETIO_REDIS_URL` | falls back to `REDIS_URL`; unset = single node | Redis URL for the Redis Streams adapter |
| `SOCKETIO_REDIS_STREAM` | `socket.io` | name of the cluster stream |
| `SOCKETIO_REDIS_MAX_LEN` | `10000` | approximate stream length (`XADD MAXLEN ~`) |
| `SOCKETIO_REDIS_SESSION_PREFIX` | `sio:session:` | key prefix of recovery sessions |
| `SOCKETIO_PING_INTERVAL_MS` | `25000` | Engine.IO `pingInterval` |
| `SOCKETIO_PING_TIMEOUT_MS` | `20000` | Engine.IO `pingTimeout` |
| `SOCKETIO_MAX_PAYLOAD` | `1000000` | maximum payload size in bytes |
| `SOCKETIO_CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` (`none` disables CORS headers) |
| `SOCKETIO_RECOVERY` | `false` | enable connection state recovery |
| `SOCKETIO_RECOVERY_MAX_DISCONNECTION_MS` | `120000` | recovery window |
| `SOCKETIO_RECOVERY_SKIP_MIDDLEWARES` | `false` | skip middlewares for restored sessions |
| `SOCKETIO_ADAPTER_TIMEOUT_MS` | `5000` | default adapter request/response timeout |
| `SOCKETIO_HANDSHAKE_HEADERS` | `all` | retained handshake headers: `all`, `common` (host, user-agent, origin, referer, authorization, cookie, forwarded headers) or `none` |
| `SOCKETIO_MAX_INBOUND_QUEUE` | `1024` | queued client events per socket before the connection is closed |
| `SOCKETIO_MAX_INBOUND_BYTES` | `8388608` | logical byte cap of one socket's queued inbound events |
| `SOCKETIO_MAX_OUTBOUND_QUEUE` | `1024` | buffered outbound frames per connection before the slow connection is closed |
| `SOCKETIO_MAX_OUTBOUND_BYTES` | `8388608` | logical byte cap of one connection's outbound queue |
| `SOCKETIO_MAX_PENDING_ACKS` | `256` | maximum simultaneously pending server-side ACKs per socket |
| `SOCKETIO_WS_READ_BUFFER_SIZE` | `8192` | per-connection WebSocket read buffer in bytes (independent of `SOCKETIO_MAX_PAYLOAD`) |
| `SOCKETIO_WS_WRITE_BUFFER_SIZE` | `8192` | per-connection WebSocket write buffer in bytes |
| `SOCKETIO_WS_WRITE_BATCH_BYTES` | `65536` | logical byte budget drained per batched WebSocket write (up to 64 frames) |
| `SOCKETIO_MAX_RECOVERY_HISTORY_ENTRIES` | `10000` | recovery history entries kept by the local adapter |
| `SOCKETIO_MAX_RECOVERY_HISTORY_BYTES` | `134217728` | logical byte cap of the local recovery history (128 MiB) |
| `SOCKETIO_MAX_RECOVERY_REPLAY_BYTES` | `8388608` | maximum logical bytes replayed to one recovered session (8 MiB); over budget falls back to a normal reconnect |
| `SOCKETIO_MAX_RECOVERY_REPLAY_PACKETS` | `1024` | maximum transport frames queued for one recovery replay (CONNECT + missed packets + binary attachments); checked atomically with the outbound queue, over budget falls back to a normal reconnect |
| `SOCKETIO_REDIS_REPLY_STREAM_TTL_MS` | `60000` | TTL refreshed on every Redis node reply stream write (`0` disables expiry; graceful shutdown deletes the stream) |
| `SOCKETIO_MAX_PENDING_CLUSTER_REQUESTS` | `1024` | maximum simultaneously pending cluster request/response operations |
| `SOCKETIO_REDIS_STREAM_COUNT` | `1` | number of namespace-sharded cluster streams |
| `SOCKETIO_REDIS_ONLY_PLAINTEXT` | `false` | omit binary attachment fields (binary broadcasts are rejected) |

### Observability

`Server::metrics()` returns a `MetricsSnapshot` of relaxed-atomic counters with no locking on
the hot paths; `to_prometheus()` renders them in the Prometheus text format:

```rust
let metrics = io.metrics();
println!("active sockets: {}", metrics.sockets_active);
let text = metrics.to_prometheus(); // # HELP / # TYPE laravel_socketio_* lines
```

Counters and gauges: `connections_total` / `connections_active`, `sockets_total` /
`sockets_active`, `events_received`, `events_emitted`, `broadcasts_total`, `cluster_published`,
`cluster_received`, `dropped_inbound`, `dropped_outbound`, `ws_upgrades`, `ack_timeouts`,
`pending_acks` (current pending server-side ACKs), `pending_cluster_requests`,
`outbound_queue_bytes` (current logical queued outbound bytes), `redis_errors`,
`redis_reconnects`, `redis_stream_lag` (milliseconds between the newest consumed stream entry
and now, 0 when caught up; with sharded streams this is the maximum across shards so a lagging
shard is visible), `recovery_success`, `recovery_missed_packets`, plus Prometheus
summaries `broadcast_duration_seconds` and `event_handler_duration_seconds`.
You can expose it from axum with a route such as:

```rust
async fn metrics(axum::extract::State(io): axum::extract::State<Server>) -> String {
    io.metrics().to_prometheus()
}
```

### MessagePack parser (`msgpack` feature)

Enable the optional `msgpack` feature to swap the wire codec for a MessagePack parser compatible
with the official `socket.io-msgpack-parser` v3 client (`new Socket(..., { parser: msgpackParser })`):

```toml
laravel-socketio = { version = "0.1", features = ["msgpack"] }
```

(The crate's own fuzz targets call `packet::decode_msgpack(&bytes)` directly.)

Every Socket.IO packet is a MessagePack map `{type, nsp, data?, id?}` sent as an Engine.IO binary
message (base64 `b…` entry on long-polling). Binary arguments are native MessagePack `bin` values
or notepack.io ext-type-0 values (`ArrayBuffer` / typed arrays in browsers), embedded in the packet
with no placeholders or separate attachment frames. notepack.io's `fixext1 type 0` encoding of
`undefined` is accepted for optional packet fields such as an absent `data` or `id`. Text Engine.IO
frames are rejected when this feature is enabled. Decoding validates declared lengths, element
counts, nesting depth (64) and the 1024-binary limit against the bytes actually received before
allocating, so malformed or amplified headers fail fast. When combined with `redis-stream`, binary
frames are stored in the raw `fb` stream field and broadcast metadata stays compact. The real-client
e2e suite (`tests/e2e/msgpack.mjs`) drives this mode with the official `socket.io-client` plus
`socket.io-msgpack-parser`. Notepack extension types other than 0 (for example `Date`) are rejected.

### Long-polling compression (`http-compression` feature)

Enable the optional `http-compression` feature to gzip/deflate large HTTP long-polling responses:

```toml
laravel-socketio = { version = "0.1", features = ["http-compression"] }
```

The server negotiates `Accept-Encoding` (`gzip`, `deflate`, `x-gzip`, q-values and `*`) and compresses
polling bodies of at least 1 KiB with the fast compression level. Responses that do not shrink stay
uncompressed; compressed responses carry an exact `Content-Length`, `Content-Encoding` and
`Vary: Accept-Encoding`. The default feature set does not pull in the compressor. At runtime
`ServerBuilder::http_compression(bool)` (or `SOCKETIO_HTTP_COMPRESSION=false` in Laravel) disables it.
If a reverse proxy or CDN already compresses responses, keep compression at exactly one layer
(either disable it here or disable proxy gzip for `/socket.io` polling) to avoid double compression.

### Allocator and deployment tuning

- Build release binaries with `lto = "thin"` (or `"fat"`) and `codegen-units = 1`; this usually
  trades longer builds for measurable throughput in the JSON encoder and fan-out paths.
- The `mimalloc` feature swaps the global allocator when used with the bundled example:

  ```toml
  laravel-socketio = { version = "0.1", features = ["mimalloc"] }
  ```

  ```rust
  #[cfg(feature = "mimalloc")]
  #[global_allocator]
  static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;
  ```

  `tikv-jemallocator` works the same way if you prefer jemalloc. This feature needs a C compiler
  and is not required — the crate defaults to the system allocator.
- `SOCKETIO_HANDSHAKE_HEADERS=common` (or `none`) drops unused handshake header copies for
  high-connection-count servers; the default `all` keeps the full handshake header map.
- `SOCKETIO_WS_WRITE_BUFFER_SIZE=4096` trims the per-connection WebSocket write buffer from the
  default 8 KiB toward the observed ~4 KiB working set for small/medium frames.
- Long-polling connections benefit most from `http-compression`; WebSocket frames are not
  compressed, so put TLS/WebSocket traffic behind a proxy only when its own compression policy is
  compatible with the above.

## Redis Streams cluster adapter

`RedisStreamAdapter` turns several server nodes into one Socket.IO cluster using **Redis Streams only**:

```rust
let adapter = RedisStreamAdapter::connect(
    "redis://127.0.0.1:6379/0",
    RedisStreamOptions { stream_name: "socket.io".into(), ..Default::default() },
).await?;
let io = Server::builder().adapter(adapter).build().await;
```

Every node runs the same binary; nodes sharing the same stream name form one cluster. See [docs/redis-streams-adapter.md](docs/redis-streams-adapter.md) for the design, the Redis key layout and the limitations.

`RedisStreamOptions` defaults:

| Option | Default | Meaning |
| --- | --- | --- |
| `stream_name` | `socket.io` | cluster log stream (base name; `-0…N-1` suffixes when `stream_count > 1`) |
| `stream_count` | `1` | number of streams; namespaces are sharded by FNV-1a hash of the namespace name (`1` keeps `stream_name` unchanged) |
| `only_plaintext` | `false` | skip `a*` attachment fields; broadcasts carrying binary attachments fail with `Error::Adapter` |
| `max_len` | `10000` | approximate max entries (`XADD MAXLEN ~`) |
| `read_count` | `100` | entries per `XREAD` |
| `block_ms` | `2000` | `XREAD BLOCK` duration |
| `session_key_prefix` | `sio:session:` | recovery session key prefix |
| `node_ttl` | `10s` | a node without heartbeat for this long is considered gone |
| `heartbeat_interval` | `3s` | node heartbeat period |
| `request_timeout` | `5s` | default `fetchSockets` / `serverSideEmit` timeout |

Reply-stream TTL is configurable separately through
`RedisStreamAdapter::connect_with_reply_stream_ttl(url, options, ttl)` (default `60s` in `connect`;
`Duration::ZERO` disables expiry). Every reply refreshes the TTL of `{stream}:replies:{node_id}`,
and `close()` deletes the stream eagerly.

Redis 5.0+ is supported (no `GETDEL`, no exclusive `XRANGE` ranges).

**Resilience.** `connect` performs no network I/O and returns `Ok` for a syntactically valid URL
even while Redis is unreachable; invalid URLs/options still fail fast. The heartbeat, stream
consumer and reply consumer loops retry with capped exponential backoff (100 ms → 5 s, ±25%
jitter) until Redis returns, while foreground cluster operations (broadcasts, `fetchSockets`,
`serverSideEmit`, session persist/restore) return an error promptly. `redis_errors` counts failed
Redis interactions and `redis_reconnects` counts successful recoveries (both exposed in
`Server::metrics()` and Prometheus output). Local traffic on each node keeps working during a Redis
outage; reconnect restores cluster broadcast, broadcast acks, `fetchSockets` and connection state
recovery. `Adapter::close` bounds its Redis cleanup with a timeout so shutdown never hangs on an
unreachable Redis. Redis timeouts are split by operation: ordinary commands (XADD/GET/SET/EVAL/
ZREM) use a 2 s response timeout, recovery `XRANGE` scans use 5 s, and the blocking `XREAD`
connections use `block_ms + 5 s`, so a stalled command fails fast without breaking long blocking
reads. `tests/e2e/chaos.mjs` exercises start-without-Redis, Redis recovery, Redis kill under live
traffic and restart with a two-node cluster.

## Notes and limitations

- **Binary placeholders** are resolved for top-level event / ack arguments only: pass binary data as a direct argument (`Arg::Binary`), not nested inside a JSON object.
- `Ack::send` takes a single `impl IntoArgs`; for several acknowledgement values pass `Vec<Arg>`, a tuple or an array.
- `IntoArgs` does not accept `Vec<Value>`; map it to `Vec<Arg>` first.
- Socket.IO's official client resolves `socket.emitWithAck(...)` with the first ack argument when the server sends one argument, and with an array when it sends several — this is client-side behaviour, not a server difference.
- `handshake.address` is filled from axum's `ConnectInfo<SocketAddr>` when the router is served with `into_make_service_with_connect_info`, falling back to `X-Forwarded-For`.
- `volatile` uses the transport writability heuristic of the official server (WebSocket attached or a polling GET waiting). For WebSocket sockets the heuristic is also bounded by a per-socket outgoing-frame backlog (128 frames): a client that cannot keep up is treated as non-writable and skipped by `volatile` broadcasts instead of growing an unbounded queue.

### Performance notes

- **Encode once, fan out shared bytes.** A broadcast packet is encoded a single time into a `Utf8Bytes` frame (recovery offset included at encode time) plus shared `Bytes` attachments, and handed to every recipient socket. `emit` / `Ack::send` encode events and acks straight from `Arg` values without building an intermediate `serde_json::Value` tree. Frame and all attachments are queued in one session lock, so a polling `GET` receives the text packet and its binary frames in the same payload (never split across polls). Binary attachments sent to polling clients are base64-encoded once per broadcast (`EncodedPacket` caches the `b…` entries) and reused for every polling recipient; WebSocket fan-out never computes that base64. Adapters broadcast pre-encoded frames directly (`Adapter::broadcast_event` / `local_broadcast_encoded`), and `LocalAdapter` history stores the already-stamped frame plus a shared `Arc<BroadcastFlags>` (the frame is encoded with the recovery offset directly, never copied or re-encoded for history), so live delivery and recovery replays share the same `Utf8Bytes`/`Bytes` buffers; restore builds the missed `EncodedPacket` list directly from those shared handles under the history lock (no intermediate row vector) and matches recovered rooms against the small restored room slice without building a temporary set.
- **Batched WebSocket writes.** The active WebSocket sender is published in a `OnceLock` when the transport is attached/upgraded (after any polling backlog is drained into it), so outbound text, encoded frames and batched attachments push straight into the writer queue without taking the Engine.IO session state mutex; session close flushes the close frame and closes the sender so racing sends are rejected. Both WebSocket senders share a mutex-protected queue state holding the frame `VecDeque`, the writer `waiting` flag (plain bool under the queue lock, no per-frame atomic swap) and the backlog counter inside the same `Arc` (one allocation/clone less per sender); each writer task drains up to 64 queued frames and a configurable logical byte budget (`ws_write_batch_bytes`, default 64 KiB; an oversized frame still ships alone) per batch into a reused buffer, `feed`s them to the sink and `flush`es once; the per-connection write buffer is configurable (`ws_write_buffer_size`, default 8 KiB) with tungstenite's max write buffer sized to the outbound queue limit for bounded backpressure. Inbound WebSocket text and binary frames are dispatched from borrowed frames without copying into an intermediate `EnginePacket`. Payload-less `Ping`/`Pong` WebSocket frames are static strings (no allocation), and packets are encoded before acquiring the session lock. A pre-encoded frame plus all of its binary attachments is enqueued under one queue lock with one wakeup (`push_encoded`), and upgrade/close flushes enqueue the whole pending session queue in one batch (`push_packets`, draining the queue in place instead of collecting a temporary `Vec`). Senders only notify the writer when it is parked waiting on an empty queue (a `waiting` flag checked under the queue lock), so pushes arriving while a batch is being written skip the notify atomic operation; the upgrade probe reply is a static `3probe` frame.
- **Shared ping driver, allocation-free scheduling.** Instead of one task and timer per connection, a single shared task keeps all Engine.IO sessions in a `BinaryHeap` deadline queue keyed by numeric session slots (no per-ping strings), handling ping sending, pong validation and ping timeouts in O(log N) per session.
- **Per-socket ordered inbound queue with a reusable worker.** Client events are queued on the socket and dispatched in order by one drain worker: the worker stays alive across bursts (waiting on a `Notify` with a 10 s idle timeout) instead of spawning a task per event, and `close_event_loop` wakes it immediately so it exits and drops queued events. On wakeup (or after finishing a batch) the worker swaps the entire shared queue into a worker-local `VecDeque`, so every event in a burst is dispatched without re-acquiring the queue mutex; events arriving during the batch stay in the shared queue for the next swap, preserving FIFO order, and a `closed` atomic flag lets the worker discard a remaining local batch immediately on disconnect without locking. Enqueue only calls `notify_one` while the worker is parked (`waiting` flag set under the inbound queue lock), so events pushed back-to-back while the worker is dispatching or draining skip the notify atomic operation. Idle sockets still cost zero background tasks, and handler lists are copy-on-write `Arc<Vec<EventHandler>>` so dispatch allocates nothing when a socket and namespace have no listeners; an atomic socket `handler_count` skips the socket handler lock entirely when no socket-level listener exists.
- **Cheap fan-out and disconnects.** The namespace room index stores each member's `Socket` handle directly (`room → id → Socket`), so room-targeted broadcasts (`to(room)`, multi-room unions, presence checks) neither acquire the namespace `sockets` read lock nor perform a second id→socket hash lookup per member. Socket construction / middleware room joins (before the socket is connected) update only the socket's own room set; `add_socket` indexes all pre-connect and automatic own-id rooms once when the connection finishes, and connected `join`/`leave` maintain the room map directly. Room membership checks read the socket's room lock directly (single-room broadcasts skip the `seen` set); multi-room broadcasts reuse a thread-local `seen` scratch set keyed by socket pointer; fan-out reuses thread-local recipient buffers (`matching_sockets_into`) instead of allocating a `Vec` per broadcast; `volatile` broadcasts check writability and enqueue under one session lock acquisition (and skip cloning the shared frame when the transport is busy) while resolving the recipient engine once per socket; `Broadcast` carries the target `Namespace` handle directly, so `.local()` / `Server`/`Namespace` broadcasts neither clone the namespace name nor look it up, and the main `/` namespace is cached for adapter-local paths. Presence checks (`has_matching_socket`, e.g. for `ba` with no local target) neither allocate nor clone sockets; disconnect removes a socket only from the rooms it belongs to — O(rooms) instead of scanning every room in the namespace — and `socketsJoin` / `socketsLeave` take the room locks once without building temporary room vectors.
- **Fast internal tables and lightweight inbound frames.** Internal routing tables (namespace/socket/room/handler/ack maps, shard tables, local recovery sessions, Redis pending/replies/restore sets) use FNV-1a keyed with a per-process random seed (`FastHashMap` / `FastHashSet`) instead of SipHash, keeping lookups cheap while avoiding predictable collision attacks. The default namespace in parsed packets borrows a static `"/"` (`Cow::Borrowed`) instead of allocating a `String` per inbound event, and the fast `EVENT`/`ACK` parsers borrow non-root namespace names directly from the frame (no per-message namespace `String` allocation either); plain non-binary `EVENT` (`2…`) and plain `ACK` (`3…`) frames parse without locking the decoder mutex whenever no binary assembly is pending (a mirrored atomic `decoder_pending` is re-checked before dispatch, and binary headers/attachments keep it in sync; concurrent binary assembly falls back to the locked decoder), parsing `(event, Vec<Arg>)` / `(id, Vec<Arg>)` directly without an intermediate `Packet`/`Value` tree (the event name itself is deserialized straight into a string/number, not through `Value`), and `Arg` deserialization moves the parsed JSON value instead of deep-cloning it. Fast ACK packets complete the acknowledgement and fast EVENT packets enqueue on the socket while holding the client sockets map lock (no temporary `Socket` clone on either path). `Socket::on` / `Namespace::on` allocate a single one-element `Arc<Vec<EventHandler>>` for a new event instead of an empty `Arc` followed by a `Vec` allocation, and namespace listeners live in a shared `Arc` registry attached to each socket: dispatch reads it directly without upgrading the namespace `Weak`, and the registry's atomic listener count skips its lock entirely when a namespace has no `on` listeners (same for connection handlers and middlewares on connect). Packet frame encoders convert their already-valid UTF-8 buffers with an unchecked conversion instead of scanning the whole frame a second time. Client-event `Ack` handlers hold only a `Weak<SocketInner>` plus the ack id instead of a boxed closure and a cloned namespace.
- **Lower fixed per-connection costs.** `random_id` generates one UUIDv4 for every id length ≤ 16 into a stack buffer (the crate's ids are at most 16 bytes; longer ids use two UUIDs), so session/socket/pid/request/node ids avoid a second UUID and a `Vec` allocation; local-adapter broadcast offsets use a shared `AtomicU64` sequence (`<millis>-<seq>`) instead of UUID + base64 per broadcast. Engine handshakes are stored behind an immutable `Arc<Handshake>` with the empty JSON object as base auth, and namespace sockets reuse that same `Arc` whenever the CONNECT auth matches the base (the common unauthenticated / empty-auth case), so headers and query parameters are not cloned per socket; only a custom auth payload clones the base once. CONNECT packets for an existing namespace without middlewares (and without recovery credentials) complete inline on the transport task with no per-connection task spawn, and the `CONNECT` response is encoded directly (`40{"sid":...}`) without a `Value` map/Packet; static namespaces use an empty pending guard (no atomics or `Arc` clone), root namespace lookups hit the cached `Namespace` before the registry lock, empty middleware / connection-handler lists skip their locks via atomic counts, and skip-middleware recovery avoids allocating a throwaway pending socket and duplicate handshake before the restore succeeds. Namespace socket insertion (`add_socket`) uses one `Entry` lookup per room member and avoids cloning a room key when joining an existing room; `add_socket`/`remove_socket` copy the socket's 1–2 room names into a reused thread-local snapshot buffer instead of allocating a `Vec` per connect/disconnect. The connect finalization path reuses the already-resolved Engine.IO session and namespace handles for the `CONNECT` frame, missed broadcasts and event-loop startup instead of upgrading weak pointers again. Each polling session caches its `ping_interval + ping_timeout` poll timeout instead of upgrading the server `Weak` on every `GET`. Polling/WebSocket requests with a plain `sid` borrow it straight from the query string (`Cow::Borrowed`, only percent-encoded sids allocate), and pre-connect `join`/`leave` calls plus duplicate room joins/leaves skip upgrading the namespace `Weak` and the namespace room lock; socket teardown resolves the namespace once instead of twice.
- **HTTP hot path allocation discipline.** Query parsing (`sid` borrowed from the request URI when not percent-encoded), CORS origin, handshake building (header names are no longer lower-cased), static error bodies, `"ok"` responses and preflight headers avoid per-request allocations; the Engine.IO `open` payload is built in a single allocation; polling payloads are dispatched without copying each message and encoded straight into a pre-sized buffer with direct base64 appends; namespace room matching uses borrowed ids.
- **Polling without per-GET channels.** A pending long-polling `GET` installs a lightweight waiter slot (`PollWaiter { seq, waker }`) and registers its task waker via `poll_fn`; `send`/`send_encoded` append packets to the session queue (shared by WebSocket upgrades and future polls) and wake the waiter directly, with no oneshot allocation per `GET`. Small queues are drained and encoded in place straight into one pre-sized polling payload string (the `VecDeque` buffer is reused; no intermediate `Vec<EnginePacket>` or per-packet temporary string); a single pre-encoded frame is returned as shared `Bytes` without copying, a single large cached binary packet shares its `Arc<str>` buffer, and large multi-packet payloads are streamed as a chunked response of shared packet buffers with static `\x1e` separators instead of building one giant joined string. Polling payloads are also flushed the same way on upgrade and graceful close; a cancelled or timed-out `GET` releases its waiter through a sequence-checked guard, so clients disconnecting mid-poll never wedge the session or lose queued packets. Upgrade probes wake the pending poll with a `noop` flag instead of sending through a channel.
- **Redis Streams.** New broadcast entries store the pre-encoded Engine.IO frame in a raw `f` field (attachments stay raw `a0`, `a1`… bytes, with static `a0`/`a1` field names) and keep only small routing metadata in `m`, in the order `op`, `u`, `[nsp]`, `[f]`, `a*`, `m`; consumers inspect raw fields as bytes (`parse_entries_filtered`) and keep `op`/`uid`/`nsp` as raw values so accepted entries do not convert routing fields to `String`s. Own broadcasts, own `se`/`sea` emits and unknown ops are dropped before converting `m`/`f`/attachments, and the remote broadcast hot path decodes only `flags` (`BroadcastMeta`) from `m` instead of a full `ClusterMessage`; recovery replay filters by `op=b` + namespace before materializing anything and also parses only broadcast flags for `f` entries. The consumer moves each entry id into `last_id` instead of cloning it per message. Legacy entries (structured packet in `m`, no `f`, arbitrary field order) are still consumed through a fallback path. Recovery `XRANGE` anchor checks avoid value allocations; heartbeats and live-node queries are single `EVAL` round trips; request/response consumers (`ba`, `f`, empty `ba`, `sea`, `d`) reply from detached tasks so the stream consumer never waits on a Redis round trip or on clients. Recovery `XRANGE` anchor checks avoid value allocations and match restored rooms directly against the room slice (no cloned room set); stream entries are applied synchronously on the consumer path (no async state machine per entry); the parsed entry vector reserves room for the entries in each XREAD reply up front; the node registry key and this node's reply stream key are formatted once at connect instead of on every heartbeat/discovery/reply read. `LocalAdapter` recovery sessions are pruned on a timer on the write path. See [docs/redis-streams-adapter.md](docs/redis-streams-adapter.md).
- **Round 21 — chunk aggregation, sharded gauges, shared ids and recovery-page sharing.** Long-polling streamed payloads aggregate small prefixes/separators/frames into ~16 KiB owned chunks while large frames stay zero-copy shared, and responses set an exact `Content-Length`; `pending_acks` / `pending_cluster_requests` use connection/request-owned 16-shard padded gauges; JSON capacity hints stop at depth 4 / 128 nodes; the shared ping driver compacts stale heap entries after connection churn; socket ids and room names share `Arc<str>` across the socket, namespace map and room index (default own-id room no longer duplicates the id string); `LocalAdapter::restore_session` scans history once; WebSocket upgrade flushes reuse `EncodedBinary`'s `Arc<str>` buffer without copying; and Redis Streams keeps a short-lived parsed first-page recovery cache (750 ms, bounded 128 entries / 8 MiB) that coalesces concurrent same-offset reconnects via sharded async locks and validates cache hits with an anchor probe + delta `XRANGE` pipeline, preserving per-session room filtering and atomic session claims. Round 21 verification is summarized below.
- **Round 23 — shared broadcast flags, inline event names and lock/cache contention trimming.** `Broadcast` stores an `Arc<BroadcastFlags>` (shared static default for plain `emit()`) and new `Adapter::broadcast_shared` / `broadcast_event_shared` default methods let Local and Redis adapters broadcast without cloning room/except lists; local recovery history shares the same `Arc` flags. Inbound event names use `CompactString` (inline up to 24 bytes) across JSON, deferred binary and MessagePack fast paths and queued events. With recovery disabled, `LocalAdapter` skips offset/frame encoding when no local socket matches and `RedisStreamAdapter` delivers locally before awaiting `XADD`; root namespace events/ACKs use `ArcSwapOption::load()` guards without Arc refcount traffic. Long-polling compression negotiates only payloads ≥ 1 KiB, appends `Vary` tokens as static headers, formats `Content-Length` on the stack and reuses thread-local gzip/deflate compressor states and output buffers. The Redis recovery `XRangeCache` is split into 16 lock shards (8 entries / 512 KiB each) with one hash per lookup/insert, and local history shares the namespace's `Arc<str>`. Round 23 verification is summarized below.
- **Round 22 — latch/batch/compression and prefetch.** WebSocket writer batches allocate lazily (`Vec::new()`), idle connections no longer reserve ~2.5 KiB; long-polling `GET` takes the session lock only to swap out the queue and counters, doing metric updates, payload draining and attachment/base64 precomputation outside the lock. `except` broadcasts build one socket-pointer exclusion set from the room index (no per-socket rooms locks) and filter room matches in O(1). Optional `http-compression` feature gzips/deflates polling bodies ≥ 1 KiB after `Accept-Encoding` negotiation (falling back to identity if not smaller, exact `Content-Length`, `Vary: Accept-Encoding`, runtime toggle). Root socket storage is `ArcSwapOption<SocketInner>` with `Arc<str>` namespace names (no double Arc / per-socket name copies); socket ids/nsp shared; Engine.IO `open` payload is one pre-sized allocation using a server-wide precomputed suffix; the JSON `CONNECT` frame writes simple sid/pid tokens directly. Redis Streams `redis_stream_lag` uses 32 lock-free padded slots with a rare overflow list; `XRangeCache` is bucketed by 64-bit FNV-1a hash with zero-allocation lookup; filtered batch vectors only pre-reserve for small batches; and each shard runs an ordered bounded prefetch pipeline (reader parses `XREAD` up to 2 batches ahead while one FIFO worker applies entries, preserving per-shard order). Optional `mimalloc` feature and deployment knobs are documented above.
- **Round 20 — zero-copy polling, batched WebSocket backpressure and allocation hygiene.** Long-polling GET responses return a single pre-encoded frame as shared `Bytes` (and a large cached binary entry by sharing its `Arc<str>` owner) and stream large multi-packet payloads as shared chunks; the JSON packet/event/ACK encoders pre-size buffers with recursive `Value` size hints (including binary-attachment headroom) to avoid repeated growth copies. WebSocket writer batches now respect a logical byte budget in addition to the 64-frame cap, with configurable read/write buffers (`ws_write_buffer_size`, `ws_write_batch_bytes`). Hot-path metrics use 16 cache-line-padded shards for counters and duration sums. Default-JSON inbound `BINARY_EVENT`/`BINARY_ACK` frames use a single-pass header parser with deferred top-level placeholder slots, skipping the intermediate `Value` tree and resolving attachments directly into `Arg::Binary` while preserving nested placeholder, duplicate-key and out-of-range semantics. Broadcast-with-ack shares one deadline timer across all recipients via `FuturesUnordered` while keeping responses and timeouts in target order. Redis Streams scripts use `redis::Script` (`EVALSHA` with `NOSCRIPT` fallback), entry ids and default broadcast payload strings are allocated only after filtering, and recovery offsets share `Arc<String>` instead of cloning ids per recipient. Root-only connections no longer allocate a non-root socket map (`ArcSwapOption` stays empty), and `on_any` / `on_any_outgoing` handler vectors allocate lazily on first registration. Round 20 verification is summarized below.
- **Round 11 — stream sharding, compact metadata, bounded queues, lock-free dispatch, MessagePack.** `RedisStreamOptions.stream_count` shards cluster traffic across `{stream}-0…N-1` streams selected by a cheap FNV-1a hash of the namespace (each shard gets its own `consume_stream` task; `stream_count = 1` keeps the original stream name), so a hot namespace no longer serializes unrelated namespaces through one stream. Broadcast metadata shrinks to `BroadcastMeta { flags }` serialized through `BroadcastWireRef`: default flags become `{}` (no duplicated `uid`/`op`/`nsp`, no `null`s or `false` fields), and `only_plaintext` omits attachment fields entirely (rejecting binary broadcasts explicitly). Parsed `WireFrame`s carry either UTF-8 text (`f`) or MessagePack bytes (`fb`). Handshakes can drop unused headers (`HandshakeHeaders::{All, Common, None}`, default `All`), cutting per-connection memory for high-connection-count servers. The namespace room index is split into up to 32 power-of-two shards (`RoomIndex`), removing a single global room lock from connect/disconnect/join/leave/fan-out. Both queues are bounded (`max_inbound_queue` / `max_outbound_queue`, default 1024) with counter-visible closing of flooding or slow connections instead of unbounded growth. Namespace event handlers are published through an `ArcSwap` snapshot (`NamespaceHandlerRegistry`), so dispatch is lock-free and handler registration clones only the small handler map. The optional `msgpack` feature swaps JSON for a `socket.io-msgpack-parser` v3-compatible MessagePack codec (native binary arguments in one binary packet, `b…` polling entries, `fb` Redis frames). `Server::metrics()` exposes relaxed-atomic counters and Prometheus text output for connections, sockets, events, broadcasts, cluster traffic, queue drops, upgrades and ack timeouts.

- **Round 12 — handshake admission, decoder hardening, real-client MessagePack e2e, CI.** `allow_request` rejects unwanted long-polling/WebSocket opening requests with HTTP 403 before a session or queue exists. The JSON and MessagePack decoders cap binary attachments at 1024, reject over-deep JSON, and pre-validate MessagePack container/string/binary headers against the remaining input before allocating, with malformed-input regression tests and randomized fuzz-smoke tests covering Engine.IO payloads, WebSocket text/binary frames and MessagePack packets. The MessagePack codec was verified end-to-end against the official `socket.io-msgpack-parser` v3 (polling, WebSocket, upgrade, namespaces, acks, binary `Buffer` and ArrayBuffer ext-type-0 arguments, broadcasts, recovery), which also uncovered and fixed notepack.io's `undefined`/ext-type-0 wire quirks. GitHub Actions CI runs the feature matrix, single-node and Redis cluster e2e (including `stream_count=2`), MessagePack e2e, release build, `cargo package` verification and warning-free rustdoc.

- **Round 13 — cluster resilience, Socket.IO parity, browser/fuzz/soak coverage.** `RedisStreamAdapter` connects lazily and retries heartbeat, stream and reply consumers with capped exponential backoff + jitter, exposing `redis_errors` / `redis_reconnects` counters while local traffic keeps working through Redis outages and cluster broadcasts/acks/fetch/recovery resume automatically. `on_any` / `on_any_outgoing` keep their listener lists in copy-on-write `Arc<Vec<_>>` with atomic counts, so sockets without catch-all listeners still dispatch without touching an extra lock; catch-all handlers run before specific listeners (and never for lifecycle events), and `on_any_outgoing` runs before direct `emit` / `emit_with_ack` frames are encoded. `all_sockets` reuses the existing cluster `fetchSockets` path. Coverage now includes Redis kill/restart chaos, Playwright Chromium browser e2e, sustained multi-node fan-out + slow-client backpressure soak, and five cargo-fuzz targets backed by stable-Rust deterministic parser regression tests.
- **Round 14 — long-lived connection and cluster reliability.** Redis Streams consumers now advance their `XREAD` cursor from the raw batch's last entry id even when every entry is filtered out (own broadcasts/unknown ops), eliminating repeated reads and stalled shards; connection-state recovery scans by the raw cursor instead of stopping on an empty filtered page, and treats omitted broadcast flags as the default (so default broadcasts replay correctly). Cluster request futures and `emit_with_ack`/`emit_packet_with_ack` clean their pending entries via RAII guards when cancelled by an outer timeout/`select!`, with configurable `max_pending_acks` backpressure. Per-socket `room_ops` serialization keeps the socket room set and namespace room index consistent across concurrent join/leave/disconnect. Queues gain logical byte limits (`max_inbound_bytes` / `max_outbound_bytes`, default 8 MiB) and the outbound queue exports `outbound_queue_bytes`; Redis commands, `XRANGE` recovery scans and blocking `XREAD` use independent timeouts (2 s / 5 s / `block_ms + 5 s`); new metrics expose pending ACKs/requests, stream lag, recovery counts and broadcast/handler latency summaries.

## Development

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo clippy --all-targets --features "redis-stream,msgpack,laravel" -- -D warnings
cargo check --all-targets
cargo check --all-targets --features redis-stream
cargo check --all-targets --features "redis-stream,msgpack"
cargo check --all-targets --features laravel
cargo test --features redis-stream          # unit tests + doctests + fuzz regression
cargo test --features "redis-stream,msgpack"
cargo build --features redis-stream --example chat_server
```

Parser fuzz / regression targets:

```bash
# Deterministic, stable-Rust regression driver (also run by `cargo test`):
cargo test --test fuzz_regression --features "redis-stream,msgpack"

# libFuzzer targets (requires nightly + cargo-fuzz):
cargo install cargo-fuzz
rustup toolchain install nightly
for target in packet_json engine_frames polling_payload msgpack_packet websocket_binary; do
  cargo +nightly fuzz run "$target"
done
```

End-to-end tests (Node 22, official `socket.io-client` v4, optional Playwright Chromium):

```bash
cd tests/e2e
npm install
npx playwright install chromium     # only needed for test:browser
npm test            # single node: 21 scenarios (raw polling incl. binary in one payload,
                    # polling, websocket, upgrade, namespaces, rooms, acks, binary,
                    # fetch/join/leave/disconnect, ping/pong, recovery, .local() recovery,
                    # string/direct cursor preservation, polling replay + over-budget fallback,
                    # per-socket event ordering, dynamic namespace reclamation)
npm run test:cluster # two nodes + real Redis server: 15 cross-node scenarios (including
                     # deterministic .local() recovery, string cursor preservation, reply-stream TTL/cleanup)
npm run test:chaos   # Redis down at startup, reconnect, Redis killed/restarted under traffic (5 scenarios)
npm run test:browser # real Chromium via Playwright: polling, WS, upgrade, binary, recovery (5 scenarios)
npm run test:soak    # sustained multi-node fan-out + slow-client queue overflow (tunable via SOAK_*)
npm run test:matrix  # idle / broadcast / rooms / binary / slow / Redis cluster / reconnect / recovery matrix
                     # (MATRIX_PROFILE=smoke|full; report in tests/e2e/.matrix-results.json)
npm run test:msgpack # msgpack parser with socket.io-msgpack-parser (build and copy chat_server
                     # to chat_server_msgpack; --features "redis-stream,msgpack")
```

CI (`.github/workflows/ci.yml`) runs on every push/PR: the feature matrix (`default`,
`redis-stream`, `redis-stream,msgpack`, `laravel`) `cargo check` + unit/integration/doc tests, an
MSRV 1.99 check, rustfmt/clippy (`-D warnings`) and `cargo-semver-checks` against `v0.1.1`, Node 22
single-node/cluster/sharded-stream/chaos/Playwright-browser/soak/matrix-smoke/MessagePack e2e
against a real Redis server, a cargo-fuzz smoke job, a release build with all features,
`cargo package` verification and `RUSTDOCFLAGS="-D warnings" cargo doc`. Pushing a `v*` tag runs
`.github/workflows/release.yml`: verify, create a GitHub release and publish to crates.io when the
`CARGO_REGISTRY_TOKEN` secret is configured (already-published versions are skipped).

Benchmark harness (zero extra dependencies; uses the same `chat_server` example and
`socket.io-client`):

```bash
cargo build --release --features redis-stream --example chat_server
node tests/e2e/bench.mjs    # WebSocket connect, ack RTT, inbound throughput, room fan-out,
                            # long-polling ack RTT; tune with BENCH_* env vars (see header)
```

It defaults to `target/release/examples/chat_server` when present (otherwise `target/debug`);
override the binary with `CHAT_SERVER`, and tune iterations, clients and rounds with
`BENCH_CONNECTS`, `BENCH_ITERS`, `BENCH_INBOUND`, `BENCH_CLIENTS`, `BENCH_ROUNDS`,
`BENCH_POLL_ITERS`.

Release benchmark sample (Windows desktop, local loopback, Node 22, release profile, default
`BENCH_*` values — absolute numbers are machine-dependent):

| Scenario | Result |
| --- | --- |
| WebSocket connect (50 sequential handshakes) | mean 1.73 ms, p99 2.33 ms |
| WS ack round trip (500 sequential) | mean 0.13 ms, p99 0.29 ms (~7.5k msg/s sequential) |
| Inbound events + direct replies (2000 pipelined) | ~38k events/s |
| Room fan-out, 20 clients × 50 rounds (includes one admin HTTP request per round) | mean 13.3 ms/round, ~1.5k deliveries/s |
| Long-polling ack round trip (100 sequential, two HTTP requests per ack) | mean 12.4 ms, p99 18.6 ms |

Release soak sample (`tests/e2e/soak.mjs`, same Windows desktop / local loopback, two
`chat_server` nodes sharing Redis Streams, 60 official `socket.io-client` WebSocket clients,
60 × 5 s, `MAX_OUTBOUND_QUEUE=64` on node 2 for the slow-client probe):

| Metric | Result |
| --- | --- |
| Broadcasts sent (paced by admin HTTP batches, 4 per 20 ms tick) | 532 (~106 broadcasts/s) |
| Expected / delivered fan-out | 31,920 / 31,920 (0 missing, 0 duplicates) |
| Delivery rate | ~6.4k deliveries/s |
| Broadcast-to-client latency | avg 16.75 ms, p50 18 ms, p95 19 ms, p99 24 ms, max 30 ms |
| Drain after last send | 59 ms |
| Slow polling client (never polls, queue limit 64) | dropped after 1100 queued broadcasts: `dropped_outbound` +1, socket closed, healthy client still receives events |

The soak loop is intentionally paced (one HTTP admin broadcast batch at a time), so its throughput
is limited by the test driver's request pacing rather than server capacity; use `SOAK_*` env vars to
change clients, duration, batch size, payload and slow-client message count.

Production benchmark matrix (`tests/e2e/matrix.mjs`, details and full result tables in
[`docs/benchmarks.md`](docs/benchmarks.md)): eight scenarios — idle connections, single-room
broadcast, many rooms, binary payloads (1 KiB/64 KiB/1 MiB), slow clients hitting
`MAX_OUTBOUND_BYTES`, Redis Streams clusters (2/4/8 nodes), simultaneous reconnect/recovery and
cross-node offline replay (normal + `.local()` alternation, order/completeness, room restore and
replay-budget overflow fallback) — with `MATRIX_PROFILE=smoke` (CI) and `full` (dedicated load
generator) presets, JSON output and server RSS/CPU sampling. Measured on the same Windows desktop
(v0.1.3, release, loopback):

| Matrix result | Value |
| --- | --- |
| Idle connections | 10,000 active, 143.4 KiB RSS/connection, 1,400.6 MiB total |
| Single-room broadcast | 10,000 clients × 5 rounds: 50,000/50,000 delivered, server fan-out avg 10.32 ms, delivery p99 1.07 s (single Node client generator bottleneck) |
| Many rooms | 1,000 rooms × 10 clients × 2 rounds: 20,000/20,000 delivered, 0 cross-talk, server per-room fan-out avg 0.008 ms |
| Binary payloads | 100 clients × 5 rounds: 1 MiB payloads at 703 MiB/s client-observed, 0 bad payloads |
| Slow clients | 900 healthy + 90 slow, 500 × 1 KiB: 450,000/450,000 healthy deliveries, 90/90 slow sockets dropped, 0 healthy loss |
| Redis Streams cluster | 2/4/8 nodes × 200 clients/node × 5 rounds: 2,000/4,000/8,000 delivered, 0 missing, Redis errors 0, max lag 6 ms |
| Reconnect storm | 10,000 simultaneous drops: 10,000/10,000 recovered, 0 missed packets, 47.1 s including close requests and reconnect delay |

At 10k clients the synchronous server fan-out loop takes ~10.3 ms per broadcast (~1 µs per target).
The proposed chunked `yield_now` optimization is not enabled: the measured client-side
bottleneck dominates, and yielding mid-broadcast can interleave concurrent broadcasts and break
consistent per-socket ordering without an additional ordered dispatcher. See
[`docs/benchmarks.md`](docs/benchmarks.md) for the evaluation and the unrun `full`-profile matrix
(50k/100k idle, 10k rooms × 10 sockets) that needs a dedicated load generator.

Round 16 macOS ARM64 measurements (release unless noted) are also recorded in
[`docs/benchmarks.md`](docs/benchmarks.md): the default 8 KiB WebSocket read buffer reduces idle
connection RSS from 145.2 MiB to 27.8 MiB at 1,000 connections (-80.9%) and from 692.1 / 574.8 MiB
to 206.7 / 172.3 MiB at 10,000 connections (~-70%) across two runs, with no measurable binary
round-trip regression (1 KiB/64 KiB/960 KiB). The new `recovery` matrix scenario verifies 1,000
clients disconnected while 100 alternating normal/`.local()` broadcasts are sent, reconnecting to
the other Redis node with zero missing/duplicate offline messages, restored rooms and exact
`recovery_success` / `recovery_missed_packets` deltas; the replay-budget overflow subcase falls
back to normal reconnects without partial replay.

Round 17 (`v0.1.5`) release measurements are in [`docs/benchmarks.md`](docs/benchmarks.md): the
LocalAdapter newest-128 offset probe cuts typical short-reconnect restore latency from 14.24 µs to
0.35 µs (0 missed) and from 14.31 µs to 0.69 µs (10 missed) at 10,000 history entries, while
per-missed-packet shared offset metadata keeps long replays within tens of microseconds. Both
`tests/e2e/run.mjs` (21 scenarios) and `tests/e2e/cluster.mjs` (15 scenarios) cover string/no-arg
cursor preservation, deterministic manual reconnect, 10-message polling replay, 1,025-message
over-budget fallback with zero `dropped_outbound`/false `recovery_success`, and reply-stream TTL
and graceful-shutdown cleanup.

Round 18 (`v0.1.6`) is a hot-path optimization pass: LocalAdapter recovery now uses an O(1)
offset index with exact-capacity replay collection, generation-guarded claims and move-out of
uniquely-owned sessions; Redis recovery pipelines its session read with the first `XRANGE` page,
skips the anchor row and derives its bounded scan from history `max_len`; MessagePack encoding
and recovery offset splicing write wire bytes directly without `rmpv` in production; and
`outbound_queue_bytes` is sharded across 16 cache lines, root namespace lookups are lock-free on
the client, single-cursor broadcasts allocate no map, and inbound plain events reuse their frame
length for byte accounting. Verification: all feature combinations, clippy, rustdoc and
cargo-semver-checks pass; `tests/e2e/run.mjs` 21/21, `cluster.mjs` 15/15 (one and two streams),
`msgpack.mjs` 6/6, `chaos.mjs` 5/5 and `soak.mjs` pass. Details are in
[`CHANGELOG.md`](CHANGELOG.md) and [`docs/redis-streams-adapter.md`](docs/redis-streams-adapter.md).

Round 19 (`v0.1.7`) focuses on MessagePack and allocation-heavy paths: MessagePack EVENT/ACK
frames now take a single-pass direct decoder that borrows namespaces and returns zero-copy
`Bytes` slices for top-level binaries (with nested placeholder, undefined, duplicate-key and
validation rules preserved), while default JSON binary events reuse wire byte counts instead of
re-walking parsed values. Broadcast-with-ack encodes the payload once per broadcast and only
stamps the per-target ack id; direct emits and `.local()` broadcasts append recovery cursors at
encode time (shared-cursor targets encode once); encoded text frames share attachments through
`Arc<[Bytes]>`; the client reads non-root namespaces from a lock-free copy-on-write `ArcSwap`
snapshot; MessagePack encoders reserve from top-level payload sizes and avoid an extra range
`Vec`; and Redis attachment parsing collects directly into `Bytes`. Verification: all feature
combinations (all-features 96 + 3 fuzz regression), clippy, rustdoc and cargo-semver-checks pass;
`tests/e2e/run.mjs` 21/21, `cluster.mjs` 15/15, `msgpack.mjs` 6/6, `chaos.mjs` 5/5 and
`soak.mjs` pass. Details are in [`CHANGELOG.md`](CHANGELOG.md).

Round 25 (`v0.1.13`) is a test-hardening and blind-spot round: it adds recovery reconnect and
replay-budget fallback tests, recovery-cursor delivery tests for shared/distinct/missing cursors,
HTTP routing/CORS/payload-limit/compression edge cases, Engine.IO upgrade-probe/retry/duplicate and
graceful WebSocket flush tests, direct Redis Streams `handle_stream_entry` offset/filter tests,
canonical room-index recreation and own-room protection tests, `Broadcast` builder/local-operation
tests, and generated differential + malformed-frame coverage for the plain fast parsers.
Verification: feature matrix (default 123, http-compression 128, msgpack 106, redis-stream 146,
combined 132, plus 3 fuzz regression tests), clippy `-D warnings` (default and
`redis-stream,msgpack,http-compression,laravel`), rustdoc (`-D warnings`) and `cargo package` pass.

Round 24 (`v0.1.12`) focuses on single-pass lazy encoding, borrowed cursors and allocation
sharing: recovery-off local broadcasts collect targets once and only encode when a recipient
exists, recovery cursors are borrowed through `arc_swap::Guard` on emit/delivery paths, Redis
Streams skips entry-id `Arc` allocations when recovery is off, event/ACK frames write JSON strings
directly with a `serde_json` escaping fallback, `EngineSession::send` encodes only for the active
WebSocket transport while `WsSender::push_packets` builds frames before taking the queue lock, and
connected `join_many` / pre-connect `add_socket` share one canonical `Arc<str>` room name per room.
The optional Laravel integration is updated to `laravel-rust` 0.5 and remains source-compatible.
Verification: feature matrix (default 101, http-compression 105, msgpack 95, redis-stream 122,
combined 120, plus 3 fuzz regression tests), clippy `-D warnings` (all targets with
`redis-stream,msgpack,http-compression,laravel`), rustdoc and `cargo package` pass; e2e suites pass
(`run.mjs` 21/21, `cluster.mjs` 16/16, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed).
Local Windows GNU caveats are recorded in [`CHANGELOG.md`](CHANGELOG.md).

Round 23 (`v0.1.11`) focuses on broadcast/allocation and lock-contention cleanup: shared `Arc`
broadcast flags with no-clone adapter paths, inline `CompactString` inbound event names, empty-target
local broadcast short-circuiting, root-socket `load()` guards without Arc refcount traffic,
local-first Redis Streams fan-out before `XADD` when recovery is off, long-polling compression
negotiation only for ≥ 1 KiB payloads with static `Vary` appends, stack `Content-Length`
formatting and reusable thread-local gzip/deflate compressor state, plus a 16-shard `XRangeCache`
and shared `Arc<str>` local history namespaces. Verification: feature matrix (default 97,
http-compression 101, msgpack 92, redis-stream 118, combined 117, plus 3 fuzz regression tests),
clippy `-D warnings` (all targets with `redis-stream,msgpack,http-compression,laravel`), rustdoc
and `cargo package` pass; e2e suites pass (`run.mjs` 21/21, `cluster.mjs` 16/16,
`msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed). Local Windows GNU caveats are recorded
in [`CHANGELOG.md`](CHANGELOG.md).

Round 22 (`v0.1.10`) focuses on lock hold time, allocation and clustered consumption: lazy WebSocket
writer batches, polling queue drains and base64 precomputation outside the session lock, an
`except` exclusion set built from the room index, `ArcSwapOption<SocketInner>` root storage with
shared `Arc<str>` namespace names, single-allocation Engine.IO `open` payloads and fast JSON
`CONNECT` token writing, optional gzip/deflate long-polling compression (`http-compression`
feature), 32 lock-free lag slots plus bucketed zero-allocation `XRangeCache` lookups, and an
ordered two-batch Redis Streams prefetch pipeline with a bounded FIFO worker. Verification:
feature matrix (default 95, http-compression 97, msgpack 90, redis-stream 115, combined 112, plus
3 fuzz regression tests), clippy `-D warnings` (all targets with
`redis-stream,msgpack,http-compression,laravel`), rustdoc and `cargo package` pass; e2e suites pass
(`run.mjs` 21/21, `cluster.mjs` 16/16, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed).
Local Windows GNU caveats are recorded in [`CHANGELOG.md`](CHANGELOG.md).

Round 21 (`v0.1.9`) focuses on reconnect-storm and allocation hygiene: long-polling chunk
aggregation with `Content-Length`, sharded pending gauges, bounded JSON size hints, ping heap
compaction, `Arc<str>` socket-id/room sharing, single-pass local recovery restore, zero-copy
WebSocket binary upgrade flush, and a bounded shared Redis `XRANGE` recovery page cache with
in-flight coalescing and anchor/delta validation. Verification: feature matrix (default 93,
msgpack 88, redis-stream 113, laravel 113, all-features 108, each plus 3 fuzz regression tests),
clippy `-D warnings`, rustdoc, cargo-semver-checks (208 checks: 208 pass, 71 skip), package and
e2e suites pass (`run.mjs` 21/21, `cluster.mjs` 16/16 including simultaneous same-offset
reconnects, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed; see
[`CHANGELOG.md`](CHANGELOG.md)).

Round 20 (`v0.1.8`) is a second transport/allocation pass: long-polling GET returns shared
`Bytes` for single pre-encoded frames and streams large multi-packet payloads as chunks;
WebSocket writer batches have a byte budget alongside configurable write buffers; JSON encoders
pre-size from `Value` hints; hot-path metrics are sharded across 16 cache lines; default JSON
binary events/ACKs parse through a deferred-placeholder fast path; broadcast ACKs share one
timer; Redis Streams uses `EVALSHA` scripts with deferred entry-id/payload allocations and
shared recovery offsets; and per-connection memory avoids the non-root socket map and lazy
catch-all handler vectors. Verification: all feature combinations, clippy `-D warnings`, rustdoc,
cargo-semver-checks (208 checks, 71 skip) and package validation pass; `tests/e2e/run.mjs`
21/21, `cluster.mjs` 15/15, `msgpack.mjs` 6/6, `chaos.mjs` 5/5 and `soak.mjs` pass. Details are
in [`CHANGELOG.md`](CHANGELOG.md).

The e2e scripts spawn `target/debug/examples/chat_server.exe` (override with `CHAT_SERVER`).
`cluster.mjs`, `chaos.mjs`, `soak.mjs` and `matrix.mjs` (cluster scenario) also spawn a local
`redis-server` (override the binary with `REDIS_SERVER`, ports with `REDIS_PORT` / `CHAOS_*` /
`SOAK_*` / `MATRIX_PORT_BASE`; see each script header).
`browser.mjs` requires Playwright Chromium (`npx playwright install chromium`).

Project layout:

```text
src/
  engine.rs        Engine.IO v4 packets, payload codecs, EngineSession (polling/WS/upgrade), shared ping driver
  packet.rs        Socket.IO v5 packet codec, binary attachment reassembly
  client.rs        per-Engine.IO-connection Socket.IO multiplexer, namespace CONNECT handling, recovery
  socket.rs        Socket (events, ack, rooms, data, broadcast helpers)
  namespace.rs     Namespace (handlers, middlewares, socket registry, room index)
  broadcast.rs     Broadcast builder (to/in/except/local/volatile/timeout + emit/fetch/join/leave/disconnect)
  server.rs        Server, ServerBuilder, ServerOptions, local fan-out
  http.rs          handle_http: preflight, polling GET/POST, WebSocket upgrade
  adapter/         Adapter trait, BroadcastFlags, LocalAdapter, RedisStreamAdapter
  laravel.rs       SocketIoServiceProvider, SocketIo, SocketIoConfig (feature = "laravel")
examples/chat_server.rs   reference server used by the e2e suites
tests/e2e/                Node end-to-end tests (run.mjs, cluster.mjs, msgpack.mjs, chaos.mjs,
                          browser.mjs, soak.mjs, matrix.mjs) and bench.mjs
tests/fuzz_regression.rs  stable-Rust deterministic parser regression driver
fuzz/                     cargo-fuzz targets (packet JSON, Engine.IO frames, polling payloads,
                          MessagePack packets, WebSocket binary frames)
docs/                     design notes and benchmark results (benchmarks.md)
CHANGELOG.md              release history
SECURITY.md               vulnerability reporting policy
```