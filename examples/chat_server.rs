//! Example Socket.IO server used by the end-to-end tests and as a usage reference.
//!
//! Run standalone (in-process adapter):
//!
//! ```text
//! PORT=3000 cargo run --example chat_server
//! ```
//!
//! Or as a cluster node backed by Redis Streams:
//!
//! ```text
//! PORT=3000 REDIS_URL=redis://127.0.0.1:6379/0 cargo run --features redis-stream --example chat_server
//! ```
//!
//! The same binary can be started several times with different `PORT`s; nodes that share
//! `REDIS_URL` and `STREAM` form one Socket.IO cluster.

use std::time::Duration;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL_ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::routing::{any, get, post};
use axum::{Json, Router};
use bytes::Bytes;
use laravel_socketio::prelude::*;
use serde_json::{Value, json};

async fn endpoint(
    State(io): State<Server>,
    request: axum::extract::Request,
) -> axum::response::Response {
    io.handle_http(request).await
}

fn arg_str(args: &[Arg], index: usize) -> Option<String> {
    match args.get(index) {
        Some(Arg::Json(Value::String(text))) => Some(text.clone()),
        Some(Arg::Json(other)) if !other.is_null() => Some(other.to_string()),
        _ => None,
    }
}

fn arg_value(args: &[Arg], index: usize) -> Value {
    match args.get(index) {
        Some(Arg::Json(value)) => value.clone(),
        Some(Arg::Binary(bytes)) => json!({ "binary": bytes.len() }),
        None => Value::Null,
    }
}

/// Register namespaces, middlewares and event handlers.
pub fn register(io: &Server) {
    // ---- main namespace "/" -------------------------------------------------------------
    io.use_middleware(|socket: Socket| async move {
        let token = socket.handshake().auth.get("token").and_then(Value::as_str);
        if token == Some("reject") {
            Err(ConnectError::with_data(
                "unauthorized",
                json!({ "reason": "bad token" }),
            ))
        } else {
            Ok(())
        }
    });

    io.on_connection(|socket: Socket| async move {
        let _ = socket
            .emit("welcome", (socket.id().to_owned(), socket.nsp().to_owned()))
            .await;

        socket.on(
            "whoami",
            |socket: Socket, _args: Vec<Arg>, ack: Option<Ack>| async move {
                if let Some(ack) = ack {
                    let mut rooms: Vec<String> = socket.rooms().into_iter().collect();
                    rooms.sort();
                    ack.send(json!({
                        "id": socket.id(),
                        "nsp": socket.nsp(),
                        "rooms": rooms,
                        "auth": socket.handshake().auth,
                        "query": socket.handshake().query,
                        "address": socket.handshake().address,
                        "url": socket.handshake().url,
                        "xTest": socket.handshake().header("x-test"),
                        "recovered": socket.recovered(),
                        "pid": socket.pid(),
                        "data": socket.data(),
                    }));
                }
            },
        );

        socket.on(
            "join",
            |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
                for index in 0..args.len() {
                    if let Some(room) = arg_str(&args, index) {
                        socket.join(room);
                    }
                }
                if let Some(ack) = ack {
                    ack.send("joined");
                }
            },
        );

        socket.on(
            "leave",
            |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
                if let Some(room) = arg_str(&args, 0) {
                    socket.leave(&room);
                }
                if let Some(ack) = ack {
                    ack.send("left");
                }
            },
        );

        socket.on(
            "set-data",
            |socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
                socket.set_data(arg_value(&args, 0));
                if let Some(ack) = ack {
                    ack.send(socket.data());
                }
            },
        );

        // socket.to(room).emit("room-message", ...payload)
        socket.on(
            "room",
            |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
                let Some(room) = arg_str(&args, 0) else {
                    return;
                };
                let payload: Vec<Arg> = args.iter().skip(1).cloned().collect();
                let _ = socket.to(room).emit("room-message", payload).await;
            },
        );

        // socket.broadcast.emit("broadcast", ...payload) — everyone except the sender.
        socket.on(
            "broadcast-except-me",
            |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
                let _ = socket.broadcast().emit("broadcast", args).await;
            },
        );

        // socket.emit("direct", ...payload)
        socket.on(
            "to-me",
            |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
                let _ = socket.emit("direct", args).await;
            },
        );

        // Client → server → client acknowledgement.
        socket.on(
            "ack-me",
            |_socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
                if let Some(ack) = ack {
                    ack.send(vec![
                        Arg::from(json!({ "pong": arg_value(&args, 0) })),
                        Arg::from("extra"),
                    ]);
                }
            },
        );

        // Binary round trip: replies with the attachment reversed plus its length.
        socket.on(
            "binary",
            |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
                let mut parts: Vec<Arg> = Vec::new();
                for arg in &args {
                    if let Arg::Binary(bytes) = arg {
                        let mut reversed = bytes.to_vec();
                        reversed.reverse();
                        parts.push(Arg::Binary(Bytes::from(reversed)));
                    } else {
                        parts.push(arg.clone());
                    }
                }
                parts.push(Arg::Json(json!(args.len())));
                let _ = socket.emit("binary-back", parts).await;
            },
        );
    });

    // ---- "/admin" namespace -------------------------------------------------------------
    let admin = io.of("/admin");
    admin.on_connection(|socket: Socket| async move {
        let _ = socket.emit("admin-welcome", "hello admin").await;
        socket.on(
            "admin-echo",
            |_socket: Socket, args: Vec<Arg>, ack: Option<Ack>| async move {
                if let Some(ack) = ack {
                    let mut reply = vec![Arg::from("admin-echo")];
                    reply.extend(args);
                    ack.send(reply);
                }
            },
        );
    });

    // ---- dynamic namespaces: /dynamic-<id> ------------------------------------------------
    if let Ok(dynamic) = io.of_regex(r"^/dynamic-\d+$") {
        dynamic.on_connection(|socket: Socket| async move {
            let _ = socket
                .emit("dynamic-welcome", socket.nsp().to_owned())
                .await;
        });
    }

    // ---- serverSideEmit listeners ---------------------------------------------------------
    io.on_server_event("cluster-ping", |event: ServerEvent| async move {
        if let Some(ack) = event.ack {
            let node = laravel_socketio::util::random_id(4);
            ack.send(json!({ "node": node, "echo": event.args.first().map(arg_display) }));
        }
    });
    io.on_server_event("cluster-broadcast", |event: ServerEvent| async move {
        tracing::debug!("cluster-broadcast received: {:?}", event.args);
    });
}

fn arg_display(arg: &Arg) -> Value {
    match arg {
        Arg::Json(value) => value.clone(),
        Arg::Binary(bytes) => json!({ "binary": bytes.len() }),
    }
}

// ---- HTTP admin endpoints (used by the e2e test driver) ------------------------------------

/// `POST /admin/broadcast` — `{ "event": "...", "args": [...], "room": "...", "except": [...],
/// "ack": bool, "timeout_ms": 2000 }`
async fn admin_broadcast(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let event = body["event"].as_str().unwrap_or("admin-event").to_owned();
    let args: Vec<Arg> = body["args"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|value| {
            // `{"$sio_binary": "<base64>"}` lets the tests broadcast binary attachments.
            if let Some(encoded) = value.get("$sio_binary").and_then(Value::as_str) {
                use base64::Engine as _;
                if let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) {
                    return Arg::Binary(Bytes::from(bytes));
                }
            }
            Arg::from(value)
        })
        .collect();
    let mut broadcast = io.broadcast();
    if let Some(room) = body["room"].as_str() {
        broadcast = broadcast.to(room.to_owned());
    }
    if let Some(except) = body["except"].as_array() {
        let rooms: Vec<String> = except
            .iter()
            .filter_map(|value| value.as_str().map(str::to_owned))
            .collect();
        broadcast = broadcast.except(rooms);
    }
    if body["local"].as_bool().unwrap_or(false) {
        broadcast = broadcast.local();
    }
    if let Some(timeout) = body["timeout_ms"].as_u64() {
        broadcast = broadcast.timeout(Duration::from_millis(timeout));
    }
    let result = if body["ack"].as_bool().unwrap_or(false) {
        broadcast.emit_with_ack(&event, args).await
    } else {
        broadcast.emit(&event, args).await.map(|_| Vec::new())
    };
    match result {
        Ok(acks) => Json(json!({ "ok": true, "acks": acks })),
        Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
    }
}

/// `POST /admin/fetch` — `{ "room": "...", "local": bool }` → `{ "ok": true, "sockets": [...] }`
async fn admin_fetch(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let mut broadcast = io.broadcast();
    if let Some(room) = body["room"].as_str() {
        broadcast = broadcast.to(room.to_owned());
    }
    if body["local"].as_bool().unwrap_or(false) {
        broadcast = broadcast.local();
    }
    match broadcast.fetch_sockets().await {
        Ok(sockets) => Json(json!({ "ok": true, "sockets": sockets })),
        Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
    }
}

/// `POST /admin/sockets-join` — `{ "room": "...", "rooms_to_join": ["..."], "local": bool }`
async fn admin_sockets_join(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let rooms: Vec<String> = body["rooms_to_join"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|value| value.as_str().map(str::to_owned))
        .collect();
    let mut broadcast = io.broadcast();
    if let Some(room) = body["room"].as_str() {
        broadcast = broadcast.to(room.to_owned());
    }
    if body["local"].as_bool().unwrap_or(false) {
        broadcast = broadcast.local();
    }
    match broadcast.sockets_join(rooms).await {
        Ok(()) => Json(json!({ "ok": true })),
        Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
    }
}

/// `POST /admin/sockets-leave` — `{ "room": "...", "rooms_to_leave": ["..."], "local": bool }`
async fn admin_sockets_leave(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let rooms: Vec<String> = body["rooms_to_leave"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .filter_map(|value| value.as_str().map(str::to_owned))
        .collect();
    let mut broadcast = io.broadcast();
    if let Some(room) = body["room"].as_str() {
        broadcast = broadcast.to(room.to_owned());
    }
    if body["local"].as_bool().unwrap_or(false) {
        broadcast = broadcast.local();
    }
    match broadcast.sockets_leave(rooms).await {
        Ok(()) => Json(json!({ "ok": true })),
        Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
    }
}

/// `POST /admin/disconnect` — `{ "room": "...", "close": bool, "local": bool }`
async fn admin_disconnect(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let close = body["close"].as_bool().unwrap_or(false);
    let mut broadcast = io.broadcast();
    if let Some(room) = body["room"].as_str() {
        broadcast = broadcast.to(room.to_owned());
    }
    if body["local"].as_bool().unwrap_or(false) {
        broadcast = broadcast.local();
    }
    match broadcast.disconnect_sockets(close).await {
        Ok(()) => Json(json!({ "ok": true })),
        Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
    }
}

/// `POST /admin/engine-close` — `{ "sid": "..." }` closes the low-level Engine.IO session
/// as if the transport had dropped (used to test connection state recovery).
async fn admin_engine_close(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let sid = body["sid"].as_str().unwrap_or("");
    let closed = io.close_engine_session(sid, "transport close");
    Json(json!({ "ok": closed, "node": io.node_id() }))
}

/// `GET /admin/metrics` — process-local runtime counters (also used by chaos/soak tests).
async fn admin_metrics(State(io): State<Server>) -> Json<Value> {
    let metrics = io.metrics();
    Json(json!({
        "ok": true,
        "metrics": {
            "connections_total": metrics.connections_total,
            "connections_active": metrics.connections_active,
            "sockets_total": metrics.sockets_total,
            "sockets_active": metrics.sockets_active,
            "events_received": metrics.events_received,
            "events_emitted": metrics.events_emitted,
            "broadcasts_total": metrics.broadcasts_total,
            "cluster_published": metrics.cluster_published,
            "cluster_received": metrics.cluster_received,
            "dropped_inbound": metrics.dropped_inbound,
            "dropped_outbound": metrics.dropped_outbound,
            "ws_upgrades": metrics.ws_upgrades,
            "ack_timeouts": metrics.ack_timeouts,
            "pending_acks": metrics.pending_acks,
            "pending_cluster_requests": metrics.pending_cluster_requests,
            "outbound_queue_bytes": metrics.outbound_queue_bytes,
            "broadcast_duration_ns": metrics.broadcast_duration_ns,
            "broadcast_duration_count": metrics.broadcast_duration_count,
            "event_handler_duration_ns": metrics.event_handler_duration_ns,
            "event_handler_duration_count": metrics.event_handler_duration_count,
            "recovery_success": metrics.recovery_success,
            "recovery_missed_packets": metrics.recovery_missed_packets,
            "redis_stream_lag": metrics.redis_stream_lag,
            "redis_errors": metrics.redis_errors,
            "redis_reconnects": metrics.redis_reconnects,
        }
    }))
}

/// `POST /admin/shutdown` — closes the server and its adapter (best-effort test hook for
/// graceful node shutdown; the HTTP listener stays alive until the process is killed).
async fn admin_shutdown(State(io): State<Server>) -> Json<Value> {
    let node = io.node_id().to_owned();
    io.close().await;
    Json(json!({ "ok": true, "node": node }))
}

/// `POST /admin/namespaces` — lists the namespaces currently registered on the server
/// (static ones plus any dynamic namespace that still has sockets).
async fn admin_namespaces(State(io): State<Server>) -> Json<Value> {
    let names: Vec<String> = io
        .namespaces()
        .into_iter()
        .map(|namespace| namespace.name().to_owned())
        .collect();
    Json(json!({ "ok": true, "namespaces": names }))
}

/// `POST /admin/server-emit` — `{ "event": "...", "args": [...], "ack": bool, "timeout_ms": 2000 }`
async fn admin_server_emit(State(io): State<Server>, Json(body): Json<Value>) -> Json<Value> {
    let event = body["event"].as_str().unwrap_or("ping").to_owned();
    let args: Vec<Arg> = body["args"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(Arg::from)
        .collect();
    if body["ack"].as_bool().unwrap_or(false) {
        let timeout = Duration::from_millis(body["timeout_ms"].as_u64().unwrap_or(2000));
        match io.server_side_emit_with_ack(&event, args, timeout).await {
            Ok(responses) => Json(json!({ "ok": true, "responses": responses })),
            Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
        }
    } else {
        match io.server_side_emit(&event, args).await {
            Ok(()) => Json(json!({ "ok": true })),
            Err(error) => Json(json!({ "ok": false, "error": error.to_string() })),
        }
    }
}

/// `POST /admin/room/:room/emit` — convenience: emit `room-event` with the JSON body to a room.
async fn admin_room_emit(
    State(io): State<Server>,
    Path(room): Path<String>,
    Json(body): Json<Value>,
) -> Result<Json<Value>, StatusCode> {
    let event = body["event"].as_str().unwrap_or("room-event").to_owned();
    let args: Vec<Arg> = body["args"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(Arg::from)
        .collect();
    match io.to(room).emit(&event, args).await {
        Ok(()) => Ok(Json(json!({ "ok": true }))),
        Err(error) => Ok(Json(json!({ "ok": false, "error": error.to_string() }))),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Opt-in logging: set RUST_LOG=debug (or any tracing filter) to see server diagnostics.
    if std::env::var("RUST_LOG").is_ok() {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .try_init();
    }
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(3000);
    #[allow(unused_mut)]
    let mut builder = Server::builder()
        .ping_interval(Duration::from_millis(env_u64("PING_INTERVAL_MS", 25_000)))
        .ping_timeout(Duration::from_millis(env_u64("PING_TIMEOUT_MS", 20_000)))
        .max_inbound_queue(env_u64("MAX_INBOUND_QUEUE", 1024) as usize)
        .max_inbound_bytes(env_u64("MAX_INBOUND_BYTES", 8 * 1024 * 1024) as usize)
        .max_outbound_queue(env_u64("MAX_OUTBOUND_QUEUE", 1024) as usize)
        .max_outbound_bytes(env_u64("MAX_OUTBOUND_BYTES", 8 * 1024 * 1024) as usize)
        .max_pending_acks(env_u64("MAX_PENDING_ACKS", 256) as usize)
        .ws_read_buffer_size(env_u64("WS_READ_BUFFER_SIZE", 8 * 1024) as usize)
        .ws_write_buffer_size(env_u64("WS_WRITE_BUFFER_SIZE", 8 * 1024) as usize)
        .http_compression(!matches!(
            std::env::var("HTTP_COMPRESSION").as_deref(),
            Ok("0") | Ok("false") | Ok("FALSE") | Ok("off")
        ))
        .max_recovery_history_entries(env_u64("MAX_RECOVERY_HISTORY_ENTRIES", 10_000) as usize)
        .max_recovery_history_bytes(
            env_u64("MAX_RECOVERY_HISTORY_BYTES", 128 * 1024 * 1024) as usize
        )
        .max_recovery_replay_bytes(env_u64("MAX_RECOVERY_REPLAY_BYTES", 8 * 1024 * 1024) as usize)
        .max_recovery_replay_packets(env_u64("MAX_RECOVERY_REPLAY_PACKETS", 1024) as usize)
        .max_pending_cluster_requests(env_u64("MAX_PENDING_CLUSTER_REQUESTS", 1024) as usize)
        .connection_state_recovery(Duration::from_millis(env_u64("RECOVERY_MS", 30_000)), false);

    #[cfg(feature = "redis-stream")]
    if let Ok(url) = std::env::var("REDIS_URL") {
        let options = RedisStreamOptions {
            stream_name: std::env::var("STREAM").unwrap_or_else(|_| "socket.io".to_owned()),
            stream_count: env_u64("STREAM_COUNT", 1).max(1) as usize,
            max_len: env_u64("STREAM_MAX_LEN", 10_000) as usize,
            only_plaintext: matches!(
                std::env::var("STREAM_ONLY_PLAINTEXT").as_deref(),
                Ok("1") | Ok("true") | Ok("TRUE")
            ),
            node_ttl: Duration::from_millis(env_u64("NODE_TTL_MS", 10_000)),
            heartbeat_interval: Duration::from_millis(env_u64("HEARTBEAT_MS", 3_000)),
            request_timeout: Duration::from_millis(env_u64("REQUEST_TIMEOUT_MS", 5_000)),
            ..RedisStreamOptions::default()
        };
        let reply_stream_ttl = Duration::from_millis(env_u64("REPLY_STREAM_TTL_MS", 60_000));
        let adapter =
            RedisStreamAdapter::connect_with_reply_stream_ttl(&url, options, reply_stream_ttl)
                .await?;
        builder = builder.adapter(adapter);
    }

    let io = builder.build().await;
    register(&io);

    let app: Router = Router::new()
        .route("/socket.io", any(endpoint))
        .route("/socket.io/", any(endpoint))
        .route("/socket.io/{*rest}", any(endpoint))
        .route("/admin/broadcast", post(admin_broadcast))
        .route("/admin/fetch", post(admin_fetch))
        .route("/admin/sockets-join", post(admin_sockets_join))
        .route("/admin/sockets-leave", post(admin_sockets_leave))
        .route("/admin/disconnect", post(admin_disconnect))
        .route("/admin/engine-close", post(admin_engine_close))
        .route("/admin/metrics", get(admin_metrics))
        .route("/admin/shutdown", post(admin_shutdown))
        .route("/admin/namespaces", post(admin_namespaces))
        .route("/admin/server-emit", post(admin_server_emit))
        .route("/admin/room/{room}/emit", post(admin_room_emit))
        .with_state(io.clone());

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    println!(
        "socket.io example server listening on http://127.0.0.1:{port} (node {})",
        io.node_id()
    );
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .await?;
    Ok(())
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}
