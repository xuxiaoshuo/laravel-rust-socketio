//! # laravel-socketio
//!
//! A Socket.IO server for Rust implementing the current protocol versions —
//! **Engine.IO v4** (HTTP long-polling, WebSocket and the polling → WebSocket upgrade) and
//! **Socket.IO protocol v5** (the protocol spoken by Socket.IO 4.x clients) — with the
//! feature set of the official server:
//!
//! * namespaces (static and dynamic/regex) and rooms
//! * events in both directions with acknowledgements
//! * binary payloads
//! * broadcast flags: `to` / `in` / `except` / `local` / `volatile` / `timeout`
//! * `fetchSockets`, `socketsJoin`, `socketsLeave`, `disconnectSockets`
//! * broadcast with acknowledgements (`emitWithAck`)
//! * `serverSideEmit` and `serverSideEmitWithAck`
//! * catch-all listeners (`onAny` / `onAnyOutgoing`) and `allSockets`
//! * connection state recovery (Socket.IO 4.6+)
//! * connection middlewares, `socket.data`, `socket.handshake`
//! * optional MessagePack parser (`msgpack` feature, compatible with `socket.io-msgpack-parser` v3)
//! * lock-free runtime metrics via [`Server::metrics`] / [`MetricsSnapshot`]
//!
//! The cluster adapter is **Redis Streams only** ([`RedisStreamAdapter`]): broadcasts,
//! socket management and connection state recovery all travel through Redis Streams (one
//! stream, or `stream_count` namespace-sharded streams, plus per-node reply streams and a
//! node registry) — no Redis Pub/Sub is used. Without the `redis-stream` feature the
//! in-process [`LocalAdapter`] is used.
//!
//! ## Quick start
//!
//! ```no_run
//! use laravel_socketio::prelude::*;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let io = Server::builder()
//!     .ping_interval(std::time::Duration::from_secs(25))
//!     .connection_state_recovery(std::time::Duration::from_secs(120), false)
//!     .build()
//!     .await;
//!
//! io.on_connection(|socket: Socket| async move {
//!     socket.on("message", |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
//!         let _ = socket.to("room-1").emit("message", args).await;
//!     });
//! });
//!
//! async fn endpoint(
//!     axum::extract::State(io): axum::extract::State<Server>,
//!     request: axum::extract::Request,
//! ) -> axum::response::Response {
//!     io.handle_http(request).await
//! }
//!
//! let router: axum::Router = axum::Router::new()
//!     .route("/socket.io", axum::routing::any(endpoint))
//!     .route("/socket.io/", axum::routing::any(endpoint))
//!     .route("/socket.io/{*rest}", axum::routing::any(endpoint))
//!     .with_state(io);
//! # let _ = router;
//! # Ok(())
//! # }
//! ```
//!
//! With the `laravel` feature the crate plugs into a Laravel Rust application through
//! [`laravel::SocketIoServiceProvider`] and [`laravel::SocketIo`].

pub mod adapter;
pub mod arg;
pub mod broadcast;
mod client;
pub mod engine;
pub mod error;
mod http;
mod metrics;
pub mod namespace;
pub mod packet;
pub mod server;
pub mod socket;
pub mod util;

#[cfg(feature = "laravel")]
pub mod laravel;

/// Everything needed to write a Socket.IO server with this crate.
pub mod prelude {
    pub use crate::adapter::{
        AckResponses, Adapter, BroadcastFlags, LocalAdapter, RemoteSocket, RestoredSession,
        StoredSession,
    };
    #[cfg(feature = "redis-stream")]
    pub use crate::adapter::{RedisStreamAdapter, RedisStreamOptions};
    pub use crate::arg::{Ack, Arg, ConnectError, Handshake, IntoArgs, IntoRooms};
    pub use crate::broadcast::Broadcast;
    pub use crate::error::Error;
    #[cfg(feature = "laravel")]
    pub use crate::laravel::{SocketIo, SocketIoConfig, SocketIoServiceProvider};
    pub use crate::metrics::MetricsSnapshot;
    pub use crate::namespace::Namespace;
    pub use crate::server::{
        AllowRequest, HandshakeHeaders, RecoveryOptions, Server, ServerBuilder, ServerEvent,
        ServerOptions,
    };
    pub use crate::socket::{
        AnyEventHandler, AnyOutgoingHandler, IntoAnyEventHandler, IntoAnyOutgoingHandler, Socket,
    };
}

pub use prelude::*;
