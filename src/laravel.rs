//! Laravel Rust integration (enabled by the `laravel` feature).
//!
//! Add the provider to an application and the Socket.IO endpoint is mounted on the
//! configured path, backed by Redis Streams when `SOCKETIO_REDIS_URL` (or `REDIS_URL`) is set:
//!
//! ```ignore
//! use laravel::Application;
//! use laravel_socketio::laravel::{SocketIo, SocketIoServiceProvider};
//! use laravel_socketio::prelude::*;
//!
//! let app = Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(SocketIoServiceProvider);
//!     })
//!     .booted(|app| async move {
//!         // Register your namespaces / handlers on the shared server.
//!         let io = app.resolve::<SocketIo>().await?;
//!         io.on_connection(|socket: Socket| async move {
//!             socket.on("message", |socket: Socket, args: Vec<Arg>| async move {
//!                 let _ = socket.emit("message", args).await;
//!             });
//!         });
//!         Ok(())
//!     })
//!     .create();
//! ```
//!
//! The server itself is built lazily on first use (`Inject<SocketIo>`), so console commands
//! that never touch Socket.IO do not require a Redis connection.
//!
//! ## Environment variables
//!
//! | Variable | Default | Description |
//! | --- | --- | --- |
//! | `SOCKETIO_PATH` | `/socket.io` | HTTP path the endpoint is mounted on |
//! | `SOCKETIO_REDIS_URL` | falls back to `REDIS_URL`; unset = single node | Redis URL used by the Redis Streams adapter |
//! | `SOCKETIO_REDIS_STREAM` | `socket.io` | name of the cluster stream (suffix `-N` when sharded) |
//! | `SOCKETIO_REDIS_STREAM_COUNT` | `1` | number of sharded streams; namespaces map to one by hash |
//! | `SOCKETIO_REDIS_MAX_LEN` | `10000` | approximate stream length (`XADD MAXLEN ~`) |
//! | `SOCKETIO_REDIS_ONLY_PLAINTEXT` | `false` | skip binary attachment fields on cluster messages |
//! | `SOCKETIO_REDIS_SESSION_PREFIX` | `sio:session:` | key prefix of recovery sessions |
//! | `SOCKETIO_PING_INTERVAL_MS` | `25000` | Engine.IO `pingInterval` |
//! | `SOCKETIO_PING_TIMEOUT_MS` | `20000` | Engine.IO `pingTimeout` |
//! | `SOCKETIO_MAX_PAYLOAD` | `1000000` | maximum payload size in bytes |
//! | `SOCKETIO_CORS_ORIGIN` | `*` | `Access-Control-Allow-Origin` (`none` disables CORS headers) |
//! | `SOCKETIO_RECOVERY` | `false` | enable connection state recovery |
//! | `SOCKETIO_RECOVERY_MAX_DISCONNECTION_MS` | `120000` | recovery window |
//! | `SOCKETIO_RECOVERY_SKIP_MIDDLEWARES` | `false` | skip middlewares for restored sessions |
//! | `SOCKETIO_ADAPTER_TIMEOUT_MS` | `5000` | default adapter request/response timeout |
//! | `SOCKETIO_HANDSHAKE_HEADERS` | `all` | retained handshake headers: `all`, `common` or `none` |
//! | `SOCKETIO_MAX_INBOUND_QUEUE` | `1024` | queued client events per socket before closing |
//! | `SOCKETIO_MAX_INBOUND_BYTES` | `8388608` | logical byte cap of one socket's inbound queue |
//! | `SOCKETIO_MAX_OUTBOUND_QUEUE` | `1024` | buffered outbound frames per connection before closing |
//! | `SOCKETIO_MAX_OUTBOUND_BYTES` | `8388608` | logical byte cap of one connection's outbound queue |
//! | `SOCKETIO_MAX_PENDING_ACKS` | `256` | simultaneously pending `emit_with_ack` calls per socket |
//! | `SOCKETIO_WS_READ_BUFFER_SIZE` | `8192` | per-connection WebSocket read buffer bytes (independent of max payload) |
//! | `SOCKETIO_WS_WRITE_BUFFER_SIZE` | `8192` | per-connection WebSocket write buffer bytes |
//! | `SOCKETIO_HTTP_COMPRESSION` | `true` | gzip/deflate long-polling responses (requires the `http-compression` feature) |
//! | `SOCKETIO_WS_WRITE_BATCH_BYTES` | `65536` | logical byte budget drained into one batched WebSocket flush |
//! | `SOCKETIO_MAX_RECOVERY_HISTORY_ENTRIES` | `10000` | recovery history entries kept by the local adapter |
//! | `SOCKETIO_MAX_RECOVERY_HISTORY_BYTES` | `134217728` | logical byte cap of the local recovery history (128 MiB) |
//! | `SOCKETIO_MAX_RECOVERY_REPLAY_BYTES` | `8388608` | logical byte cap of missed packets replayed to one session (8 MiB) |
//! | `SOCKETIO_MAX_RECOVERY_REPLAY_PACKETS` | `1024` | max transport frames queued for one recovery replay (CONNECT + missed packets + attachments) |
//! | `SOCKETIO_REDIS_REPLY_STREAM_TTL_MS` | `60000` | TTL refreshed on each Redis node reply stream (0 disables expiry) |
//! | `SOCKETIO_MAX_PENDING_CLUSTER_REQUESTS` | `1024` | pending cluster request/response operations |

use std::sync::Arc;
use std::time::Duration;

use laravel::config::{Config, Env};
use laravel::container::{Inject, Registrar};
use laravel::foundation::ServiceProvider;

use crate::adapter::{LocalAdapter, RedisStreamAdapter, RedisStreamOptions};
use crate::error::Error;
use crate::server::{HandshakeHeaders, RecoveryOptions, Server, ServerBuilder};

/// Socket.IO configuration section, populated from the environment by
/// [`SocketIoServiceProvider`].
#[derive(Clone, Debug)]
pub struct SocketIoConfig {
    /// HTTP path the endpoint is mounted on.
    pub path: String,
    /// Redis URL for the Redis Streams adapter. `None` runs a single-node server.
    pub redis_url: Option<String>,
    /// Name of the Redis stream used to forward messages between nodes.
    pub redis_stream: String,
    /// Number of Redis streams sharded by namespace hash (`1` keeps the base name).
    pub redis_stream_count: usize,
    /// Approximate maximum number of entries in the stream.
    pub redis_max_len: usize,
    /// Skip binary attachment fields on cluster messages.
    pub redis_only_plaintext: bool,
    /// Prefix of the keys storing recovery sessions.
    pub redis_session_prefix: String,
    /// Interval between server pings, in milliseconds.
    pub ping_interval_ms: u64,
    /// How long a client has to answer a ping, in milliseconds.
    pub ping_timeout_ms: u64,
    /// Maximum payload size in bytes.
    pub max_payload: usize,
    /// `Access-Control-Allow-Origin` value; `None` disables CORS headers.
    pub cors_origin: Option<String>,
    /// Whether connection state recovery is enabled.
    pub recovery: bool,
    /// How long a disconnected session can be restored, in milliseconds.
    pub recovery_max_disconnection_ms: u64,
    /// Skip middlewares when a session is restored.
    pub recovery_skip_middlewares: bool,
    /// Default timeout of adapter request/response operations, in milliseconds.
    pub adapter_timeout_ms: u64,
    /// Retained handshake header policy.
    pub handshake_headers: HandshakeHeaders,
    /// Maximum queued inbound client events per socket.
    pub max_inbound_queue: usize,
    /// Maximum buffered outbound frames per connection.
    pub max_outbound_queue: usize,
}

impl Default for SocketIoConfig {
    fn default() -> Self {
        Self {
            path: "/socket.io".to_owned(),
            redis_url: None,
            redis_stream: "socket.io".to_owned(),
            redis_stream_count: 1,
            redis_max_len: 10_000,
            redis_only_plaintext: false,
            redis_session_prefix: "sio:session:".to_owned(),
            ping_interval_ms: 25_000,
            ping_timeout_ms: 20_000,
            max_payload: 1_000_000,
            cors_origin: Some("*".to_owned()),
            recovery: false,
            recovery_max_disconnection_ms: 120_000,
            recovery_skip_middlewares: false,
            adapter_timeout_ms: 5_000,
            handshake_headers: HandshakeHeaders::All,
            max_inbound_queue: 1024,
            max_outbound_queue: 1024,
        }
    }
}

impl SocketIoConfig {
    /// Read the configuration from the environment, falling back to [`SocketIoConfig::default`].
    pub fn from_env(env: &Env) -> Self {
        let default = Self::default();
        let cors_origin = match env.get::<String>("SOCKETIO_CORS_ORIGIN") {
            Some(origin) if origin.eq_ignore_ascii_case("none") => None,
            Some(origin) => Some(origin),
            None => default.cors_origin,
        };
        Self {
            path: env.get::<String>("SOCKETIO_PATH").unwrap_or(default.path),
            redis_url: env
                .get::<String>("SOCKETIO_REDIS_URL")
                .or_else(|| env.get::<String>("REDIS_URL")),
            redis_stream: env
                .get::<String>("SOCKETIO_REDIS_STREAM")
                .unwrap_or(default.redis_stream),
            redis_stream_count: env
                .get::<usize>("SOCKETIO_REDIS_STREAM_COUNT")
                .unwrap_or(default.redis_stream_count)
                .max(1),
            redis_max_len: env
                .get::<usize>("SOCKETIO_REDIS_MAX_LEN")
                .unwrap_or(default.redis_max_len)
                .max(16),
            redis_only_plaintext: env
                .get::<bool>("SOCKETIO_REDIS_ONLY_PLAINTEXT")
                .unwrap_or(default.redis_only_plaintext),
            redis_session_prefix: env
                .get::<String>("SOCKETIO_REDIS_SESSION_PREFIX")
                .unwrap_or(default.redis_session_prefix),
            ping_interval_ms: env
                .get::<u64>("SOCKETIO_PING_INTERVAL_MS")
                .unwrap_or(default.ping_interval_ms),
            ping_timeout_ms: env
                .get::<u64>("SOCKETIO_PING_TIMEOUT_MS")
                .unwrap_or(default.ping_timeout_ms),
            max_payload: env
                .get::<usize>("SOCKETIO_MAX_PAYLOAD")
                .unwrap_or(default.max_payload),
            cors_origin,
            recovery: env
                .get::<bool>("SOCKETIO_RECOVERY")
                .unwrap_or(default.recovery),
            recovery_max_disconnection_ms: env
                .get::<u64>("SOCKETIO_RECOVERY_MAX_DISCONNECTION_MS")
                .unwrap_or(default.recovery_max_disconnection_ms),
            recovery_skip_middlewares: env
                .get::<bool>("SOCKETIO_RECOVERY_SKIP_MIDDLEWARES")
                .unwrap_or(default.recovery_skip_middlewares),
            adapter_timeout_ms: env
                .get::<u64>("SOCKETIO_ADAPTER_TIMEOUT_MS")
                .unwrap_or(default.adapter_timeout_ms),
            handshake_headers: env
                .get::<String>("SOCKETIO_HANDSHAKE_HEADERS")
                .and_then(|value| HandshakeHeaders::parse(&value))
                .unwrap_or(default.handshake_headers),
            max_inbound_queue: env
                .get::<usize>("SOCKETIO_MAX_INBOUND_QUEUE")
                .unwrap_or(default.max_inbound_queue)
                .max(1),
            max_outbound_queue: env
                .get::<usize>("SOCKETIO_MAX_OUTBOUND_QUEUE")
                .unwrap_or(default.max_outbound_queue)
                .max(1),
        }
    }

    /// The server options derived from this configuration.
    pub fn server_options(&self) -> crate::server::ServerOptions {
        let mut options = crate::server::ServerOptions::default();
        let path = self.path.trim_end_matches('/');
        options.path = if path.is_empty() {
            "/".to_owned()
        } else {
            path.to_owned()
        };
        options.ping_interval = Duration::from_millis(self.ping_interval_ms.max(1));
        options.ping_timeout = Duration::from_millis(self.ping_timeout_ms.max(1));
        options.max_payload = self.max_payload.max(1);
        options.cors_origin = self.cors_origin.clone();
        options.adapter_timeout = Duration::from_millis(self.adapter_timeout_ms.max(1));
        options.handshake_headers = self.handshake_headers;
        options.max_inbound_queue = self.max_inbound_queue.max(1);
        options.max_outbound_queue = self.max_outbound_queue.max(1);
        options.connection_state_recovery = self.recovery.then(|| RecoveryOptions {
            max_disconnection_duration: Duration::from_millis(self.recovery_max_disconnection_ms),
            skip_middlewares: self.recovery_skip_middlewares,
        });
        options
    }

    /// Options for the Redis Streams adapter.
    pub fn redis_stream_options(&self) -> RedisStreamOptions {
        RedisStreamOptions {
            stream_name: self.redis_stream.clone(),
            stream_count: self.redis_stream_count.max(1),
            max_len: self.redis_max_len,
            only_plaintext: self.redis_only_plaintext,
            session_key_prefix: self.redis_session_prefix.clone(),
            ..RedisStreamOptions::default()
        }
    }
}

/// Read a positive byte/count limit from the process environment without changing the
/// public `SocketIoConfig` layout (keeps 0.1.x semver compatibility for struct literals).
fn env_limit(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(default)
        .max(1)
}

/// Read a boolean feature flag from the process environment without changing the public
/// `SocketIoConfig` layout.
#[cfg_attr(not(feature = "http-compression"), allow(dead_code))]
fn env_flag(name: &str, default: bool) -> bool {
    let Some(value) = std::env::var(name).ok() else {
        return default;
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => true,
        "0" | "false" | "no" | "off" => false,
        _ => default,
    }
}

/// Build a [`Server`] from a [`SocketIoConfig`].
///
/// When `redis_url` is set, the Redis Streams adapter is used (requires the `redis-stream`
/// feature, which the `laravel` feature enables); otherwise the server runs standalone with
/// the in-process [`LocalAdapter`].
pub async fn build_server(config: &SocketIoConfig) -> Result<Server, Error> {
    let mut builder: ServerBuilder = Server::builder()
        .options(config.server_options())
        .max_inbound_bytes(env_limit("SOCKETIO_MAX_INBOUND_BYTES", 8 * 1024 * 1024))
        .max_outbound_bytes(env_limit("SOCKETIO_MAX_OUTBOUND_BYTES", 8 * 1024 * 1024))
        .max_pending_acks(env_limit("SOCKETIO_MAX_PENDING_ACKS", 256))
        .ws_read_buffer_size(env_limit("SOCKETIO_WS_READ_BUFFER_SIZE", 8 * 1024))
        .ws_write_buffer_size(env_limit("SOCKETIO_WS_WRITE_BUFFER_SIZE", 8 * 1024))
        .ws_write_batch_bytes(env_limit("SOCKETIO_WS_WRITE_BATCH_BYTES", 64 * 1024))
        .max_recovery_history_entries(env_limit("SOCKETIO_MAX_RECOVERY_HISTORY_ENTRIES", 10_000))
        .max_recovery_history_bytes(env_limit(
            "SOCKETIO_MAX_RECOVERY_HISTORY_BYTES",
            128 * 1024 * 1024,
        ))
        .max_recovery_replay_bytes(env_limit(
            "SOCKETIO_MAX_RECOVERY_REPLAY_BYTES",
            8 * 1024 * 1024,
        ))
        .max_recovery_replay_packets(env_limit("SOCKETIO_MAX_RECOVERY_REPLAY_PACKETS", 1024))
        .max_pending_cluster_requests(env_limit("SOCKETIO_MAX_PENDING_CLUSTER_REQUESTS", 1024));
    #[cfg(feature = "http-compression")]
    {
        builder = builder.http_compression(env_flag("SOCKETIO_HTTP_COMPRESSION", true));
    }
    match &config.redis_url {
        Some(url) if !url.trim().is_empty() => {
            #[cfg(feature = "redis-stream")]
            {
                let redis_options = config.redis_stream_options();
                let reply_stream_ttl_ms = std::env::var("SOCKETIO_REDIS_REPLY_STREAM_TTL_MS")
                    .ok()
                    .and_then(|raw| raw.trim().parse::<u64>().ok())
                    .unwrap_or(60_000);
                let adapter = RedisStreamAdapter::connect_with_reply_stream_ttl(
                    url.trim(),
                    redis_options,
                    Duration::from_millis(reply_stream_ttl_ms),
                )
                .await?;
                builder = builder.adapter(adapter);
            }
            #[cfg(not(feature = "redis-stream"))]
            {
                let _ = url;
                return Err(Error::Config(
                    "SOCKETIO_REDIS_URL is set but the `redis-stream` feature is disabled".into(),
                ));
            }
        }
        _ => {
            builder = builder.adapter(Arc::new(LocalAdapter::new()));
        }
    }
    Ok(builder.build().await)
}

/// The Socket.IO service resolved from the Laravel container (`Inject<SocketIo>`).
///
/// Dereferences to [`Server`], so every server method is available directly.
#[derive(Clone, Debug)]
pub struct SocketIo {
    server: Server,
}

impl SocketIo {
    /// Wrap an existing server.
    pub fn new(server: Server) -> Self {
        Self { server }
    }

    /// The wrapped server.
    pub fn server(&self) -> &Server {
        &self.server
    }

    /// Unwrap the server.
    pub fn into_server(self) -> Server {
        self.server
    }

    /// Handle an incoming HTTP request (see [`Server::handle_http`]).
    pub async fn handle_http(
        &self,
        request: laravel::axum::extract::Request,
    ) -> laravel::axum::response::Response {
        self.server.handle_http(request).await
    }
}

impl std::ops::Deref for SocketIo {
    type Target = Server;

    fn deref(&self) -> &Server {
        &self.server
    }
}

impl From<Server> for SocketIo {
    fn from(server: Server) -> Self {
        Self::new(server)
    }
}

/// Laravel Rust service provider: registers the configuration, the [`SocketIo`] singleton
/// and the HTTP routes of the Socket.IO endpoint.
pub struct SocketIoServiceProvider;

async fn socketio_handler(
    io: Inject<SocketIo>,
    request: laravel::axum::extract::Request,
) -> laravel::axum::response::Response {
    io.handle_http(request).await
}

impl ServiceProvider for SocketIoServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(SocketIoConfig::from_env(env));
    }

    fn register(&self, app: &mut Registrar) {
        let config = app.config().section::<SocketIoConfig>().clone();

        let factory_config = config.clone();
        app.singleton(move |_app| {
            let config = factory_config.clone();
            async move {
                build_server(&config)
                    .await
                    .map(SocketIo::new)
                    .map_err(|error| laravel::Error::msg(error.to_string()))
            }
        });

        let path = config.path.trim_end_matches('/').to_owned();
        let path = if path.is_empty() {
            "/socket.io".to_owned()
        } else {
            path
        };
        app.routing().routes(move |route| {
            route.any(&path, socketio_handler);
            route.any(&format!("{path}/"), socketio_handler);
            let wildcard = if path == "/" {
                "/{*rest}".to_owned()
            } else {
                format!("{path}/{{*rest}}")
            };
            route.any(&wildcard, socketio_handler);
        });
    }

    async fn boot(&self, _app: &laravel::container::Container) -> laravel::Result<()> {
        // The server is built lazily when the route (or user code) resolves `Inject<SocketIo>`,
        // so console commands and tests that never use Socket.IO do not require Redis.
        Ok(())
    }
}
