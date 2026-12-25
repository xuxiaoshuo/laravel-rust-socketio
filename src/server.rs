//! The Socket.IO server: [`ServerBuilder`] / [`Server`] and the shared [`ServerInner`] state.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Duration;

use regex::Regex;
use serde_json::Value;
use tokio::sync::mpsc;

use crate::adapter::{Adapter, BroadcastFlags, LocalAdapter, RemoteSocket, StoredSession};
use crate::arg::{Ack, Arg, ConnectError, Handshake, IntoArgs, IntoRooms};
use crate::broadcast::Broadcast;
use crate::engine::{EnginePacket, EngineSession, PingCommand, run_ping_driver};
use crate::error::Error;
use crate::metrics::{Metrics, MetricsSnapshot};
use crate::namespace::{IntoConnectionHandler, Namespace, PendingNamespaceGuard};
use crate::packet::Packet;
use crate::socket::{EncodedPacket, IntoEventHandler, Socket};
use crate::util::FastHashMap;

/// Connection state recovery options (Socket.IO 4.6+).
#[derive(Clone, Debug)]
pub struct RecoveryOptions {
    /// How long a disconnected session can be restored, in milliseconds.
    pub max_disconnection_duration: Duration,
    /// Skip the namespace middlewares when a session is successfully restored.
    pub skip_middlewares: bool,
}

impl Default for RecoveryOptions {
    fn default() -> Self {
        Self {
            max_disconnection_duration: Duration::from_secs(120),
            skip_middlewares: false,
        }
    }
}

/// Which HTTP headers the server keeps in [`Handshake`] after the opening request.
///
/// Every connection keeps a handshake for the lifetime of its sockets; dropping headers that
/// are only used during the HTTP exchange (and WebSocket handshake headers such as
/// `sec-websocket-key`) reduces per-connection memory on high-connection-count servers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HandshakeHeaders {
    /// Keep every header from the opening request (default, fully compatible).
    #[default]
    All,
    /// Keep only headers commonly read by applications: `host`, `user-agent`, `origin`,
    /// `referer`, `authorization`, `cookie`, `x-forwarded-for`, `x-forwarded-proto`,
    /// `x-forwarded-host`, `x-real-ip` and `forwarded`. Other headers are dropped.
    Common,
    /// Do not retain any headers (`handshake.header(..)` always returns `None`).
    None,
}

impl HandshakeHeaders {
    /// Parse a textual mode (`all`, `common`, `none`), case-insensitively.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "all" => Some(Self::All),
            "common" => Some(Self::Common),
            "none" => Some(Self::None),
            _ => None,
        }
    }

    /// Whether a lowercase header name is kept under this mode.
    pub(crate) fn keeps(self, name: &str) -> bool {
        match self {
            Self::All => true,
            Self::None => false,
            Self::Common => matches!(
                name,
                "host"
                    | "user-agent"
                    | "origin"
                    | "referer"
                    | "authorization"
                    | "cookie"
                    | "x-forwarded-for"
                    | "x-forwarded-proto"
                    | "x-forwarded-host"
                    | "x-real-ip"
                    | "forwarded"
            ),
        }
    }
}

type AllowRequestFuture<'a> = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

/// Handshake admission hook (the Engine.IO `allowRequest` equivalent).
///
/// Runs before an Engine.IO session is allocated, for both long-polling and WebSocket
/// handshakes. Returning `Err(reason)` rejects the opening request with HTTP 403
/// `{"code":4,"message":reason}`; no session, socket or queue is created.
///
/// Use [`AllowRequest::new`] or [`ServerBuilder::allow_request`] to build one.
#[derive(Clone)]
pub struct AllowRequest(Arc<dyn for<'a> Fn(&'a Handshake) -> AllowRequestFuture<'a> + Send + Sync>);

impl fmt::Debug for AllowRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AllowRequest(..)")
    }
}

impl AllowRequest {
    /// Wrap an async or sync admission function. `Ok(())` admits the handshake; `Err(reason)`
    /// rejects it with HTTP 403 (any error convertible to `String` works).
    pub fn new<F, Fut, E>(handler: F) -> Self
    where
        F: Fn(&Handshake) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Into<String>,
    {
        Self(Arc::new(move |handshake| {
            let future = handler(handshake);
            Box::pin(async move { future.await.map_err(Into::into) })
        }))
    }

    /// Evaluate the hook for one opening handshake.
    pub(crate) async fn check(&self, handshake: &Handshake) -> Result<(), String> {
        (self.0)(handshake).await
    }
}

/// Server options. Construct with `ServerOptions::default()` and customize, or use the
/// builder methods on [`ServerBuilder`].
#[derive(Clone, Debug)]
pub struct ServerOptions {
    /// HTTP path the server is mounted on. Default: `/socket.io`.
    pub path: String,
    /// Interval between server pings. Default: 25 s.
    pub ping_interval: Duration,
    /// How long a client has to answer a ping. Default: 20 s.
    pub ping_timeout: Duration,
    /// Maximum size of one HTTP request body / payload. Default: 1 000 000 bytes.
    pub max_payload: usize,
    /// Value of the `Access-Control-Allow-Origin` header. `Some("*")` by default; `None`
    /// disables CORS headers.
    pub cors_origin: Option<String>,
    /// Enable connection state recovery with these options.
    pub connection_state_recovery: Option<RecoveryOptions>,
    /// Default timeout of request/response adapter operations (`fetchSockets`,
    /// `serverSideEmitWithAck`, broadcast with ack).
    pub adapter_timeout: Duration,
    /// Whether `HTTP` JSONP-polling is allowed (legacy, disabled).
    pub allow_eio3: bool,
    /// Which opening-request headers are retained in the handshake. Default: all.
    pub handshake_headers: HandshakeHeaders,
    /// Maximum number of queued inbound client events per socket before the connection is
    /// closed (backpressure against a client flooding events). Default: 1024.
    pub max_inbound_queue: usize,
    /// Maximum number of buffered outbound frames per connection (WebSocket writer queue
    /// or polling session queue) before the slow connection is closed. Default: 1024.
    pub max_outbound_queue: usize,
    /// Optional admission hook evaluated before an Engine.IO session is created
    /// (the Engine.IO `allowRequest` equivalent). Default: `None` (all handshakes admitted).
    pub allow_request: Option<AllowRequest>,
}

impl Default for ServerOptions {
    fn default() -> Self {
        Self {
            path: "/socket.io".to_owned(),
            ping_interval: Duration::from_secs(25),
            ping_timeout: Duration::from_secs(20),
            max_payload: 1_000_000,
            cors_origin: Some("*".to_owned()),
            connection_state_recovery: None,
            adapter_timeout: crate::adapter::DEFAULT_REQUEST_TIMEOUT,
            allow_eio3: false,
            handshake_headers: HandshakeHeaders::All,
            max_inbound_queue: 1024,
            max_outbound_queue: 1024,
            allow_request: None,
        }
    }
}

/// Default logical byte budget for each socket's inbound event queue (8 MiB).
pub(crate) const DEFAULT_MAX_INBOUND_BYTES: usize = 8 * 1024 * 1024;
/// Default logical byte budget for each connection's outbound frame queue (8 MiB).
pub(crate) const DEFAULT_MAX_OUTBOUND_BYTES: usize = 8 * 1024 * 1024;
/// Default maximum number of simultaneously pending socket acknowledgements (256).
pub(crate) const DEFAULT_MAX_PENDING_ACKS: usize = 256;
/// Default per-connection WebSocket read buffer (8 KiB instead of tungstenite's 128 KiB).
/// The read buffer is independent from `max_payload`/`max_frame_size`, so large messages
/// still work; a smaller buffer cuts idle-connection RSS dramatically.
pub(crate) const DEFAULT_WS_READ_BUFFER_SIZE: usize = 8 * 1024;
/// Default per-connection WebSocket write buffer (8 KiB instead of tungstenite's 128 KiB).
/// Combined with `max_write_buffer_size` and byte-bounded writer batches this keeps slow
/// clients from pinning a large outbound buffer per connection.
pub(crate) const DEFAULT_WS_WRITE_BUFFER_SIZE: usize = 8 * 1024;
/// Default maximum logical bytes a WebSocket writer takes from the queue in one batch.
/// Larger frames are still sent alone so a single big message never waits for a full batch.
pub(crate) const DEFAULT_WS_WRITE_BATCH_BYTES: usize = 64 * 1024;
/// Default maximum number of recovery history entries kept by [`LocalAdapter`].
pub(crate) const DEFAULT_MAX_RECOVERY_HISTORY_ENTRIES: usize = 10_000;
/// Default logical byte cap of the recovery history kept by [`LocalAdapter`] (128 MiB).
pub(crate) const DEFAULT_MAX_RECOVERY_HISTORY_BYTES: usize = 128 * 1024 * 1024;
/// Default logical byte cap of missed packets replayed to one recovered session (8 MiB).
/// Recovery falls back to a normal reconnect when replaying would exceed this budget.
pub(crate) const DEFAULT_MAX_RECOVERY_REPLAY_BYTES: usize = 8 * 1024 * 1024;
/// Default maximum number of transport frames queued for one recovered session, counting
/// the CONNECT frame, every missed packet, and every binary attachment frame. Default 1024
/// (aligned with the default outbound queue limit); larger replays fall back to a normal
/// connection instead of overflowing the queue.
pub(crate) const DEFAULT_MAX_RECOVERY_REPLAY_PACKETS: usize = 1024;
/// Default maximum number of simultaneously pending cluster request/response operations.
pub(crate) const DEFAULT_MAX_PENDING_CLUSTER_REQUESTS: usize = 1024;

/// Builds a [`Server`].
pub struct ServerBuilder {
    options: ServerOptions,
    adapter: Option<Arc<dyn Adapter>>,
    max_inbound_bytes: usize,
    max_outbound_bytes: usize,
    max_pending_acks: usize,
    ws_read_buffer_size: usize,
    ws_write_buffer_size: usize,
    ws_write_batch_bytes: usize,
    max_recovery_history_entries: usize,
    max_recovery_history_bytes: usize,
    max_recovery_replay_bytes: usize,
    max_recovery_replay_packets: usize,
    max_pending_cluster_requests: usize,
    http_compression: bool,
}

impl ServerBuilder {
    /// HTTP path the server is mounted on (default `/socket.io`).
    pub fn path(mut self, path: impl Into<String>) -> Self {
        let path = path.into();
        let trimmed = path.trim_end_matches('/');
        self.options.path = if trimmed.is_empty() {
            "/".to_owned()
        } else {
            trimmed.to_owned()
        };
        self
    }

    /// Interval between server pings.
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.options.ping_interval = interval;
        self
    }

    /// How long a client has to answer a ping.
    pub fn ping_timeout(mut self, timeout: Duration) -> Self {
        self.options.ping_timeout = timeout;
        self
    }

    /// Maximum payload size in bytes.
    pub fn max_payload(mut self, max_payload: usize) -> Self {
        self.options.max_payload = max_payload;
        self
    }

    /// `Access-Control-Allow-Origin` value; `None` disables CORS headers.
    pub fn cors_origin(mut self, origin: impl Into<Option<String>>) -> Self {
        self.options.cors_origin = origin.into();
        self
    }

    /// Enable connection state recovery.
    pub fn connection_state_recovery(
        mut self,
        max_disconnection_duration: Duration,
        skip_middlewares: bool,
    ) -> Self {
        self.options.connection_state_recovery = Some(RecoveryOptions {
            max_disconnection_duration,
            skip_middlewares,
        });
        self
    }

    /// Enable connection state recovery with explicit options.
    pub fn connection_state_recovery_options(mut self, options: RecoveryOptions) -> Self {
        self.options.connection_state_recovery = Some(options);
        self
    }

    /// Use a cluster adapter (for example the Redis Streams adapter). Defaults to the
    /// in-process [`LocalAdapter`].
    pub fn adapter(mut self, adapter: Arc<dyn Adapter>) -> Self {
        self.adapter = Some(adapter);
        self
    }

    /// Default timeout of adapter request/response operations.
    pub fn adapter_timeout(mut self, timeout: Duration) -> Self {
        self.options.adapter_timeout = timeout;
        self
    }

    /// Which opening-request headers are retained in `socket.handshake`.
    pub fn handshake_headers(mut self, mode: HandshakeHeaders) -> Self {
        self.options.handshake_headers = mode;
        self
    }

    /// Maximum number of queued inbound client events per socket.
    pub fn max_inbound_queue(mut self, max: usize) -> Self {
        self.options.max_inbound_queue = max.max(1);
        self
    }

    /// Maximum number of buffered outbound frames per connection.
    pub fn max_outbound_queue(mut self, max: usize) -> Self {
        self.options.max_outbound_queue = max.max(1);
        self
    }

    /// Maximum logical bytes queued in one socket's inbound event queue before new client
    /// events are rejected (backpressure against large-message floods). Default: 8 MiB.
    pub fn max_inbound_bytes(mut self, max: usize) -> Self {
        self.max_inbound_bytes = max.max(1);
        self
    }

    /// Maximum logical bytes buffered in one connection's outbound frame queue before the
    /// slow connection is closed. Broadcast payloads shared via `Bytes` count once per queued
    /// recipient frame (logical bytes, not unique physical memory). Default: 8 MiB.
    pub fn max_outbound_bytes(mut self, max: usize) -> Self {
        self.max_outbound_bytes = max.max(1);
        self
    }

    /// Maximum number of simultaneously pending `Socket::emit_with_ack` /
    /// `emit_packet_with_ack` acknowledgements per socket. New acks beyond this limit fail
    /// immediately instead of growing the pending map without bound. Default: 256.
    pub fn max_pending_acks(mut self, max: usize) -> Self {
        self.max_pending_acks = max.max(1);
        self
    }

    /// Per-connection WebSocket read buffer size in bytes. Default: 8192 (8 KiB).
    ///
    /// This is independent from [`ServerBuilder::max_payload`] / the maximum frame size: a
    /// small read buffer only controls how much is read ahead per connection, so large
    /// messages still work while idle memory per connection drops sharply (tungstenite's
    /// default read buffer is 128 KiB).
    pub fn ws_read_buffer_size(mut self, bytes: usize) -> Self {
        self.ws_read_buffer_size = bytes.max(1);
        self
    }

    /// Per-connection WebSocket write buffer size in bytes. Default: 8192 (8 KiB).
    ///
    /// Tungstenite's write buffer threshold controls how much outgoing data is buffered
    /// before flushing to the socket. A small value bounds per-connection memory; the
    /// effective maximum buffer is derived from this value plus [`Self::max_outbound_bytes`].
    pub fn ws_write_buffer_size(mut self, bytes: usize) -> Self {
        self.ws_write_buffer_size = bytes.max(1);
        self
    }

    /// Maximum logical bytes a WebSocket writer moves out of the outbound queue in one
    /// batch. Default: 65536 (64 KiB). A single frame larger than this is still sent alone.
    pub fn ws_write_batch_bytes(mut self, bytes: usize) -> Self {
        self.ws_write_batch_bytes = bytes.max(1);
        self
    }

    /// Compress large long-polling `GET` responses with gzip or deflate when the client's
    /// `Accept-Encoding` allows it. Default: `true`.
    ///
    /// Only takes effect when the crate is built with the `http-compression` feature; without
    /// it polling responses are always sent uncompressed.
    pub fn http_compression(mut self, enabled: bool) -> Self {
        self.http_compression = enabled;
        self
    }

    /// Maximum number of recovery history entries kept by the default [`LocalAdapter`].
    /// Default: 10 000.
    pub fn max_recovery_history_entries(mut self, max: usize) -> Self {
        self.max_recovery_history_entries = max.max(16);
        self
    }

    /// Maximum logical bytes kept in the recovery history of the default [`LocalAdapter`].
    /// Default: 128 MiB. Once the budget is exceeded the oldest entries are evicted.
    pub fn max_recovery_history_bytes(mut self, max: usize) -> Self {
        self.max_recovery_history_bytes = max.max(1);
        self
    }

    /// Maximum logical bytes replayed to one recovered session. Default: 8 MiB.
    ///
    /// When replaying missed packets would exceed this budget, recovery is rejected and the
    /// client falls back to a normal reconnect instead of receiving a partial replay.
    pub fn max_recovery_replay_bytes(mut self, max: usize) -> Self {
        self.max_recovery_replay_bytes = max.max(1);
        self
    }

    /// Maximum number of transport frames queued for one recovered session. The count
    /// includes the CONNECT frame, every missed packet, and every binary attachment frame.
    /// Default: 1024. When a replay needs more frames (or does not fit the connection's
    /// outbound queue/byte budget), recovery is rejected and the client falls back to a
    /// normal connection instead of being disconnected by an outbound queue overflow.
    pub fn max_recovery_replay_packets(mut self, max: usize) -> Self {
        self.max_recovery_replay_packets = max.max(1);
        self
    }

    /// Maximum number of simultaneously pending cluster request/response operations
    /// (`fetchSockets`, `serverSideEmitWithAck`, broadcasts with acknowledgements). New
    /// requests beyond this limit fail immediately. Default: 1024.
    pub fn max_pending_cluster_requests(mut self, max: usize) -> Self {
        self.max_pending_cluster_requests = max.max(1);
        self
    }

    /// Admission hook evaluated before an Engine.IO session is created (Engine.IO's
    /// `allowRequest`). Returning `Err(reason)` rejects the handshake with HTTP 403
    /// `{"code":4,"message":reason}` without allocating a session.
    ///
    /// ```ignore
    /// let server = Server::builder()
    ///     .allow_request(|handshake: &Handshake| {
    ///         let token = handshake.query("token").map(str::to_owned);
    ///         async move {
    ///             match token.as_deref() {
    ///                 Some("secret") => Ok(()),
    ///                 _ => Err("unauthorized"),
    ///             }
    ///         }
    ///     })
    ///     .build()
    ///     .await;
    /// ```
    pub fn allow_request<F, Fut, E>(mut self, handler: F) -> Self
    where
        F: Fn(&Handshake) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: Into<String>,
    {
        self.options.allow_request = Some(AllowRequest::new(handler));
        self
    }

    /// Replace the whole option struct.
    pub fn options(mut self, options: ServerOptions) -> Self {
        self.options = options;
        self
    }

    /// Create the server.
    pub async fn build(self) -> Server {
        let adapter = self.adapter.unwrap_or_else(|| {
            Arc::new(LocalAdapter::with_limits(
                self.max_recovery_history_entries,
                self.max_recovery_history_bytes,
                self.max_recovery_replay_bytes,
            ))
        });
        // Parse the CORS header once instead of on every HTTP response.
        let cors_header = self
            .options
            .cors_origin
            .as_deref()
            .and_then(|origin| axum::http::header::HeaderValue::from_str(origin).ok());
        let (ping_tx, ping_rx) = mpsc::unbounded_channel();
        let ping_interval = self.options.ping_interval;
        let ping_timeout = self.options.ping_timeout;
        let open_payload_suffix: Box<str> = format!(
            r#"","upgrades":["websocket"],"pingInterval":{},"pingTimeout":{},"maxPayload":{}}}"#,
            self.options.ping_interval.as_millis() as u64,
            self.options.ping_timeout.as_millis() as u64,
            self.options.max_payload
        )
        .into_boxed_str();
        let inner = Arc::new(ServerInner {
            opts: self.options,
            adapter,
            cors_header,
            open_payload_suffix,
            metrics: Arc::new(Metrics::default()),
            max_inbound_bytes: self.max_inbound_bytes,
            max_outbound_bytes: self.max_outbound_bytes,
            max_pending_acks: self.max_pending_acks,
            ws_read_buffer_size: self.ws_read_buffer_size,
            ws_write_buffer_size: self.ws_write_buffer_size,
            ws_write_batch_bytes: self.ws_write_batch_bytes,
            http_compression: self.http_compression,
            max_recovery_replay_bytes: self.max_recovery_replay_bytes,
            max_recovery_replay_packets: self.max_recovery_replay_packets,
            max_pending_cluster_requests: self.max_pending_cluster_requests,
            namespaces: RwLock::new(FastHashMap::default()),
            dynamic_namespaces: RwLock::new(Vec::new()),
            engine_sessions: SessionShards::new(),
            server_handlers: RwLock::new(FastHashMap::default()),
            new_namespace_handlers: RwLock::new(Vec::new()),
            closed: AtomicBool::new(false),
            next_ping_slot: AtomicU64::new(0),
            ping_tx,
            root: OnceLock::new(),
        });
        let main = Namespace::new("/", &Arc::downgrade(&inner));
        let _ = inner.root.set(main.clone());
        inner
            .namespaces
            .write()
            .expect("namespaces poisoned")
            .insert("/".to_owned(), main.clone());
        inner.adapter.bind(Arc::downgrade(&inner));
        // One heartbeat/ping timeout driver for every Engine.IO session on this server.
        tokio::spawn(run_ping_driver(ping_rx, ping_interval, ping_timeout));
        Server { inner, root: main }
    }
}

/// A Socket.IO server.
///
/// The server is transport agnostic: [`Server::handle_http`] accepts an `axum`/`http`
/// request and returns a response, so it can be mounted on any axum router — including the
/// one of a Laravel Rust application (see the [`crate::laravel`] module).
#[derive(Clone)]
pub struct Server {
    pub(crate) inner: Arc<ServerInner>,
    /// Cached main namespace so `io.emit(...)` / `io.to(...)` do not normalize and look up
    /// `"/"` on every call.
    pub(crate) root: Namespace,
}

impl std::fmt::Debug for Server {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Server")
            .field("path", &self.inner.opts.path)
            .field("node_id", &self.inner.adapter.node_id())
            .finish()
    }
}

/// Payload passed to a `serverSideEmit` listener.
#[derive(Clone, Debug)]
pub struct ServerEvent {
    /// Event name.
    pub event: String,
    /// Arguments sent by the remote node.
    pub args: Vec<Arg>,
    /// Acknowledgement callback, present when the remote node used `serverSideEmitWithAck`.
    pub ack: Option<Ack>,
}

type ServerEventFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type ServerEventHandler = Arc<dyn Fn(ServerEvent) -> ServerEventFuture + Send + Sync>;
type NewNamespaceFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
type NewNamespaceHandler = Arc<dyn Fn(Namespace) -> NewNamespaceFuture + Send + Sync>;

impl Server {
    /// Start building a server.
    pub fn builder() -> ServerBuilder {
        ServerBuilder {
            options: ServerOptions::default(),
            adapter: None,
            max_inbound_bytes: DEFAULT_MAX_INBOUND_BYTES,
            max_outbound_bytes: DEFAULT_MAX_OUTBOUND_BYTES,
            max_pending_acks: DEFAULT_MAX_PENDING_ACKS,
            ws_read_buffer_size: DEFAULT_WS_READ_BUFFER_SIZE,
            ws_write_buffer_size: DEFAULT_WS_WRITE_BUFFER_SIZE,
            ws_write_batch_bytes: DEFAULT_WS_WRITE_BATCH_BYTES,
            http_compression: true,
            max_recovery_history_entries: DEFAULT_MAX_RECOVERY_HISTORY_ENTRIES,
            max_recovery_history_bytes: DEFAULT_MAX_RECOVERY_HISTORY_BYTES,
            max_recovery_replay_bytes: DEFAULT_MAX_RECOVERY_REPLAY_BYTES,
            max_recovery_replay_packets: DEFAULT_MAX_RECOVERY_REPLAY_PACKETS,
            max_pending_cluster_requests: DEFAULT_MAX_PENDING_CLUSTER_REQUESTS,
        }
    }

    /// Build a server with default options.
    pub async fn new() -> Server {
        Self::builder().build().await
    }

    /// The effective options.
    pub fn options(&self) -> &ServerOptions {
        &self.inner.opts
    }

    /// The adapter's node id.
    pub fn node_id(&self) -> &str {
        self.inner.adapter.node_id()
    }

    /// Get (or create) a namespace. `"chat"` and `"/chat"` are equivalent; `""` is `/`.
    pub fn of(&self, name: &str) -> Namespace {
        if name == "/" || name.is_empty() {
            return self.root.clone();
        }
        let name = normalize_namespace(name);
        if name == "/" {
            return self.root.clone();
        }
        if let Some(namespace) = self
            .inner
            .namespaces
            .read()
            .expect("namespaces poisoned")
            .get(&name)
        {
            return namespace.clone();
        }
        let namespace = Namespace::new(&name, &Arc::downgrade(&self.inner));
        self.inner
            .namespaces
            .write()
            .expect("namespaces poisoned")
            .insert(name.clone(), namespace.clone());
        self.inner.fire_new_namespace(namespace.clone());
        namespace
    }

    /// Create a dynamic (regex) namespace. Sockets connecting to any matching name get a
    /// namespace sharing the handlers registered on the returned template namespace.
    pub fn of_regex(&self, pattern: &str) -> Result<Namespace, Error> {
        let regex = Regex::new(pattern)
            .map_err(|error| Error::Config(format!("invalid namespace regex: {error}")))?;
        let template = Namespace::new(pattern, &Arc::downgrade(&self.inner));
        self.inner
            .dynamic_namespaces
            .write()
            .expect("dynamic namespaces poisoned")
            .push((regex, template.clone()));
        Ok(template)
    }

    /// Listen for connections on the main namespace `/`.
    pub fn on_connection<H: IntoConnectionHandler>(&self, handler: H) -> &Self {
        self.root.on_connection(handler);
        self
    }

    /// Listen for a client event on the main namespace `/`.
    pub fn on<H, T>(&self, event: &str, handler: H) -> &Self
    where
        H: IntoEventHandler<T> + 'static,
        T: 'static,
    {
        self.root.on(event, handler);
        self
    }

    /// Add a connection middleware to the main namespace `/`.
    pub fn r#use<F, Fut>(&self, middleware: F) -> &Self
    where
        F: Fn(Socket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ConnectError>> + Send + 'static,
    {
        self.root.r#use(middleware);
        self
    }

    /// Alias of `Server::r#use`.
    pub fn use_middleware<F, Fut>(&self, middleware: F) -> &Self
    where
        F: Fn(Socket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ConnectError>> + Send + 'static,
    {
        self.r#use(middleware)
    }

    /// Listen for `serverSideEmit` events sent by other nodes.
    pub fn on_server_event<F, Fut>(&self, event: &str, handler: F) -> &Self
    where
        F: Fn(ServerEvent) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: ServerEventHandler = Arc::new(move |event| Box::pin(handler(event)));
        self.inner
            .server_handlers
            .write()
            .expect("server handlers poisoned")
            .entry(event.to_owned())
            .or_default()
            .push(handler);
        self
    }

    /// Listen for namespaces created dynamically by incoming connections.
    pub fn on_new_namespace<F, Fut>(&self, handler: F) -> &Self
    where
        F: Fn(Namespace) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler: NewNamespaceHandler = Arc::new(move |namespace| Box::pin(handler(namespace)));
        self.inner
            .new_namespace_handlers
            .write()
            .expect("new namespace handlers poisoned")
            .push(handler);
        self
    }

    /// Emit an event to every socket of the main namespace.
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        self.root.emit(event, args).await
    }

    /// Emit an event to every socket of the main namespace and collect acknowledgements.
    pub async fn emit_with_ack(
        &self,
        event: &str,
        args: impl IntoArgs,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        self.root.emit_with_ack(event, args).await
    }

    /// Start a broadcast to every socket of the main namespace (add flags such as `.to(room)`
    /// or `.local()` before terminating with `.emit(...)`).
    pub fn broadcast(&self) -> Broadcast {
        self.root.broadcast()
    }

    /// Broadcast to a room of the main namespace.
    pub fn to(&self, room: impl IntoRooms) -> Broadcast {
        self.root.to(room)
    }

    /// Alias of [`Server::to`].
    pub fn in_(&self, room: impl IntoRooms) -> Broadcast {
        self.to(room)
    }

    /// Broadcast to the main namespace excluding some rooms.
    pub fn except(&self, rooms: impl IntoRooms) -> Broadcast {
        self.root.except(rooms)
    }

    /// Broadcast to the main namespace, only on this node.
    pub fn local(&self) -> Broadcast {
        self.root.local()
    }

    /// Broadcast to the main namespace, dropping packets for blocked transports.
    pub fn volatile(&self) -> Broadcast {
        self.root.volatile()
    }

    /// Broadcast to the main namespace with an acknowledgement timeout.
    pub fn timeout(&self, duration: Duration) -> Broadcast {
        self.root.timeout(duration)
    }

    /// List sockets of the main namespace across the cluster.
    pub async fn fetch_sockets(&self) -> Result<Vec<RemoteSocket>, Error> {
        self.root.fetch_sockets().await
    }

    /// Set of every socket id connected to the main namespace across the cluster
    /// (the official `io.allSockets()`).
    pub async fn all_sockets(&self) -> Result<std::collections::HashSet<String>, Error> {
        self.root.all_sockets().await
    }

    /// Make sockets of the main namespace join `rooms`.
    pub async fn sockets_join(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        self.root.sockets_join(rooms).await
    }

    /// Make sockets of the main namespace leave `rooms`.
    pub async fn sockets_leave(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        self.root.sockets_leave(rooms).await
    }

    /// Disconnect sockets of the main namespace.
    pub async fn disconnect_sockets(&self, close: bool) -> Result<(), Error> {
        self.root.disconnect_sockets(close).await
    }

    /// Send an event to every other node's `serverSideEmit` listeners (this node is
    /// excluded).
    pub async fn server_side_emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        self.inner
            .adapter
            .server_side_emit(event, args.into_args())
            .await
    }

    /// Send an event to every other node and collect their acknowledgements.
    pub async fn server_side_emit_with_ack(
        &self,
        event: &str,
        args: impl IntoArgs,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        self.inner
            .adapter
            .server_side_emit_with_ack(event, args.into_args(), timeout)
            .await
    }

    /// Number of live Engine.IO sessions on this node.
    pub fn engine_session_count(&self) -> usize {
        self.inner.engine_sessions.len()
    }

    /// A point-in-time snapshot of this server's runtime counters (connections, sockets,
    /// events, broadcast/cluster traffic and queue overflows). Counters use relaxed atomics
    /// and add no locking to the hot paths.
    pub fn metrics(&self) -> MetricsSnapshot {
        self.inner.metrics.snapshot()
    }

    /// Close the low-level Engine.IO session `sid` with the given disconnect reason (for
    /// example `"transport close"` to simulate a dropped connection). Returns `false` when no
    /// such session exists on this node.
    ///
    /// `"transport close"` and `"ping timeout"` are recoverable reasons: when connection state
    /// recovery is enabled the socket can reconnect and receive the events it missed.
    pub fn close_engine_session(&self, sid: &str, reason: &'static str) -> bool {
        match self.inner.engine_sessions.get(sid) {
            Some(session) => {
                session.close(reason);
                true
            }
            None => false,
        }
    }

    /// Namespaces that exist on this node.
    pub fn namespaces(&self) -> Vec<Namespace> {
        self.inner
            .namespaces
            .read()
            .expect("namespaces poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// Close the server: disconnect every session and stop the adapter's background tasks.
    pub async fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        let sessions = self.inner.engine_sessions.drain();
        for session in sessions {
            session.close("server shutting down");
        }
        self.inner.adapter.close().await;
    }
}

pub(crate) fn normalize_namespace(name: &str) -> String {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return "/".to_owned();
    }
    let mut normalized = if trimmed.starts_with('/') {
        trimmed.to_owned()
    } else {
        format!("/{trimmed}")
    };
    while normalized.len() > 1 && normalized.ends_with('/') {
        normalized.pop();
    }
    normalized
}

/// Shared server state. Adapters and sockets only hold a `Weak` to it.
///
/// Not part of the public API: exposed only because [`crate::adapter::Adapter`] mentions it.
const SESSION_SHARDS: usize = 64;

/// Sharded Engine.IO session table: connect/disconnect only lock one of 64 maps instead of
/// a single global write lock.
pub(crate) struct SessionShards {
    shards: [RwLock<FastHashMap<String, Arc<EngineSession>>>; SESSION_SHARDS],
}

impl SessionShards {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| RwLock::new(FastHashMap::default())),
        }
    }

    fn shard(&self, sid: &str) -> &RwLock<FastHashMap<String, Arc<EngineSession>>> {
        let mut hash: u64 = 0xcbf29ce484222325;
        for byte in sid.as_bytes() {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        &self.shards[(hash as usize) & (SESSION_SHARDS - 1)]
    }

    pub(crate) fn insert(&self, sid: &str, session: Arc<EngineSession>) {
        self.shard(sid)
            .write()
            .expect("engine sessions poisoned")
            .insert(sid.to_owned(), session);
    }

    pub(crate) fn get(&self, sid: &str) -> Option<Arc<EngineSession>> {
        self.shard(sid)
            .read()
            .expect("engine sessions poisoned")
            .get(sid)
            .cloned()
    }

    pub(crate) fn remove(&self, sid: &str) -> Option<Arc<EngineSession>> {
        self.shard(sid)
            .write()
            .expect("engine sessions poisoned")
            .remove(sid)
    }

    pub(crate) fn drain(&self) -> Vec<Arc<EngineSession>> {
        let mut out = Vec::new();
        for shard in &self.shards {
            out.extend(
                shard
                    .write()
                    .expect("engine sessions poisoned")
                    .drain()
                    .map(|(_, session)| session),
            );
        }
        out
    }

    pub(crate) fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.read().expect("engine sessions poisoned").len())
            .sum()
    }
}

#[doc(hidden)]
pub struct ServerInner {
    pub opts: ServerOptions,
    pub adapter: Arc<dyn Adapter>,
    /// Runtime counters (relaxed atomics).
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) max_inbound_bytes: usize,
    pub(crate) max_outbound_bytes: usize,
    pub(crate) max_pending_acks: usize,
    pub(crate) ws_read_buffer_size: usize,
    pub(crate) ws_write_buffer_size: usize,
    pub(crate) ws_write_batch_bytes: usize,
    pub(crate) http_compression: bool,
    pub(crate) max_recovery_replay_bytes: usize,
    pub(crate) max_recovery_replay_packets: usize,
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) max_pending_cluster_requests: usize,
    /// Pre-parsed `Access-Control-Allow-Origin` header value.
    pub(crate) cors_header: Option<axum::http::header::HeaderValue>,
    /// Preformatted remainder of the Engine.IO `open` JSON after `"sid":"<sid>`: every
    /// handshake appends it to the sid in one allocation instead of re-serializing JSON.
    pub(crate) open_payload_suffix: Box<str>,
    pub(crate) namespaces: RwLock<FastHashMap<String, Namespace>>,
    pub(crate) dynamic_namespaces: RwLock<Vec<(Regex, Namespace)>>,
    pub(crate) engine_sessions: SessionShards,
    pub(crate) server_handlers: RwLock<FastHashMap<String, Vec<ServerEventHandler>>>,
    pub(crate) new_namespace_handlers: RwLock<Vec<NewNamespaceHandler>>,
    pub(crate) closed: AtomicBool,
    /// Next compact slot id handed to an Engine.IO session for the shared ping driver.
    pub(crate) next_ping_slot: AtomicU64,
    /// Commands for the shared ping driver task.
    pub(crate) ping_tx: mpsc::UnboundedSender<PingCommand>,
    /// Cached main namespace: adapter/local paths that address the default namespace skip
    /// the namespace registry read lock and hash lookup.
    pub(crate) root: OnceLock<Namespace>,
}

thread_local! {
    /// Reused recipient buffer for local broadcasts: matching sockets are collected into
    /// this thread-local `Vec` instead of allocating a fresh one per broadcast. Nested or
    /// re-entrant calls fall back to a temporary `Vec`.
    static BROADCAST_SCRATCH: RefCell<Vec<Socket>> = const { RefCell::new(Vec::new()) };
}

impl ServerInner {
    /// Run `f` with the local sockets of namespace `nsp` matching `flags`, using the
    /// thread-local scratch buffer. The namespace read locks are released before `f` runs,
    /// so callbacks may safely acquire namespace locks (for example `join_many`).
    fn with_local_targets(&self, nsp: &str, flags: &BroadcastFlags, f: impl FnOnce(&[Socket])) {
        let Some(namespace) = self.existing_namespace(nsp) else {
            return;
        };
        self.with_namespace_targets(&namespace, flags, f);
    }

    fn with_namespace_targets(
        &self,
        namespace: &Namespace,
        flags: &BroadcastFlags,
        f: impl FnOnce(&[Socket]),
    ) {
        BROADCAST_SCRATCH.with(|scratch| {
            if let Ok(mut targets) = scratch.try_borrow_mut() {
                namespace.matching_sockets_into(flags, &mut targets);
                if !targets.is_empty() {
                    f(&targets);
                }
                // Release the `Socket` (`Arc`) references immediately after delivery while
                // keeping the `Vec` allocation for the next broadcast on this thread.
                targets.clear();
            } else {
                let mut targets = Vec::new();
                namespace.matching_sockets_into(flags, &mut targets);
                if !targets.is_empty() {
                    f(&targets);
                }
                targets.clear();
            }
        });
    }

    fn deliver_broadcast_targets(
        &self,
        encoded: &EncodedPacket,
        flags: &BroadcastFlags,
        targets: &[Socket],
    ) {
        let started = std::time::Instant::now();
        self.metrics.add_events_emitted(targets.len() as u64);
        let offset = encoded.recovery_offset_arc();
        for socket in targets {
            // Resolve the engine once: volatile filtering and delivery share the same
            // `Weak<EngineSession>` upgrade instead of doing it twice per recipient.
            let Some(engine) = socket.client().engine() else {
                continue;
            };
            let delivered = if flags.volatile {
                // Writable check and enqueue share one session lock acquisition.
                engine.send_encoded_volatile(encoded)
            } else {
                engine.send_encoded(encoded)
            };
            // Only advance the socket's cursor when this offset was actually queued. A
            // dropped volatile frame must not make a later non-recoverable event advertise
            // an offset the client never received.
            if delivered && let Some(offset) = offset.as_ref() {
                socket.set_last_recovery_offset(offset);
            }
        }
        self.metrics.record_broadcast_duration(started.elapsed());
    }

    /// Return the shared recovery cursor when every target has one and they are all equal.
    fn shared_recovery_cursor(targets: &[Socket]) -> Option<Arc<String>> {
        let first_guard = targets.first()?.last_recovery_offset_guard();
        let first = first_guard.as_ref()?;
        if targets.iter().skip(1).all(|socket| {
            let guard = socket.last_recovery_offset_guard();
            guard
                .as_ref()
                .is_some_and(|offset| Arc::ptr_eq(offset, first) || offset == first)
        }) {
            Some(Arc::clone(first))
        } else {
            None
        }
    }

    /// Deliver an event frame to local targets while preserving each recipient's last valid
    /// recovery cursor: frames whose final argument is a string would otherwise overwrite
    /// the official client's `_lastOffset` with that string payload. Targets with a known
    /// cursor receive a copy with the cursor appended as a trailing string argument; frames
    /// are cached per distinct cursor so a room full of clients sharing an offset encodes once.
    fn deliver_broadcast_targets_preserving_cursor(
        &self,
        base: &EncodedPacket,
        flags: &BroadcastFlags,
        targets: &[Socket],
    ) {
        let started = std::time::Instant::now();
        self.metrics.add_events_emitted(targets.len() as u64);
        // Most targets share the broadcaster's latest cursor. Keep one inline
        // (offset, packet) cache and only allocate a HashMap once a second distinct cursor
        // appears, avoiding per-broadcast map allocation and hashing in the common case.
        let mut last: Option<(Arc<String>, EncodedPacket)> = None;
        let mut by_offset: Option<FastHashMap<Arc<String>, EncodedPacket>> = None;
        for socket in targets {
            let Some(engine) = socket.client().engine() else {
                continue;
            };
            // Borrow the cursor guard for lookup/compare; only clone the `Arc` when a new
            // stamped frame cache entry is actually created.
            let cursor_guard = socket.last_recovery_offset_guard();
            let encoded: &EncodedPacket = match cursor_guard.as_ref() {
                None => base,
                Some(offset) => {
                    if last
                        .as_ref()
                        .is_some_and(|(cached, _)| Arc::ptr_eq(cached, offset))
                    {
                        &last.as_ref().expect("checked above").1
                    } else if let Some(map) = by_offset.as_mut() {
                        if let Some(packet) = map.get(offset) {
                            packet
                        } else {
                            let packet = base.stamped_copy(offset.as_str());
                            map.insert(Arc::clone(offset), packet);
                            map.get(offset).expect("inserted above")
                        }
                    } else if let Some((cached_offset, cached_packet)) = last.take() {
                        let mut map: FastHashMap<Arc<String>, EncodedPacket> =
                            FastHashMap::default();
                        map.insert(cached_offset, cached_packet);
                        let packet = base.stamped_copy(offset.as_str());
                        map.insert(Arc::clone(offset), packet);
                        by_offset = Some(map);
                        by_offset
                            .as_ref()
                            .and_then(|map| map.get(offset))
                            .expect("inserted above")
                    } else {
                        last = Some((Arc::clone(offset), base.stamped_copy(offset.as_str())));
                        &last.as_ref().expect("inserted above").1
                    }
                }
            };
            if flags.volatile {
                engine.send_encoded_volatile(encoded);
            } else {
                engine.send_encoded(encoded);
            }
        }
        self.metrics.record_broadcast_duration(started.elapsed());
    }

    /// Deliver a structured packet locally, preserving recovery cursors for event packets
    /// that are not stored in recovery history (used by cluster `.local()` packets).
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) fn local_broadcast_packet(
        &self,
        nsp: &str,
        packet: &Packet,
        flags: &BroadcastFlags,
    ) {
        let ends_with_string_arg = packet.packet_type == crate::packet::PacketType::Event
            && packet.id.is_none()
            && packet
                .data
                .as_array()
                .and_then(|fields| fields.last())
                .is_some_and(Value::is_string);
        if self.opts.connection_state_recovery.is_some() && ends_with_string_arg {
            // Encode only when there are matching local targets, avoiding wasted work on
            // empty rooms. When every target shares one cursor, encode it once directly
            // instead of copying the frame per recipient.
            self.with_local_targets(nsp, flags, |targets| {
                if let Some(cursor) = Self::shared_recovery_cursor(targets) {
                    if let Ok(frame) = packet.encode_frame_with(None, Some(cursor.as_str())) {
                        let encoded = EncodedPacket::new(frame);
                        self.deliver_broadcast_targets(&encoded, flags, targets);
                    }
                } else if let Ok(frame) = packet.encode_frame_with(None, None) {
                    let base = EncodedPacket::new(frame);
                    self.deliver_broadcast_targets_preserving_cursor(&base, flags, targets);
                }
            });
            return;
        }
        self.local_broadcast(nsp, packet, flags, None);
    }

    /// Deliver a packet to the local sockets selected by `flags`.
    ///
    /// The packet is encoded once (optionally with a recovery `offset` appended at encode
    /// time, without cloning the packet) and the same [`EncodedPacket`] is shared by every
    /// target. Recipients are collected into a reused thread-local buffer.
    /// Encode a packet and deliver it to the local matching sockets. Kept for the legacy
    /// structured-packet path of the Redis Streams adapter; the in-process adapter uses
    /// [`Self::local_broadcast_encoded`] / [`Self::local_broadcast_event`] directly.
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) fn local_broadcast(
        &self,
        nsp: &str,
        packet: &Packet,
        flags: &BroadcastFlags,
        offset: Option<&str>,
    ) {
        self.with_local_targets(nsp, flags, |targets| {
            let Some(encoded) = EncodedPacket::encode(packet, None, offset) else {
                return;
            };
            self.deliver_broadcast_targets(&encoded, flags, targets);
        });
    }

    /// Deliver an already encoded frame to the local sockets selected by `flags`.
    pub(crate) fn local_broadcast_encoded(
        &self,
        nsp: &str,
        encoded: &EncodedPacket,
        flags: &BroadcastFlags,
    ) {
        self.with_local_targets(nsp, flags, |targets| {
            self.deliver_broadcast_targets(encoded, flags, targets);
        });
    }

    /// Collect local targets once and encode only when at least one target matches.
    ///
    /// Used by the in-process adapter for broadcasts without recovery history: an empty room
    /// skips frame encoding entirely, and a non-empty room avoids the separate pre-scan that
    /// `local_has_targets` would otherwise perform before delivery.
    pub(crate) fn local_broadcast_encoded_lazy<E>(
        &self,
        nsp: &str,
        flags: &BroadcastFlags,
        make: impl FnOnce() -> Result<EncodedPacket, E>,
    ) -> Result<(), E> {
        let mut result = Ok(());
        self.with_local_targets(nsp, flags, |targets| match make() {
            Ok(encoded) => self.deliver_broadcast_targets(&encoded, flags, targets),
            Err(error) => result = Err(error),
        });
        result
    }

    /// Encode an EVENT directly from its event name and arguments and deliver it locally
    /// (used by `.local()` broadcasts and the frame path of the cluster adapters).
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) fn local_broadcast_event(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: &BroadcastFlags,
        offset: Option<&str>,
    ) -> Result<(), Error> {
        let Some(namespace) = self.existing_namespace(nsp) else {
            return Ok(());
        };
        self.local_broadcast_event_in(&namespace, event, args, flags, offset)
    }

    /// Encode an EVENT directly from its event name and arguments and deliver it locally
    /// using a namespace handle that is already resolved (no registry lookup).
    pub(crate) fn local_broadcast_event_in(
        &self,
        namespace: &Namespace,
        event: &str,
        args: Vec<Arg>,
        flags: &BroadcastFlags,
        offset: Option<&str>,
    ) -> Result<(), Error> {
        let nsp = namespace.name();
        if offset.is_none()
            && self.opts.connection_state_recovery.is_some()
            && args.last().is_none_or(Arg::is_string)
        {
            // Local-only events never enter recovery history. Preserve each recipient's
            // last valid cursor by appending it after the trailing string argument. Encode
            // inside the target closure so empty rooms do no work, and when every target
            // shares the same cursor encode that cursor directly instead of copying base per
            // recipient.
            let mut result = Ok(());
            self.with_namespace_targets(namespace, flags, |targets| {
                let shared = Self::shared_recovery_cursor(targets);
                let encoded = match shared.as_ref() {
                    Some(cursor) => crate::packet::encode_event_frame(
                        nsp,
                        event,
                        args,
                        None,
                        Some(cursor.as_str()),
                    )
                    .map(EncodedPacket::new),
                    None => crate::packet::encode_event_frame(nsp, event, args, None, None)
                        .map(EncodedPacket::new),
                };
                match encoded {
                    Ok(encoded) if shared.is_some() => {
                        self.deliver_broadcast_targets(&encoded, flags, targets);
                    }
                    Ok(base) => {
                        self.deliver_broadcast_targets_preserving_cursor(&base, flags, targets);
                    }
                    Err(error) => result = Err(error),
                }
            });
            return result;
        }
        let mut result = Ok(());
        self.with_namespace_targets(namespace, flags, |targets| {
            match crate::packet::encode_event_frame(nsp, event, args, None, offset) {
                Ok(frame) => {
                    let encoded = EncodedPacket::with_offset(frame, offset);
                    self.deliver_broadcast_targets(&encoded, flags, targets);
                }
                Err(error) => result = Err(error),
            }
        });
        result
    }

    /// Look up the namespace an incoming CONNECT refers to. Returns `None` for a namespace
    /// that neither exists nor matches a regex namespace.
    ///
    /// The returned guard pins a dynamic namespace for the duration of the handshake; it is
    /// created while the registry lock is held, so a concurrent reclaim of a namespace whose
    /// last socket just left cannot race with the lookup.
    pub(crate) fn namespace_for(&self, name: &str) -> Option<(Namespace, PendingNamespaceGuard)> {
        if name == "/"
            && let Some(root) = self.root.get()
        {
            let guard = root.pin_pending();
            return Some((root.clone(), guard));
        }
        if let Some(namespace) = self
            .namespaces
            .read()
            .expect("namespaces poisoned")
            .get(name)
        {
            let guard = namespace.pin_pending();
            return Some((namespace.clone(), guard));
        }
        let template = {
            let dynamic = self
                .dynamic_namespaces
                .read()
                .expect("dynamic namespaces poisoned");
            let mut matched: Option<(usize, Namespace)> = None;
            for (regex, namespace) in dynamic.iter() {
                if let Some(found) = regex.find(name) {
                    let covers_whole = found.start() == 0 && found.end() == name.len();
                    if covers_whole
                        && matched
                            .as_ref()
                            .is_none_or(|(len, _)| found.end() - found.start() > *len)
                    {
                        matched = Some((found.end() - found.start(), namespace.clone()));
                    }
                }
            }
            matched.map(|(_, namespace)| namespace)
        }?;
        let namespace = {
            let mut namespaces = self.namespaces.write().expect("namespaces poisoned");
            if let Some(existing) = namespaces.get(name) {
                let guard = existing.pin_pending();
                return Some((existing.clone(), guard));
            }
            // Namespace::from_template needs an &Arc<ServerInner>; build it via the
            // template's own server pointer.
            let server = template.inner.server.upgrade()?;
            let created = Namespace::from_template(name, &template, &server);
            namespaces.insert(name.to_owned(), created.clone());
            let guard = created.pin_pending();
            (created, guard)
        };
        self.fire_new_namespace(namespace.0.clone());
        Some(namespace)
    }

    /// Look up an already-existing namespace for the synchronous connect fast path.
    ///
    /// Returns `None` when the namespace still needs dynamic creation or has connection
    /// middlewares; those connections take the async handshake path.
    pub(crate) fn inline_connect_namespace(
        &self,
        name: &str,
    ) -> Option<(Namespace, PendingNamespaceGuard)> {
        if name == "/"
            && let Some(root) = self.root.get()
        {
            if root.has_middlewares() {
                return None;
            }
            return Some((root.clone(), root.pin_pending()));
        }
        let namespaces = self.namespaces.read().expect("namespaces poisoned");
        let namespace = namespaces.get(name)?;
        if namespace.has_middlewares() {
            return None;
        }
        Some((namespace.clone(), namespace.pin_pending()))
    }

    pub(crate) fn fire_new_namespace(&self, namespace: Namespace) {
        let handlers = self
            .new_namespace_handlers
            .read()
            .expect("new namespace handlers poisoned")
            .clone();
        for handler in handlers {
            let namespace = namespace.clone();
            tokio::spawn(async move { handler(namespace).await });
        }
    }

    pub(crate) fn create_engine_session(
        self: &Arc<Self>,
        handshake: Handshake,
    ) -> Arc<EngineSession> {
        let session = EngineSession::new(self, handshake);
        Metrics::inc(&self.metrics.connections_total);
        Metrics::inc(&self.metrics.connections_active);
        let slot = self.next_ping_slot.fetch_add(1, Ordering::Relaxed);
        session.ping_slot.store(slot, Ordering::Relaxed);
        self.engine_sessions
            .insert(&session.sid, Arc::clone(&session));
        let _ = self.ping_tx.send(PingCommand::Register {
            slot,
            session: Arc::downgrade(&session),
        });
        session
    }

    pub(crate) fn remove_engine_session(&self, sid: &str, slot: u64) {
        self.engine_sessions.remove(sid);
        Metrics::dec(&self.metrics.connections_active);
        let _ = self.ping_tx.send(PingCommand::Remove { slot });
    }

    /// Dispatch a packet received from an Engine.IO session.
    pub(crate) fn on_engine_packet(
        self: &Arc<Self>,
        session: &Arc<EngineSession>,
        packet: EnginePacket,
    ) {
        match packet {
            EnginePacket::Message(text) => session.client.on_engine_text(&text),
            EnginePacket::MessageBinary(bytes) => session.client.on_engine_binary(bytes),
            EnginePacket::Ping(data) => session.send(EnginePacket::Pong(data)),
            EnginePacket::Pong(_) => session.on_pong(),
            EnginePacket::Close => session.close("transport close"),
            EnginePacket::Open(_)
            | EnginePacket::EncodedMessage(_)
            | EnginePacket::EncodedBinary(_)
            | EnginePacket::Upgrade
            | EnginePacket::Noop => {}
        }
    }

    /// The Engine.IO session closed: close every namespace socket living on it.
    pub(crate) fn on_engine_close(
        self: &Arc<Self>,
        session: &Arc<EngineSession>,
        reason: &'static str,
    ) {
        let _ = self;
        session.client.on_engine_close(reason);
    }

    /// Close one namespace socket.
    ///
    /// `persist_recovery` is true only for recoverable disconnect reasons; `reason` is the
    /// Socket.IO disconnect reason reported to listeners.
    pub(crate) async fn close_socket(
        self: &Arc<Self>,
        socket: Socket,
        reason: &'static str,
        persist_recovery: bool,
        remove_from_client: bool,
    ) {
        let inner = &socket.inner;
        if !inner.connected.swap(false, Ordering::AcqRel) {
            return;
        }
        Metrics::dec(&self.metrics.sockets_active);
        // Stop accepting new inbound events for this socket.
        socket.close_event_loop();
        // `disconnecting` fires while the socket still knows its rooms.
        socket.emit_lifecycle("disconnecting", reason).await;

        // Persist the recovery session before rooms are cleared.
        if persist_recovery
            && let Some(recovery) = &self.opts.connection_state_recovery
            && recovery.max_disconnection_duration > Duration::ZERO
            && let Some(pid) = &inner.pid
        {
            let rooms: Vec<String> = inner
                .rooms
                .read()
                .expect("socket rooms poisoned")
                .iter()
                .map(|room| room.to_string())
                .collect();
            let stored = StoredSession {
                sid: inner.id.to_string(),
                rooms,
                data: socket.data(),
            };
            if let Err(error) = self.adapter.persist_session(pid, stored).await {
                tracing::warn!(%error, "failed to persist recovery session");
            }
        }

        // Resolve the namespace once for the whole teardown (used for room removal, the
        // disconnect listeners and dynamic-namespace reclamation).
        let namespace = socket.namespace();
        if let Some(namespace) = &namespace {
            namespace.remove_socket(&socket);
        }
        if remove_from_client {
            socket.client().remove_socket(&inner.nsp);
        }
        {
            // Serialize the final clear with any concurrent join/leave on this socket.
            let _room_guard = inner.room_ops.lock().expect("socket room ops poisoned");
            inner.rooms.write().expect("socket rooms poisoned").clear();
        }
        socket.drop_pending_acks();

        socket.emit_lifecycle("disconnect", reason).await;
        // Dynamic (regex) namespaces only live as long as they have sockets or pending
        // connections; reclaim them once the last socket is gone.
        if let Some(namespace) = &namespace {
            self.maybe_reclaim_namespace(namespace);
        }
    }

    /// Remove a dynamic namespace from the registry once it has no sockets and no connection
    /// is currently being established for it. Static namespaces are never removed.
    pub(crate) fn maybe_reclaim_namespace(&self, namespace: &Namespace) {
        if !namespace.inner.dynamic {
            return;
        }
        let mut namespaces = self.namespaces.write().expect("namespaces poisoned");
        let Some(existing) = namespaces.get(namespace.inner.name.as_ref()) else {
            return;
        };
        if !Arc::ptr_eq(&existing.inner, &namespace.inner) {
            return;
        }
        if existing.inner.pending.load(Ordering::SeqCst) > 0 {
            return;
        }
        let empty = existing
            .inner
            .sockets
            .read()
            .expect("namespace poisoned")
            .is_empty();
        if empty {
            namespaces.remove(namespace.inner.name.as_ref());
            tracing::debug!(nsp = %namespace.inner.name.as_ref(), "dynamic namespace reclaimed");
        }
    }

    fn existing_namespace(&self, nsp: &str) -> Option<Namespace> {
        if nsp == "/"
            && let Some(root) = self.root.get()
        {
            return Some(root.clone());
        }
        self.namespaces
            .read()
            .expect("namespaces poisoned")
            .get(nsp)
            .cloned()
    }

    /// Shared namespace name for history rows: avoids allocating a fresh `String` per
    /// recorded broadcast when the namespace is registered.
    pub(crate) fn shared_namespace_name(&self, nsp: &str) -> Arc<str> {
        match self.existing_namespace(nsp) {
            Some(namespace) => Arc::clone(&namespace.inner.name),
            None => Arc::from(nsp),
        }
    }

    /// Whether any local socket matches `flags` in namespace `nsp`. Used by the Redis ACK
    /// fast-path that skips waiter registration when this node has no matching socket.
    #[cfg(any(feature = "redis-stream", test))]
    #[cfg(feature = "redis-stream")]
    pub(crate) fn local_has_targets(&self, nsp: &str, flags: &BroadcastFlags) -> bool {
        let Some(namespace) = self.existing_namespace(nsp) else {
            return false;
        };
        namespace.has_matching_socket(flags)
    }

    /// Deliver a packet to the local sockets selected by `flags` and wait for the
    /// acknowledgements of every one of them.
    pub(crate) async fn local_broadcast_with_ack(
        self: &Arc<Self>,
        nsp: &str,
        packet: &Packet,
        flags: &BroadcastFlags,
        timeout: Duration,
    ) -> crate::adapter::AckResponses {
        let mut out = crate::adapter::AckResponses::default();
        let Some(namespace) = self.existing_namespace(nsp) else {
            return out;
        };
        let targets = namespace.matching_sockets(flags);
        if targets.is_empty() {
            return out;
        }
        // Wait for every socket concurrently with one shared deadline instead of one timer per
        // socket. The packet payload is encoded once into a template; each recipient only
        // stamps its own acknowledgement id. Completed responses keep target order; socket
        // ids are only allocated for timed-out targets.
        use futures_util::stream::{FuturesUnordered, StreamExt};

        let template = match crate::packet::AckTemplate::new(packet) {
            Ok(template) => template,
            Err(error) => {
                tracing::error!(%error, "failed to encode broadcast acknowledgement packet");
                out.timed_out
                    .extend(targets.into_iter().map(|socket| socket.id().to_owned()));
                return out;
            }
        };
        let mut settled: Vec<Option<Result<Vec<Arg>, ()>>> = targets.iter().map(|_| None).collect();
        let mut in_flight = FuturesUnordered::new();
        for (index, socket) in targets.iter().enumerate() {
            match socket.start_template_ack(&template) {
                Ok(wait) => {
                    in_flight.push(async move { (index, wait.wait().await) });
                }
                Err(()) => settled[index] = Some(Err(())),
            }
        }
        if !in_flight.is_empty() {
            let sleep = tokio::time::sleep(timeout);
            tokio::pin!(sleep);
            while !in_flight.is_empty() {
                tokio::select! {
                    biased;
                    Some((index, result)) = in_flight.next() => {
                        settled[index] = Some(result);
                    }
                    _ = &mut sleep => break,
                }
            }
        }
        // Dropping `in_flight` here drops every still-pending `AckWait`; their guards remove
        // the pending acknowledgement entries and update the pending gauge.
        drop(in_flight);
        for (index, result) in settled.into_iter().enumerate() {
            match result {
                Some(Ok(args)) => out.responses.push(args),
                _ => out.timed_out.push(targets[index].id().to_owned()),
            }
        }
        out
    }

    pub(crate) fn local_fetch_sockets(
        &self,
        nsp: &str,
        flags: &BroadcastFlags,
    ) -> Vec<RemoteSocket> {
        let mut out = Vec::new();
        self.with_local_targets(nsp, flags, |targets| {
            out.reserve(targets.len());
            for socket in targets {
                out.push(RemoteSocket {
                    id: socket.id().to_owned(),
                    rooms: socket.rooms().into_iter().collect(),
                    data: socket.data(),
                    handshake: socket.handshake().clone(),
                });
            }
        });
        out
    }

    pub(crate) fn local_sockets_join(&self, nsp: &str, flags: &BroadcastFlags, rooms: &[String]) {
        self.with_local_targets(nsp, flags, |targets| {
            for socket in targets {
                socket.join_many(rooms);
            }
        });
    }

    pub(crate) fn local_sockets_leave(&self, nsp: &str, flags: &BroadcastFlags, rooms: &[String]) {
        self.with_local_targets(nsp, flags, |targets| {
            for socket in targets {
                socket.leave_many(rooms);
            }
        });
    }

    pub(crate) async fn local_disconnect_sockets(
        &self,
        nsp: &str,
        flags: &BroadcastFlags,
        close: bool,
    ) {
        let Some(namespace) = self.existing_namespace(nsp) else {
            return;
        };
        let targets = namespace.matching_sockets(flags);
        // Disconnecting may persist a recovery session per socket (a Redis round trip each):
        // run them concurrently instead of one after another.
        futures_util::future::join_all(targets.iter().map(|socket| socket.disconnect(close))).await;
    }

    /// Run the local `serverSideEmit` listeners.
    #[allow(dead_code)]
    pub(crate) fn local_server_side_emit(&self, event: &str, args: Vec<Arg>, ack: Option<Ack>) {
        let handlers = self
            .server_handlers
            .read()
            .expect("server handlers poisoned")
            .get(event)
            .cloned()
            .unwrap_or_default();
        let total = handlers.len();
        let mut args = Some(args);
        let mut ack = Some(ack);
        for (index, handler) in handlers.into_iter().enumerate() {
            let last = index + 1 == total;
            let payload = ServerEvent {
                event: event.to_owned(),
                args: if last {
                    args.take().unwrap_or_default()
                } else {
                    args.as_ref().cloned().unwrap_or_default()
                },
                ack: if last {
                    ack.take().unwrap_or(None)
                } else {
                    ack.as_ref().cloned().unwrap_or(None)
                },
            };
            tokio::spawn(async move {
                handler(payload).await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(not(feature = "msgpack"))]
    use serde_json::json;

    #[tokio::test]
    async fn metrics_track_connections_sockets_broadcasts_and_disconnects() {
        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        #[cfg(not(feature = "msgpack"))]
        session.client.on_engine_text("0");
        #[cfg(feature = "msgpack")]
        {
            let frame = Packet::connect("/", serde_json::Value::Null)
                .encode_frame_with(None, None)
                .unwrap();
            match frame {
                crate::packet::EncodedFrame::Binary(bytes) => {
                    session.client.on_engine_binary(bytes)
                }
                crate::packet::EncodedFrame::Text { .. } => {
                    panic!("msgpack must use binary frames")
                }
            }
        }
        let socket = session.client.socket("/").expect("root socket connected");

        let snapshot = server.metrics();
        assert_eq!(snapshot.connections_total, 1);
        assert_eq!(snapshot.connections_active, 1);
        assert_eq!(snapshot.sockets_total, 1);
        assert_eq!(snapshot.sockets_active, 1);
        assert_eq!(snapshot.events_received, 0);

        server
            .emit("hello", vec![Arg::Json(serde_json::json!("world"))])
            .await
            .unwrap();
        let snapshot = server.metrics();
        assert_eq!(snapshot.broadcasts_total, 1);
        assert_eq!(snapshot.events_emitted, 1);
        assert!(
            snapshot
                .to_prometheus()
                .contains("laravel_socketio_broadcasts_total 1")
        );

        // Client events increment events_received through the fast path.
        #[cfg(not(feature = "msgpack"))]
        session.client.on_engine_text("2[\"ping\",1]");
        #[cfg(feature = "msgpack")]
        {
            let frame = Packet::event(
                "/",
                vec![
                    Arg::Json(serde_json::json!("ping")),
                    Arg::Json(serde_json::json!(1)),
                ],
                None,
            )
            .encode_frame_with(None, None)
            .unwrap();
            match frame {
                crate::packet::EncodedFrame::Binary(bytes) => {
                    session.client.on_engine_binary(bytes)
                }
                crate::packet::EncodedFrame::Text { .. } => {
                    panic!("msgpack must use binary frames")
                }
            }
        }
        assert_eq!(server.metrics().events_received, 1);

        // Disconnecting the Engine.IO session closes the socket asynchronously.
        session.close("transport close");
        for _ in 0..200 {
            if server.metrics().sockets_active == 0 && server.metrics().connections_active == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        let snapshot = server.metrics();
        assert_eq!(snapshot.connections_active, 0);
        assert_eq!(snapshot.sockets_active, 0);
        assert_eq!(snapshot.sockets_total, 1);
        assert!(socket.id().len() >= 16);
        server.close().await;
    }

    #[tokio::test]
    async fn broadcast_scratch_releases_socket_references_after_delivery() {
        let server = Server::builder().build().await;
        let mut sessions = Vec::new();
        let mut weak = Vec::new();
        for _ in 0..100 {
            let session = server.inner.create_engine_session(Handshake::default());
            #[cfg(not(feature = "msgpack"))]
            session.client.on_engine_text("0");
            #[cfg(feature = "msgpack")]
            {
                let frame = Packet::connect("/", serde_json::Value::Null)
                    .encode_frame_with(None, None)
                    .unwrap();
                match frame {
                    crate::packet::EncodedFrame::Binary(bytes) => {
                        session.client.on_engine_binary(bytes)
                    }
                    crate::packet::EncodedFrame::Text { .. } => {
                        panic!("msgpack must use binary frames")
                    }
                }
            }
            let socket = session.client.socket("/").expect("root socket connected");
            weak.push(Arc::downgrade(&socket.inner));
            drop(socket);
            sessions.push(session);
        }
        assert_eq!(server.metrics().sockets_active, 100);
        server
            .emit("tick", vec![Arg::from(1)])
            .await
            .expect("broadcast succeeds");
        for session in &sessions {
            session.close("transport close");
        }
        for _ in 0..500 {
            if server.metrics().sockets_active == 0
                && server.metrics().connections_active == 0
                && weak.iter().all(|socket| socket.upgrade().is_none())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(server.metrics().sockets_active, 0);
        assert_eq!(
            weak.iter()
                .filter(|socket| socket.upgrade().is_some())
                .count(),
            0,
            "the thread-local broadcast scratch must not retain disconnected sockets"
        );
        server.close().await;
    }

    #[tokio::test]
    async fn read_buffer_and_recovery_limits_are_configurable() {
        let server = Server::builder().build().await;
        assert_eq!(
            server.inner.ws_read_buffer_size,
            DEFAULT_WS_READ_BUFFER_SIZE
        );
        assert_eq!(
            server.inner.ws_write_buffer_size,
            DEFAULT_WS_WRITE_BUFFER_SIZE
        );
        assert_eq!(
            server.inner.ws_write_batch_bytes,
            DEFAULT_WS_WRITE_BATCH_BYTES
        );
        assert_eq!(
            server.inner.max_recovery_replay_bytes,
            DEFAULT_MAX_RECOVERY_REPLAY_BYTES
        );
        assert_eq!(
            server.inner.max_recovery_replay_packets,
            DEFAULT_MAX_RECOVERY_REPLAY_PACKETS
        );
        assert_eq!(
            server.inner.max_pending_cluster_requests,
            DEFAULT_MAX_PENDING_CLUSTER_REQUESTS
        );
        server.close().await;

        let server = Server::builder()
            .ws_read_buffer_size(16 * 1024)
            .ws_write_buffer_size(4 * 1024)
            .ws_write_batch_bytes(32 * 1024)
            .max_recovery_history_entries(64)
            .max_recovery_history_bytes(128 * 1024)
            .max_recovery_replay_bytes(32 * 1024)
            .max_recovery_replay_packets(7)
            .max_pending_cluster_requests(17)
            .build()
            .await;
        assert_eq!(server.inner.ws_read_buffer_size, 16 * 1024);
        assert_eq!(server.inner.ws_write_buffer_size, 4 * 1024);
        assert_eq!(server.inner.ws_write_batch_bytes, 32 * 1024);
        assert_eq!(server.inner.max_recovery_replay_bytes, 32 * 1024);
        assert_eq!(server.inner.max_recovery_replay_packets, 7);
        assert_eq!(server.inner.max_pending_cluster_requests, 17);
        server.close().await;

        // Zero is clamped to one so the recovered CONNECT frame always fits the budget.
        let server = Server::builder()
            .max_recovery_replay_packets(0)
            .build()
            .await;
        assert_eq!(server.inner.max_recovery_replay_packets, 1);
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn broadcast_with_ack_shares_deadline_and_cleans_timed_out_pending_acks() {
        let server = Server::builder().build().await;
        let session_a = server.inner.create_engine_session(Handshake::default());
        let session_b = server.inner.create_engine_session(Handshake::default());
        session_a.client.on_engine_text("0");
        session_b.client.on_engine_text("0");
        // Drain the CONNECT responses so the next poll waits for the broadcast frame.
        let _ = session_a.poll().await.unwrap();
        let _ = session_b.poll().await.unwrap();
        let socket_b_id = session_b.client.socket("/").unwrap().id().to_owned();

        let inner = Arc::clone(&server.inner);
        let packet = Packet::event("/", vec![Arg::from("q")], None);
        let flags = BroadcastFlags::default();
        let broadcast = tokio::spawn(async move {
            inner
                .local_broadcast_with_ack("/", &packet, &flags, Duration::from_millis(80))
                .await
        });

        let payload_a = tokio::time::timeout(Duration::from_secs(1), session_a.poll())
            .await
            .expect("poll a timed out")
            .unwrap();
        let payload_b = tokio::time::timeout(Duration::from_secs(1), session_b.poll())
            .await
            .expect("poll b timed out")
            .unwrap();
        fn ack_id(payload: &str) -> u64 {
            let rest = payload
                .strip_prefix("42")
                .unwrap_or_else(|| panic!("unexpected broadcast frame: {payload:?}"));
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            digits.parse().expect("broadcast ack id")
        }
        // Only socket A acknowledges; socket B's pending ack must time out on the shared
        // deadline and be removed by its AckGuard.
        session_a
            .client
            .on_engine_text(&format!("3{}[\"ok\"]", ack_id(&payload_a)));
        let _ = payload_b;

        let responses = broadcast.await.expect("broadcast task panicked");
        assert_eq!(responses.responses.len(), 1);
        assert!(matches!(&responses.responses[0][0], Arg::Json(v) if v == "ok"));
        assert_eq!(responses.timed_out, vec![socket_b_id]);
        assert_eq!(server.metrics().pending_acks, 0);
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    fn poll_event_args(payload: &str) -> Vec<Value> {
        let first = payload.split('\x1e').next().expect("poll payload");
        let json = first
            .strip_prefix("42")
            .unwrap_or_else(|| panic!("expected EVENT frame, got {first:?}"));
        serde_json::from_str(json).expect("event JSON")
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn lazy_local_broadcast_encodes_once_for_targets_and_propagates_errors() {
        use axum::extract::ws::Utf8Bytes;
        use std::sync::atomic::AtomicUsize;

        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let socket = session.client.socket("/").expect("root socket");
        socket.join("room");
        let _ = session.poll().await.unwrap();

        let flags = BroadcastFlags {
            rooms: vec!["room".to_owned()],
            ..Default::default()
        };
        let encodes = AtomicUsize::new(0);
        let result: Result<(), &'static str> =
            server.inner.local_broadcast_encoded_lazy("/", &flags, || {
                encodes.fetch_add(1, Ordering::SeqCst);
                Ok(EncodedPacket::new(crate::packet::EncodedFrame::text(
                    Utf8Bytes::from("42[\"lazy\",1]"),
                    Vec::new(),
                )))
            });
        assert!(result.is_ok());
        assert_eq!(encodes.load(Ordering::SeqCst), 1);
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert_eq!(payload, "42[\"lazy\",1]");
        assert_eq!(server.metrics().outbound_queue_bytes, 0);

        // A populated room propagates an encoder error unchanged and delivers nothing.
        let result: Result<(), &'static str> =
            server
                .inner
                .local_broadcast_encoded_lazy("/", &flags, || Err("encode failed"));
        assert_eq!(result, Err("encode failed"));
        assert_eq!(server.metrics().outbound_queue_bytes, 0);

        // An empty target set skips the encoder entirely.
        let empty_flags = BroadcastFlags {
            rooms: vec!["missing".to_owned()],
            ..Default::default()
        };
        let encodes = AtomicUsize::new(0);
        let result: Result<(), &'static str> =
            server
                .inner
                .local_broadcast_encoded_lazy("/", &empty_flags, || {
                    encodes.fetch_add(1, Ordering::SeqCst);
                    Err("must not run")
                });
        assert!(result.is_ok());
        assert_eq!(encodes.load(Ordering::SeqCst), 0);
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn local_broadcast_preserves_distinct_and_missing_recovery_cursors() {
        let server = Server::builder()
            .connection_state_recovery(Duration::from_secs(60), false)
            .build()
            .await;
        let mut sessions = Vec::new();
        let mut sockets = Vec::new();
        for _ in 0..4 {
            let session = server.inner.create_engine_session(Handshake::default());
            session.client.on_engine_text("0");
            let socket = session.client.socket("/").expect("root socket");
            socket.join("room");
            let _ = session.poll().await.unwrap();
            sessions.push(session);
            sockets.push(socket);
        }
        // Two equal cursors in distinct allocations, one different cursor, and one missing
        // cursor exercise the inline cache, the HashMap fallback, and the unstamped base frame.
        sockets[0].set_last_recovery_offset(&Arc::new("cur-a".to_owned()));
        sockets[1].set_last_recovery_offset(&Arc::new("cur-a".to_owned()));
        sockets[2].set_last_recovery_offset(&Arc::new("cur-b".to_owned()));

        let flags = BroadcastFlags {
            rooms: vec!["room".to_owned()],
            ..Default::default()
        };
        server
            .inner
            .local_broadcast_event_in(
                &server.root,
                "ev-live",
                vec![Arg::from("payload")],
                &flags,
                None,
            )
            .unwrap();

        for (index, expected) in [
            (0, json!(["ev-live", "payload", "cur-a"])),
            (1, json!(["ev-live", "payload", "cur-a"])),
            (2, json!(["ev-live", "payload", "cur-b"])),
            (3, json!(["ev-live", "payload"])),
        ] {
            let payload = tokio::time::timeout(Duration::from_secs(1), sessions[index].poll())
                .await
                .expect("poll timed out")
                .unwrap();
            assert_eq!(Value::Array(poll_event_args(&payload)), expected);
        }
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn local_broadcast_packet_uses_shared_cursor_for_equal_offsets() {
        let server = Server::builder()
            .connection_state_recovery(Duration::from_secs(60), false)
            .build()
            .await;
        let mut sessions = Vec::new();
        for _ in 0..2 {
            let session = server.inner.create_engine_session(Handshake::default());
            session.client.on_engine_text("0");
            let socket = session.client.socket("/").expect("root socket");
            socket.join("room");
            socket.set_last_recovery_offset(&Arc::new("shared-cur".to_owned()));
            let _ = session.poll().await.unwrap();
            sessions.push(session);
        }
        let flags = BroadcastFlags {
            rooms: vec!["room".to_owned()],
            ..Default::default()
        };
        let packet = Packet::event("/", crate::broadcast::event_args("pkt", ("tail",)), None);
        server.inner.local_broadcast_packet("/", &packet, &flags);
        for session in &sessions {
            let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
                .await
                .expect("poll timed out")
                .unwrap();
            assert_eq!(
                Value::Array(poll_event_args(&payload)),
                json!(["pkt", "tail", "shared-cur"])
            );
        }
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        server.close().await;
    }
}
