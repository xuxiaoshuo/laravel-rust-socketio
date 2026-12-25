//! The Socket.IO `Socket` — one client connection to one namespace.

use std::collections::VecDeque;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use arc_swap::ArcSwapOption;
use compact_str::CompactString;
use serde_json::Value;
use tokio::sync::{Notify, oneshot};

use crate::adapter::BroadcastFlags;
use crate::arg::{Ack, Arg, Handshake, IntoArgs, IntoRooms};
use crate::broadcast::Broadcast;
use crate::client::Client;
use crate::error::Error;
use crate::namespace::{Namespace, NamespaceHandlerRegistry, NamespaceInner};
use crate::packet::Packet;
use crate::server::ServerInner;
use crate::util::{FastHashMap, FastHashSet};

/// Boxed future returned by event handlers.
pub type EventFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A socket / namespace event listener: `(socket, args, ack)`.
pub type EventHandler = Arc<dyn Fn(Socket, Vec<Arg>, Option<Ack>) -> EventFuture + Send + Sync>;

/// Marker type: handler takes `(Socket, Vec<Arg>, Option<Ack>)`.
pub struct On3;
/// Marker type: handler takes `(Socket, Vec<Arg>)`.
pub struct On2;
/// Marker type: handler takes `(Socket)`.
pub struct On1;

/// A catch-all inbound event listener (`socket.onAny`): `(socket, event, args, ack)`.
pub type AnyEventHandler =
    Arc<dyn Fn(Socket, String, Vec<Arg>, Option<Ack>) -> EventFuture + Send + Sync>;

/// A catch-all outbound listener (`socket.onAnyOutgoing`): `(socket, event, args)`.
pub type AnyOutgoingHandler = Arc<dyn Fn(Socket, String, Vec<Arg>) -> EventFuture + Send + Sync>;

/// Marker type: any-event handler takes `(Socket, String, Vec<Arg>, Option<Ack>)`.
pub struct OnAny4;
/// Marker type: any-event handler takes `(Socket, String, Vec<Arg>)`.
pub struct OnAny3;
/// Marker type: any-event handler takes `(Socket, String)`.
pub struct OnAny2;
/// Marker type: any-outgoing handler takes `(Socket, String, Vec<Arg>)`.
pub struct OnAnyOutgoing3;
/// Marker type: any-outgoing handler takes `(Socket, String)`.
pub struct OnAnyOutgoing2;

/// Converts a closure into an [`AnyEventHandler`].
pub trait IntoAnyEventHandler<T> {
    /// Convert this closure into a catch-all inbound event handler.
    fn into_any_event_handler(self) -> AnyEventHandler;
}

impl<F, Fut> IntoAnyEventHandler<OnAny4> for F
where
    F: Fn(Socket, String, Vec<Arg>, Option<Ack>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_any_event_handler(self) -> AnyEventHandler {
        Arc::new(move |socket, event, args, ack| Box::pin(self(socket, event, args, ack)))
    }
}

impl<F, Fut> IntoAnyEventHandler<OnAny3> for F
where
    F: Fn(Socket, String, Vec<Arg>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_any_event_handler(self) -> AnyEventHandler {
        Arc::new(move |socket, event, args, _ack| Box::pin(self(socket, event, args)))
    }
}

impl<F, Fut> IntoAnyEventHandler<OnAny2> for F
where
    F: Fn(Socket, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_any_event_handler(self) -> AnyEventHandler {
        Arc::new(move |socket, event, _args, _ack| Box::pin(self(socket, event)))
    }
}

/// Converts a closure into an [`AnyOutgoingHandler`].
pub trait IntoAnyOutgoingHandler<T> {
    /// Convert this closure into a catch-all outbound event handler.
    fn into_any_outgoing_handler(self) -> AnyOutgoingHandler;
}

impl<F, Fut> IntoAnyOutgoingHandler<OnAnyOutgoing3> for F
where
    F: Fn(Socket, String, Vec<Arg>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_any_outgoing_handler(self) -> AnyOutgoingHandler {
        Arc::new(move |socket, event, args| Box::pin(self(socket, event, args)))
    }
}

impl<F, Fut> IntoAnyOutgoingHandler<OnAnyOutgoing2> for F
where
    F: Fn(Socket, String) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_any_outgoing_handler(self) -> AnyOutgoingHandler {
        Arc::new(move |socket, event, _args| Box::pin(self(socket, event)))
    }
}

/// Converts a closure into an [`EventHandler`].
///
/// Handlers may take three arguments `(socket, args, ack)`, two `(socket, args)` or one
/// `(socket)`; the closure returns a future.
pub trait IntoEventHandler<T> {
    /// Convert this closure into an event handler.
    fn into_event_handler(self) -> EventHandler;
}

impl<F, Fut> IntoEventHandler<On3> for F
where
    F: Fn(Socket, Vec<Arg>, Option<Ack>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_event_handler(self) -> EventHandler {
        Arc::new(move |socket, args, ack| Box::pin(self(socket, args, ack)))
    }
}

impl<F, Fut> IntoEventHandler<On2> for F
where
    F: Fn(Socket, Vec<Arg>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_event_handler(self) -> EventHandler {
        Arc::new(move |socket, args, _ack| Box::pin(self(socket, args)))
    }
}

impl<F, Fut> IntoEventHandler<On1> for F
where
    F: Fn(Socket) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_event_handler(self) -> EventHandler {
        Arc::new(move |socket, _args, _ack| Box::pin(self(socket)))
    }
}

/// A client event waiting in the socket's ordered inbound queue.
/// Estimate the logical byte size of a JSON value without serializing it.
fn json_value_bytes(value: &Value) -> usize {
    match value {
        Value::Null => 4,
        Value::Bool(_) => 5,
        Value::Number(_) => 8,
        Value::String(text) => text.len().saturating_add(2),
        Value::Array(values) => values.iter().fold(2usize, |total, value| {
            total.saturating_add(json_value_bytes(value))
        }),
        Value::Object(map) => map.iter().fold(2usize, |total, (key, value)| {
            total
                .saturating_add(key.len())
                .saturating_add(3)
                .saturating_add(json_value_bytes(value))
        }),
    }
}

/// Approximate logical byte weight of an inbound event (event name + arguments).
pub(crate) fn event_bytes(event: &str, args: &[Arg]) -> usize {
    args.iter()
        .fold(event.len().saturating_add(8), |total, arg| {
            let arg_bytes = match arg {
                Arg::Json(value) => json_value_bytes(value),
                Arg::Binary(bytes) => bytes.len(),
            };
            total.saturating_add(arg_bytes)
        })
}

pub(crate) struct InboundEvent {
    /// Inline small string: typical Socket.IO event names (<= 24 bytes on 64-bit) are
    /// queued without a heap allocation.
    event: CompactString,
    args: Vec<Arg>,
    ack: Option<Ack>,
}

/// Per-socket ordered inbound event queue. A single drain task is reused across idle
/// periods (woken via [`SocketInner::inbound_notify`]) and exits after an idle timeout, so
/// bursts of events do not spawn one task per event while idle sockets cost nothing.
pub(crate) struct InboundQueue {
    pub events: VecDeque<InboundEvent>,
    /// Logical bytes of all events currently in `events`.
    pub bytes: usize,
    /// Set once the namespace's connection listeners have finished.
    pub ready: bool,
    /// True while a drain task is running (including while it waits for new events).
    pub draining: bool,
    /// True while the drain task is parked in `inbound_notify.notified()`; enqueue only
    /// wakes the task when this is set, so bursts processed back-to-back skip the notify
    /// atomic operation for every event.
    pub waiting: bool,
    /// Set on disconnect; queued events are discarded.
    pub closed: bool,
}

/// Removes a pending acknowledgement entry when dropped, so cancelling an
/// `emit_with_ack` / `emit_packet_with_ack` future cannot leak its oneshot sender (and the
/// `pending_acks` gauge) even when the outer task is aborted or wrapped in `timeout()`.
struct AckGuard {
    inner: Arc<SocketInner>,
    id: u64,
}

impl AckGuard {
    fn register(
        inner: &Arc<SocketInner>,
        id: u64,
        tx: oneshot::Sender<Vec<Arg>>,
    ) -> Result<Self, ()> {
        {
            let mut acks = inner.acks.lock().expect("socket acks poisoned");
            if acks.len() >= inner.max_pending_acks {
                return Err(());
            }
            acks.insert(id, tx);
        }
        inner
            .client
            .metrics()
            .add_pending_acks(inner.client.metric_shard(), 1);
        Ok(Self {
            inner: Arc::clone(inner),
            id,
        })
    }
}

impl Drop for AckGuard {
    fn drop(&mut self) {
        let removed = self
            .inner
            .acks
            .lock()
            .expect("socket acks poisoned")
            .remove(&self.id)
            .is_some();
        if removed {
            self.inner
                .client
                .metrics()
                .sub_pending_acks(self.inner.client.metric_shard(), 1);
        }
    }
}

pub(crate) struct AckWait {
    rx: oneshot::Receiver<Vec<Arg>>,
    _guard: AckGuard,
}

impl AckWait {
    /// Wait for the acknowledgement. If this future is dropped (deadline elapsed on the
    /// caller's shared timer or outer cancellation), `_guard` removes the pending entry.
    pub(crate) async fn wait(self) -> Result<Vec<Arg>, ()> {
        let Self { rx, _guard } = self;
        let result = rx.await.map_err(|_| ());
        drop(_guard);
        result
    }
}

pub(crate) struct SocketInner {
    pub id: Arc<str>,
    /// Shared with the namespace and the client's non-root socket map: connecting or
    /// cloning a socket never allocates another namespace string.
    pub nsp: Arc<str>,
    /// Shared with the Engine.IO session and other namespace sockets when the CONNECT auth
    /// matches the base handshake, avoiding a per-connection clone of headers/query.
    pub handshake: Arc<Handshake>,
    pub recovered: bool,
    pub pid: Option<String>,
    pub client: Arc<Client>,
    pub namespace: Weak<NamespaceInner>,
    /// Shared namespace listener registry: dispatch never upgrades the namespace `Weak` and
    /// skips the registry lock entirely when the namespace has no event listeners.
    pub namespace_handlers: Arc<NamespaceHandlerRegistry>,
    pub server: Weak<ServerInner>,
    pub data: RwLock<Value>,
    /// Serializes every room membership mutation for this socket (connect indexing,
    /// `join_many`, `leave`/`leave_many`, disconnect cleanup) so the socket's own room set and
    /// the namespace room index always change as one atomic unit per socket.
    pub room_ops: Mutex<()>,
    pub rooms: RwLock<FastHashSet<Arc<str>>>,
    pub acks: Mutex<FastHashMap<u64, oneshot::Sender<Vec<Arg>>>>,
    pub next_ack_id: AtomicU64,
    pub connected: AtomicBool,
    /// Copy-on-write handler lists: registry updates clone the `Vec`, dispatch only clones
    /// the `Arc`. `handler_count` lets dispatch skip the handlers lock entirely when no
    /// socket-level listener has been registered.
    pub handlers: RwLock<FastHashMap<String, Arc<Vec<EventHandler>>>>,
    pub handler_count: AtomicUsize,
    /// Copy-on-write catch-all inbound/outgoing listener lists (`on_any` / `on_any_outgoing`).
    /// Their counters let the default (no catch-all listeners) path skip the lock entirely.
    pub any_handlers: RwLock<Option<Arc<Vec<AnyEventHandler>>>>,
    pub any_handler_count: AtomicUsize,
    pub any_outgoing_handlers: RwLock<Option<Arc<Vec<AnyOutgoingHandler>>>>,
    pub any_outgoing_handler_count: AtomicUsize,
    /// Last recovery offset this socket actually received (or recovered with). Events that
    /// are not part of recovery history reuse it as a trailing cursor so the official client
    /// never mistakes a string payload for its `_lastOffset`.
    last_recovery_offset: ArcSwapOption<String>,
    /// Ordered inbound event queue state.
    pub(crate) inbound: Mutex<InboundQueue>,
    /// Set on `close_event_loop` so a worker draining a local batch aborts immediately
    /// between events without re-acquiring the shared queue lock.
    pub(crate) inbound_closed: AtomicBool,
    /// Wakes the idle drain task when new events arrive or the socket closes.
    pub(crate) inbound_notify: Notify,
    /// Maximum queued inbound events before new client events are rejected.
    pub max_inbound_queue: usize,
    /// Maximum logical queued inbound bytes before new client events are rejected.
    pub max_inbound_bytes: usize,
    /// Maximum simultaneously pending acknowledgement waiters for this socket.
    pub max_pending_acks: usize,
}

impl SocketInner {
    /// Queue an event directly on the shared socket state. Taking `&Arc<Self>` lets the
    /// root-namespace fast path enqueue without cloning the `Socket` (one fewer atomic
    /// refcount bump per inbound event); a `Socket` is only materialised when the lazy
    /// drain task actually has to be spawned.
    pub(crate) fn enqueue_event_with_bytes_arc(
        self: &Arc<Self>,
        event: CompactString,
        args: Vec<Arg>,
        ack: Option<Ack>,
        bytes: usize,
    ) -> bool {
        let mut queue = self.inbound.lock().expect("socket inbound poisoned");
        if queue.closed {
            return true;
        }
        if queue.events.len() >= self.max_inbound_queue
            || queue.bytes.saturating_add(bytes) > self.max_inbound_bytes
        {
            crate::metrics::Metrics::inc(&self.client.metrics().dropped_inbound);
            return false;
        }
        queue.bytes = queue.bytes.saturating_add(bytes);
        queue.events.push_back(InboundEvent { event, args, ack });
        if !queue.ready {
            return true;
        }
        if !queue.draining {
            queue.draining = true;
            queue.waiting = false;
            drop(queue);
            Socket {
                inner: Arc::clone(self),
            }
            .spawn_inbound_drain();
        } else {
            // The drain worker re-checks the queue after every event, so a running worker
            // picks this event up without a wakeup. Only a parked worker needs a notify.
            let wake = queue.waiting;
            if wake {
                queue.waiting = false;
            }
            drop(queue);
            if wake {
                self.inbound_notify.notify_one();
            }
        }
        true
    }

    pub(crate) fn complete_ack(&self, id: u64, args: Vec<Arg>) {
        let sender = self.acks.lock().expect("socket acks poisoned").remove(&id);
        if let Some(sender) = sender {
            self.client
                .metrics()
                .sub_pending_acks(self.client.metric_shard(), 1);
            let _ = sender.send(args);
        }
    }
}

/// A Socket.IO socket: the connection of one client to one namespace.
///
/// Cloning a `Socket` is cheap; every clone refers to the same connection.
#[derive(Clone)]
pub struct Socket {
    pub(crate) inner: Arc<SocketInner>,
}

impl std::fmt::Debug for Socket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Socket")
            .field("id", &self.inner.id)
            .field("nsp", &self.inner.nsp)
            .field("connected", &self.connected())
            .finish()
    }
}

impl Socket {
    pub(crate) fn new(
        client: &Arc<Client>,
        namespace: &Namespace,
        handshake: Arc<Handshake>,
        nsp: impl Into<Arc<str>>,
        server: Weak<ServerInner>,
        pid: Option<String>,
    ) -> Self {
        let nsp = nsp.into();
        let id: Arc<str> = Arc::from(crate::util::random_id(15));
        let (max_inbound_queue, max_inbound_bytes, max_pending_acks) = server
            .upgrade()
            .map(|inner| {
                (
                    inner.opts.max_inbound_queue.max(1),
                    inner.max_inbound_bytes.max(1),
                    inner.max_pending_acks.max(1),
                )
            })
            .unwrap_or((
                1024,
                crate::server::DEFAULT_MAX_INBOUND_BYTES,
                crate::server::DEFAULT_MAX_PENDING_ACKS,
            ));
        Self {
            inner: Arc::new(SocketInner {
                id,
                nsp,
                handshake,
                recovered: false,
                pid,
                client: Arc::clone(client),
                namespace: Arc::downgrade(&namespace.inner),
                namespace_handlers: Arc::clone(&namespace.inner.handlers),
                server,
                data: RwLock::new(Value::Null),
                room_ops: Mutex::new(()),
                rooms: RwLock::new(FastHashSet::default()),
                acks: Mutex::new(FastHashMap::default()),
                next_ack_id: AtomicU64::new(0),
                connected: AtomicBool::new(false),
                handlers: RwLock::new(FastHashMap::default()),
                handler_count: AtomicUsize::new(0),
                any_handlers: RwLock::new(None),
                any_handler_count: AtomicUsize::new(0),
                any_outgoing_handlers: RwLock::new(None),
                any_outgoing_handler_count: AtomicUsize::new(0),
                last_recovery_offset: ArcSwapOption::empty(),
                inbound: Mutex::new(InboundQueue {
                    events: VecDeque::new(),
                    bytes: 0,
                    ready: false,
                    draining: false,
                    waiting: false,
                    closed: false,
                }),
                inbound_closed: AtomicBool::new(false),
                inbound_notify: Notify::new(),
                max_inbound_queue,
                max_inbound_bytes,
                max_pending_acks,
            }),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_restored(
        client: &Arc<Client>,
        namespace: &Namespace,
        handshake: Arc<Handshake>,
        sid: String,
        rooms: Vec<String>,
        data: Value,
        nsp: impl Into<Arc<str>>,
        server: Weak<ServerInner>,
        pid: String,
        last_offset: Option<Arc<String>>,
    ) -> Self {
        let nsp = nsp.into();
        let (max_inbound_queue, max_inbound_bytes, max_pending_acks) = server
            .upgrade()
            .map(|inner| {
                (
                    inner.opts.max_inbound_queue.max(1),
                    inner.max_inbound_bytes.max(1),
                    inner.max_pending_acks.max(1),
                )
            })
            .unwrap_or((
                1024,
                crate::server::DEFAULT_MAX_INBOUND_BYTES,
                crate::server::DEFAULT_MAX_PENDING_ACKS,
            ));
        let socket = Self {
            inner: Arc::new(SocketInner {
                id: Arc::from(sid),
                nsp,
                handshake,
                recovered: true,
                pid: Some(pid),
                client: Arc::clone(client),
                namespace: Arc::downgrade(&namespace.inner),
                namespace_handlers: Arc::clone(&namespace.inner.handlers),
                server,
                data: RwLock::new(data),
                room_ops: Mutex::new(()),
                rooms: RwLock::new(FastHashSet::default()),
                acks: Mutex::new(FastHashMap::default()),
                next_ack_id: AtomicU64::new(0),
                connected: AtomicBool::new(false),
                handlers: RwLock::new(FastHashMap::default()),
                handler_count: AtomicUsize::new(0),
                any_handlers: RwLock::new(None),
                any_handler_count: AtomicUsize::new(0),
                any_outgoing_handlers: RwLock::new(None),
                any_outgoing_handler_count: AtomicUsize::new(0),
                last_recovery_offset: {
                    let slot = ArcSwapOption::empty();
                    if let Some(offset) = last_offset {
                        slot.store(Some(offset));
                    }
                    slot
                },
                inbound: Mutex::new(InboundQueue {
                    events: VecDeque::new(),
                    bytes: 0,
                    ready: false,
                    draining: false,
                    waiting: false,
                    closed: false,
                }),
                inbound_closed: AtomicBool::new(false),
                inbound_notify: Notify::new(),
                max_inbound_queue,
                max_inbound_bytes,
                max_pending_acks,
            }),
        };
        socket.join_many(&rooms);
        socket
    }

    /// The socket id (unique per namespace connection).
    pub fn id(&self) -> &str {
        self.inner.id.as_ref()
    }

    /// The namespace name, such as `/` or `/admin`.
    pub fn nsp(&self) -> &str {
        self.inner.nsp.as_ref()
    }

    /// Whether the socket is currently connected.
    pub fn connected(&self) -> bool {
        self.inner.connected.load(Ordering::Acquire)
    }

    /// Whether this socket was restored by connection state recovery.
    pub fn recovered(&self) -> bool {
        self.inner.recovered
    }

    /// Borrow the last valid recovery offset without cloning the shared `Arc`.
    pub(crate) fn last_recovery_offset_guard(&self) -> arc_swap::Guard<Option<Arc<String>>> {
        self.inner.last_recovery_offset.load()
    }

    /// Record a live broadcast's recovery offset for later cursor preservation.
    pub(crate) fn set_last_recovery_offset(&self, offset: &Arc<String>) {
        if self.inner.pid.is_some() {
            self.inner
                .last_recovery_offset
                .store(Some(Arc::clone(offset)));
        }
    }

    /// The private session id used by connection state recovery, when enabled.
    pub fn pid(&self) -> Option<&str> {
        self.inner.pid.as_deref()
    }

    /// Handshake information of the underlying connection (headers, query, auth, address...).
    pub fn handshake(&self) -> &Handshake {
        self.inner.handshake.as_ref()
    }

    /// The socket's `data` attribute (a free-form JSON value persisted across recovery).
    pub fn data(&self) -> Value {
        self.inner
            .data
            .read()
            .expect("socket data poisoned")
            .clone()
    }

    /// Replace the socket's `data` attribute.
    pub fn set_data(&self, data: Value) {
        *self.inner.data.write().expect("socket data poisoned") = data;
    }

    /// The rooms the socket is currently in (always includes its own id).
    pub fn rooms(&self) -> std::collections::HashSet<String> {
        self.inner
            .rooms
            .read()
            .expect("socket rooms poisoned")
            .iter()
            .map(|room| room.to_string())
            .collect()
    }

    /// Whether the socket is in `room`.
    pub fn in_room(&self, room: &str) -> bool {
        self.inner
            .rooms
            .read()
            .expect("socket rooms poisoned")
            .contains(room)
    }

    /// Register an event listener on this socket.
    ///
    /// `"disconnect"` and `"disconnecting"` are emitted by the server with the reason as
    /// first argument; every other event name is sent by the client.
    ///
    /// ```
    /// # use laravel_socketio::prelude::*;
    /// # async fn example(socket: Socket) {
    /// socket.on("chat", |socket: Socket, args: Vec<Arg>, _ack: Option<Ack>| async move {
    ///     let _ = socket.emit("echo", args).await;
    /// });
    /// # }
    /// ```
    pub fn on<H, T>(&self, event: &str, handler: H) -> &Self
    where
        H: IntoEventHandler<T> + 'static,
        T: 'static,
    {
        let handler = handler.into_event_handler();
        let mut handlers = self
            .inner
            .handlers
            .write()
            .expect("socket handlers poisoned");
        match handlers.entry(event.to_owned()) {
            Entry::Occupied(mut entry) => Arc::make_mut(entry.get_mut()).push(handler),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(vec![handler]));
            }
        }
        self.inner.handler_count.fetch_add(1, Ordering::Release);
        self
    }

    /// Register a catch-all listener called for every incoming client event on this socket
    /// before the event's specific listeners (the official `socket.onAny`).
    ///
    /// Lifecycle events (`disconnect`, `disconnecting`) are not client events and do not
    /// invoke catch-all listeners. The handler may take `(socket, event, args, ack)`,
    /// `(socket, event, args)` or `(socket, event)`.
    ///
    /// ```
    /// # use laravel_socketio::prelude::*;
    /// # async fn example(socket: Socket) {
    /// socket.on_any(|_socket: Socket, event: String, args: Vec<Arg>| async move {
    ///     let _ = (event, args);
    /// });
    /// # }
    /// ```
    pub fn on_any<H, T>(&self, handler: H) -> &Self
    where
        H: IntoAnyEventHandler<T> + 'static,
        T: 'static,
    {
        let handler = handler.into_any_event_handler();
        {
            let mut handlers = self
                .inner
                .any_handlers
                .write()
                .expect("socket handlers poisoned");
            let handlers = handlers.get_or_insert_with(|| Arc::new(Vec::new()));
            Arc::make_mut(handlers).push(handler);
        }
        self.inner.any_handler_count.fetch_add(1, Ordering::Release);
        self
    }

    /// Register a catch-all listener for events emitted directly to this socket
    /// (the official `socket.onAnyOutgoing`).
    ///
    /// It runs for [`Socket::emit`] and [`Socket::emit_with_ack`] before the frame is written,
    /// and receives the original event name and arguments. Broadcasts encoded once for many
    /// recipients and acknowledgement frames do not invoke it. The handler may take
    /// `(socket, event, args)` or `(socket, event)`.
    pub fn on_any_outgoing<H, T>(&self, handler: H) -> &Self
    where
        H: IntoAnyOutgoingHandler<T> + 'static,
        T: 'static,
    {
        let handler = handler.into_any_outgoing_handler();
        {
            let mut handlers = self
                .inner
                .any_outgoing_handlers
                .write()
                .expect("socket handlers poisoned");
            let handlers = handlers.get_or_insert_with(|| Arc::new(Vec::new()));
            Arc::make_mut(handlers).push(handler);
        }
        self.inner
            .any_outgoing_handler_count
            .fetch_add(1, Ordering::Release);
        self
    }

    /// Emit an event to this socket only.
    ///
    /// Like the official server, a direct emit is written straight to the socket's transport
    /// and is not replayed after a disconnection (use [`Socket::to`] with the socket id, or a
    /// namespace broadcast, for events that must be recoverable). When connection state
    /// recovery is enabled and the event's last argument is a string, the socket's last
    /// valid recovery offset is appended as a trailing argument so the official client does
    /// not replace its recovery cursor with the payload.
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        if !self.connected() {
            return Ok(());
        }
        let args = args.into_args();
        self.notify_any_outgoing(event, &args).await;
        // Serialize the event arguments straight into the wire frame without building an
        // intermediate `Value` tree. Borrow the shared recovery cursor via a guard so the
        // common emit path does not clone/drop the cursor's `Arc`.
        let encoded = if args.last().is_none_or(Arg::is_string) {
            let cursor = self.last_recovery_offset_guard();
            EncodedPacket::encode_event_cursor(
                self.nsp(),
                event,
                args,
                cursor.as_ref().map(|cursor| cursor.as_str()),
            )
        } else {
            EncodedPacket::encode_event_cursor(self.nsp(), event, args, None)
        };
        if let Some(encoded) = encoded {
            self.deliver_encoded(&encoded);
        }
        Ok(())
    }

    /// Emit an event and wait for the client's acknowledgement.
    pub async fn emit_with_ack(
        &self,
        event: &str,
        args: impl IntoArgs,
        timeout: Duration,
    ) -> Result<Vec<Arg>, Error> {
        if !self.connected() {
            return Err(Error::Closed);
        }
        let args = args.into_args();
        self.notify_any_outgoing(event, &args).await;
        let id = self.inner.next_ack_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        // The guard removes the map entry on every exit path, including when this future is
        // dropped by an outer timeout or `select!`.
        let _guard = AckGuard::register(&self.inner, id, tx).map_err(|()| {
            Error::Transport("too many pending acknowledgements for this socket".into())
        })?;
        let Some(encoded) = EncodedPacket::encode_event(self.nsp(), event, args, Some(id), None)
        else {
            return Err(Error::Protocol("failed to encode outgoing event".into()));
        };
        self.deliver_encoded(&encoded);
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(args)) => Ok(args),
            _ => {
                // Guard cleans the pending entry on return; this only records the timeout.
                crate::metrics::Metrics::inc(&self.inner.client.metrics().ack_timeouts);
                Err(Error::AckTimeout {
                    responses: Vec::new(),
                    timed_out: vec![self.id().to_owned()],
                })
            }
        }
    }

    /// Join one or more rooms.
    pub fn join(&self, rooms: impl IntoRooms) -> &Self {
        self.join_many(&rooms.into_rooms());
        self
    }

    /// Join rooms without cloning the room list per socket; takes the socket's room-operation
    /// lock once and never holds the socket-rooms and namespace-rooms locks at the same time.
    ///
    /// Before the socket is marked connected (constructor defaults and connection middleware)
    /// only the socket's own room set is updated: the namespace room index is synced once by
    /// [`Namespace::add_socket`] when the connection finishes, so pending sockets never touch
    /// the shared namespace index.
    ///
    /// Once connected, the per-socket `room_ops` mutex serializes this update with concurrent
    /// `leave`/`leave_many`/disconnect cleanup, so the socket room set and the namespace room
    /// index cannot diverge (for example join and leave interleaving their two writes).
    pub(crate) fn join_many(&self, rooms: &[String]) {
        if rooms.is_empty() {
            return;
        }
        let _room_guard = self
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        let socket_id = self.inner.id.as_ref();
        let connected = self.inner.connected.load(Ordering::SeqCst);
        let namespace = if connected { self.namespace() } else { None };
        let Some(namespace) = namespace else {
            // Pre-connect joins (and sockets whose namespace is already gone) only update the
            // socket's own room set; `add_socket` indexes these once the socket connects.
            let mut current = self.inner.rooms.write().expect("socket rooms poisoned");
            for room in rooms {
                if room != socket_id && !current.contains(room.as_str()) {
                    current.insert(Arc::from(room.as_str()));
                }
            }
            return;
        };
        // Connected hot path: insert into the namespace room index first and reuse its
        // canonical `Arc<str>` key in this socket's room set, so every socket in the same
        // room shares one room-name allocation instead of each holding its own copy.
        for room in rooms {
            if room == socket_id {
                continue;
            }
            let canonical = namespace
                .inner
                .rooms
                .insert_member_str(room, &self.inner.id, self);
            let mut current = self.inner.rooms.write().expect("socket rooms poisoned");
            match current.get(room.as_str()) {
                Some(existing) if Arc::ptr_eq(existing, &canonical) => {}
                Some(_) => {
                    if current.remove(room.as_str()) {
                        current.insert(canonical);
                    }
                }
                None => {
                    current.insert(canonical);
                }
            }
        }
    }

    /// Leave a room.
    pub fn leave(&self, room: &str) -> &Self {
        if room == self.id() {
            return self;
        }
        let _room_guard = self
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        let removed = self
            .inner
            .rooms
            .write()
            .expect("socket rooms poisoned")
            .remove(room);
        if removed && let Some(namespace) = self.namespace() {
            // Always remove from the namespace index, even if the socket was already marked
            // disconnected: a `disconnecting` listener may leave a room after `connected`
            // was cleared, and that membership would otherwise stay stale.
            namespace.inner.rooms.remove_member(room, self.id());
        }
        self
    }

    /// Leave several rooms with one socket-rooms lock and one namespace-rooms lock.
    pub(crate) fn leave_many(&self, rooms_to_leave: &[String]) {
        if rooms_to_leave.is_empty() {
            return;
        }
        let _room_guard = self
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        let socket_id = self.inner.id.as_ref();
        let mut removed: Vec<&String> = Vec::new();
        {
            let mut current = self.inner.rooms.write().expect("socket rooms poisoned");
            for room in rooms_to_leave {
                if room != socket_id && current.remove(room.as_str()) {
                    removed.push(room);
                }
            }
        }
        if removed.is_empty() {
            return;
        }
        let Some(namespace) = self.namespace() else {
            return;
        };
        for room in removed {
            namespace.inner.rooms.remove_member(room, socket_id);
        }
    }

    /// Start a broadcast whose recipients are the sockets in `room`, excluding this socket.
    pub fn to(&self, room: impl IntoRooms) -> Broadcast {
        self.broadcast().to(room)
    }

    /// Alias of [`Socket::to`].
    pub fn in_(&self, room: impl IntoRooms) -> Broadcast {
        self.to(room)
    }

    /// Start a broadcast to every socket of this namespace except this one.
    pub fn broadcast(&self) -> Broadcast {
        let flags = Arc::new(BroadcastFlags {
            except_socket: Some(self.id().to_owned()),
            ..Default::default()
        });
        Broadcast {
            server: self.server().expect("socket server is gone"),
            namespace: self.namespace().expect("socket namespace is gone"),
            flags,
        }
    }

    /// Broadcast to the given sockets, excluding the given rooms.
    pub fn except(&self, rooms: impl IntoRooms) -> Broadcast {
        self.broadcast().except(rooms)
    }

    /// Only send to sockets connected to this node.
    pub fn local(&self) -> Broadcast {
        self.broadcast().local()
    }

    /// Drop the packet for sockets whose transport is not writable.
    pub fn volatile(&self) -> Broadcast {
        self.broadcast().volatile()
    }

    /// Set the acknowledgement timeout for the next broadcast.
    pub fn timeout(&self, duration: Duration) -> Broadcast {
        self.broadcast().timeout(duration)
    }

    /// Disconnect this socket from its namespace.
    ///
    /// With `close` the underlying Engine.IO connection is closed as well, so the client is
    /// not automatically reconnected.
    pub async fn disconnect(&self, close: bool) {
        if self.connected() {
            // Tell the client why it is being disconnected ("io server disconnect").
            self.deliver_packet(&Packet::disconnect(self.nsp()));
        }
        if let Some(server) = self.server() {
            server
                .close_socket(self.clone(), "server namespace disconnect", false, true)
                .await;
        }
        if close && let Some(engine) = self.inner.client.engine() {
            engine.close("server namespace disconnect");
        }
    }

    pub(crate) fn server(&self) -> Option<Arc<ServerInner>> {
        self.inner.server.upgrade()
    }

    pub(crate) fn namespace(&self) -> Option<Namespace> {
        self.inner
            .namespace
            .upgrade()
            .map(|inner| Namespace { inner })
    }

    pub(crate) fn client(&self) -> &Arc<Client> {
        &self.inner.client
    }

    pub(crate) fn mark_connected(&self) {
        // Serialized with join/leave and `Namespace::add_socket`/`remove_socket` through
        // `room_ops`, so once the flag flips every later membership mutation updates both
        // indexes consistently.
        let _room_guard = self
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        self.inner.connected.store(true, Ordering::SeqCst);
        // Every socket automatically joins a room named after its id. The namespace room
        // index is populated by `Namespace::add_socket` together with the pre-connect rooms.
        self.inner
            .rooms
            .write()
            .expect("socket rooms poisoned")
            .insert(Arc::clone(&self.inner.id));
    }

    /// Queue a client event for ordered dispatch on this socket.
    ///
    /// Events sent by one client are processed one after another in arrival order, after the
    /// namespace's connection listeners have finished. A drain task is spawned lazily only
    /// when there is queued work, so an idle socket costs no background task.
    ///
    /// Returns `false` when the bounded queue is full; the caller should then close the
    /// transport (backpressure against a client flooding events).
    pub(crate) fn enqueue_event(
        &self,
        event: CompactString,
        args: Vec<Arg>,
        ack: Option<Ack>,
    ) -> bool {
        let bytes = event_bytes(&event, &args);
        self.inner
            .enqueue_event_with_bytes_arc(event, args, ack, bytes)
    }

    /// Queue a client event with a precomputed logical byte weight. The plain-JSON fast path
    /// passes the raw frame length so parsing does not walk every argument a second time.
    pub(crate) fn enqueue_event_with_bytes(
        &self,
        event: CompactString,
        args: Vec<Arg>,
        ack: Option<Ack>,
        bytes: usize,
    ) -> bool {
        self.inner
            .enqueue_event_with_bytes_arc(event, args, ack, bytes)
    }

    fn spawn_inbound_drain(&self) {
        /// How long an idle drain task waits for the next event before exiting.
        const IDLE_TIMEOUT: Duration = Duration::from_secs(10);
        let socket = self.clone();
        tokio::spawn(async move {
            // Worker-local batch: a burst is swapped out of the shared queue in one lock
            // acquisition and dispatched without touching the mutex per event. Events that
            // arrive while the batch runs stay in the shared queue and are taken in the next
            // swap, preserving FIFO order.
            let mut pending: VecDeque<InboundEvent> = VecDeque::new();
            loop {
                while let Some(job) = pending.pop_front() {
                    if socket.inner.inbound_closed.load(Ordering::Acquire) || !socket.connected() {
                        pending.clear();
                        let mut queue = socket
                            .inner
                            .inbound
                            .lock()
                            .expect("socket inbound poisoned");
                        queue.events.clear();
                        queue.bytes = 0;
                        queue.draining = false;
                        queue.waiting = false;
                        return;
                    }
                    socket.dispatch_event(&job.event, job.args, job.ack).await;
                }
                let has_queued = {
                    let mut queue = socket
                        .inner
                        .inbound
                        .lock()
                        .expect("socket inbound poisoned");
                    if queue.closed || !socket.connected() {
                        queue.events.clear();
                        queue.bytes = 0;
                        queue.draining = false;
                        queue.waiting = false;
                        return;
                    }
                    if queue.events.is_empty() {
                        queue.waiting = true;
                        false
                    } else {
                        std::mem::swap(&mut pending, &mut queue.events);
                        queue.bytes = 0;
                        queue.waiting = false;
                        true
                    }
                };
                if has_queued {
                    continue;
                }
                // Idle: wait for new work (or close) with a bounded lifetime so idle
                // sockets do not keep a task around forever.
                let notified =
                    tokio::time::timeout(IDLE_TIMEOUT, socket.inner.inbound_notify.notified())
                        .await;
                let mut queue = socket
                    .inner
                    .inbound
                    .lock()
                    .expect("socket inbound poisoned");
                queue.waiting = false;
                if queue.closed || !socket.connected() {
                    queue.events.clear();
                    queue.bytes = 0;
                    queue.draining = false;
                    return;
                }
                if !queue.events.is_empty() {
                    std::mem::swap(&mut pending, &mut queue.events);
                    queue.bytes = 0;
                    continue;
                }
                if notified.is_err() {
                    // Timed out with no new event: exit unless something was enqueued
                    // between the check above and clearing `draining`.
                    queue.draining = false;
                    return;
                }
                // Spurious/stale wakeup: loop and park in `notified()` again.
            }
        });
    }

    fn finish_connection_handlers(&self) {
        let mut queue = self.inner.inbound.lock().expect("socket inbound poisoned");
        queue.ready = true;
        if queue.closed || queue.events.is_empty() || queue.draining {
            return;
        }
        queue.draining = true;
        queue.waiting = false;
        drop(queue);
        self.spawn_inbound_drain();
    }

    /// Start socket event dispatch: run the namespace's connection listeners (only spawning
    /// a task when there are any) and then drain queued inbound events in order.
    #[cfg(test)]
    pub(crate) fn start_event_loop(&self) {
        let Some(namespace) = self.namespace() else {
            return;
        };
        self.start_event_loop_in(&namespace);
    }

    /// Same as [`Socket::start_event_loop`] with an already-resolved namespace handle
    /// (skips the namespace `Weak` upgrade on the connect path).
    pub(crate) fn start_event_loop_in(&self, namespace: &Namespace) {
        if !namespace.has_connection_handlers() {
            self.finish_connection_handlers();
            return;
        }
        let handlers = namespace.connection_handlers();
        if handlers.is_empty() {
            self.finish_connection_handlers();
            return;
        }
        let socket = self.clone();
        tokio::spawn(async move {
            // Listeners registered in `on_connection` must be in place before the first
            // client event is dispatched.
            for handler in handlers {
                handler(socket.clone()).await;
            }
            socket.finish_connection_handlers();
        });
    }

    /// Stop accepting inbound events and discard anything still queued.
    pub(crate) fn close_event_loop(&self) {
        let mut queue = self.inner.inbound.lock().expect("socket inbound poisoned");
        queue.closed = true;
        queue.events.clear();
        queue.bytes = 0;
        self.inner.inbound_closed.store(true, Ordering::Release);
        let wake = queue.waiting;
        queue.waiting = false;
        drop(queue);
        // Wake a drain task idling in `notified()` so it observes `closed` and exits. A
        // worker currently dispatching re-checks `closed` at the top of its loop.
        if wake {
            self.inner.inbound_notify.notify_one();
        }
    }

    /// Write a Socket.IO packet (text + binary attachments) to the Engine.IO transport.
    pub(crate) fn deliver_packet(&self, packet: &Packet) {
        if let Some(encoded) = EncodedPacket::encode(packet, None, None) {
            self.deliver_encoded(&encoded);
        }
    }

    /// Write an already encoded packet to the Engine.IO transport.
    ///
    /// Broadcasts encode the packet once and hand the same [`EncodedPacket`] to every
    /// matching socket; the text frame and attachments are shared through cheap `Bytes`
    /// clones instead of copying the payload per recipient. Frame and all attachments are
    /// sent in one session lock acquisition.
    pub(crate) fn deliver_encoded(&self, encoded: &EncodedPacket) {
        let Some(engine) = self.inner.client.engine() else {
            return;
        };
        self.inner.client.metrics().add_events_emitted(1);
        engine.send_encoded(encoded);
    }

    /// Emit a templated packet with this socket's own acknowledgement id and return a handle
    /// that awaits the acknowledgement. The packet payload is encoded once by the caller; only
    /// the id is stamped per recipient. The caller owns the deadline so a broadcast-with-ack
    /// registers a single timer for all recipients instead of one timer per socket.
    pub(crate) fn start_template_ack(
        &self,
        template: &crate::packet::AckTemplate,
    ) -> Result<AckWait, ()> {
        if !self.connected() {
            return Err(());
        }
        let id = self.inner.next_ack_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        let guard = AckGuard::register(&self.inner, id, tx)?;
        let encoded = EncodedPacket::new(template.stamp(id));
        self.deliver_encoded(&encoded);
        Ok(AckWait { rx, _guard: guard })
    }

    pub(crate) fn complete_ack(&self, id: u64, args: Vec<Arg>) {
        self.inner.complete_ack(id, args);
    }

    /// Fail acknowledgements that are still pending (called on disconnect).
    pub(crate) fn drop_pending_acks(&self) {
        let drained = std::mem::take(&mut *self.inner.acks.lock().expect("socket acks poisoned"));
        if !drained.is_empty() {
            self.inner
                .client
                .metrics()
                .sub_pending_acks(self.inner.client.metric_shard(), drained.len() as u64);
        }
    }

    /// Run catch-all outbound listeners when at least one is registered (lock-free skip on
    /// the default path).
    async fn notify_any_outgoing(&self, event: &str, args: &[Arg]) {
        if self
            .inner
            .any_outgoing_handler_count
            .load(Ordering::Acquire)
            == 0
        {
            return;
        }
        let handlers = self
            .inner
            .any_outgoing_handlers
            .read()
            .expect("socket handlers poisoned")
            .clone();
        if let Some(handlers) = handlers {
            for handler in handlers.iter() {
                handler(self.clone(), event.to_owned(), args.to_vec()).await;
            }
        }
    }

    /// Run every listener registered for `event` on this socket and (for regular events) on
    /// the namespace, awaiting each listener in registration order. Catch-all `on_any`
    /// listeners run first, matching the official server.
    ///
    /// `"disconnect"` / `"disconnecting"` only reach the socket's own listeners.
    pub(crate) async fn dispatch_event(&self, event: &str, args: Vec<Arg>, ack: Option<Ack>) {
        let socket_handlers = if self.inner.handler_count.load(Ordering::Acquire) == 0 {
            None
        } else {
            self.inner
                .handlers
                .read()
                .expect("socket handlers poisoned")
                .get(event)
                .cloned()
        };
        let is_lifecycle =
            event.starts_with('d') && (event == "disconnect" || event == "disconnecting");
        let any_handlers =
            if !is_lifecycle && self.inner.any_handler_count.load(Ordering::Acquire) != 0 {
                self.inner
                    .any_handlers
                    .read()
                    .expect("socket handlers poisoned")
                    .clone()
            } else {
                None
            };
        let namespace_handlers = if is_lifecycle {
            None
        } else {
            self.inner.namespace_handlers.lookup(event)
        };
        let any_slice: &[AnyEventHandler] = any_handlers
            .as_ref()
            .map(|handlers| handlers.as_slice())
            .unwrap_or(&[]);
        let socket_slice: &[EventHandler] = socket_handlers
            .as_ref()
            .map(|handlers| handlers.as_slice())
            .unwrap_or(&[]);
        let namespace_slice: &[EventHandler] = namespace_handlers
            .as_ref()
            .map(|handlers| handlers.as_slice())
            .unwrap_or(&[]);
        let specific_total = socket_slice.len() + namespace_slice.len();
        if any_slice.is_empty() && specific_total == 0 {
            return;
        }
        // Only the last listener receives the original arg/ack allocation; earlier listeners
        // (when more than one is registered) get a clone. When specific listeners exist the
        // original arguments are reserved for them, so every catch-all listener clones.
        let mut args = Some(args);
        let mut ack = Some(ack);
        if !any_slice.is_empty() {
            let orig_goes_to_any = specific_total == 0;
            let any_total = any_slice.len();
            for (index, handler) in any_slice.iter().enumerate() {
                let last = orig_goes_to_any && index + 1 == any_total;
                let handler_args = if last {
                    args.take().unwrap_or_default()
                } else {
                    args.as_ref().cloned().unwrap_or_default()
                };
                let handler_ack = if last {
                    ack.take().unwrap_or(None)
                } else {
                    ack.as_ref().cloned().unwrap_or(None)
                };
                let started = Instant::now();
                handler(self.clone(), event.to_owned(), handler_args, handler_ack).await;
                self.record_handler_duration(started);
            }
        }
        if specific_total == 0 {
            return;
        }
        for (index, handler) in socket_slice
            .iter()
            .chain(namespace_slice.iter())
            .enumerate()
        {
            let last = index + 1 == specific_total;
            let handler_args = if last {
                args.take().unwrap_or_default()
            } else {
                args.as_ref().cloned().unwrap_or_default()
            };
            let handler_ack = if last {
                ack.take().unwrap_or(None)
            } else {
                ack.as_ref().cloned().unwrap_or(None)
            };
            let started = Instant::now();
            handler(self.clone(), handler_args, handler_ack).await;
            self.record_handler_duration(started);
        }
    }

    /// Record one listener execution into the `event_handler_duration_seconds` summary.
    #[inline]
    fn record_handler_duration(&self, started: Instant) {
        let metrics = self.inner.client.metrics();
        metrics.record_event_handler_duration(started.elapsed());
    }

    /// Emit a server-side lifecycle event (`disconnect`, `disconnecting`) to this socket's
    /// listeners.
    pub(crate) async fn emit_lifecycle(&self, event: &'static str, reason: &'static str) {
        self.dispatch_event(event, vec![Arg::from(reason)], None)
            .await;
    }
}

/// A Socket.IO packet encoded once and shared across every matching socket.
///
/// With the default parser `frame` is the complete Engine.IO text frame (already prefixed
/// with `4`) plus binary attachments; with the `msgpack` feature it is one MessagePack blob
/// sent as an Engine.IO binary message. The base64 polling cache is only computed when a
/// packet actually reaches a long-polling client, and is reused for every recipient.
#[doc(hidden)]
#[derive(Clone, Debug)]
pub struct EncodedPacket {
    pub(crate) frame: crate::packet::EncodedFrame,
    /// Recovery offset actually encoded at the end of `frame`, when this packet belongs to
    /// recovery history. Live fan-out records it on each recipient socket.
    recovery_offset: Option<Arc<String>>,
    polling_attachments: OnceLock<Vec<std::sync::Arc<str>>>,
    polling_binary: OnceLock<std::sync::Arc<str>>,
}

impl EncodedPacket {
    pub(crate) fn new(frame: crate::packet::EncodedFrame) -> Self {
        Self::with_offset(frame, None)
    }

    pub(crate) fn with_offset(frame: crate::packet::EncodedFrame, offset: Option<&str>) -> Self {
        Self::with_offset_shared(frame, offset.map(|offset| Arc::new(offset.to_owned())))
    }

    /// Like [`Self::with_offset`] but reuses an existing shared offset (recovery history rows
    /// keep their offset in an `Arc<T>` so replay does not allocate a string per missed row).
    pub(crate) fn with_offset_shared(
        frame: crate::packet::EncodedFrame,
        offset: Option<Arc<String>>,
    ) -> Self {
        Self {
            frame,
            recovery_offset: offset,
            polling_attachments: OnceLock::new(),
            polling_binary: OnceLock::new(),
        }
    }

    /// Recovery offset carried by this packet, if it came from recovery history.
    pub(crate) fn recovery_offset_arc(&self) -> Option<Arc<String>> {
        self.recovery_offset.as_ref().map(Arc::clone)
    }

    /// Copy this packet's frame with `offset` appended as a trailing string argument,
    /// without treating it as a new recovery history entry.
    pub(crate) fn stamped_copy(&self, offset: &str) -> Self {
        Self::new(crate::packet::append_offset_to_frame(&self.frame, offset))
    }

    /// Logical bytes carried by this encoded packet, including all binary attachments.
    pub(crate) fn payload_bytes(&self) -> usize {
        self.frame.payload_bytes()
    }

    /// Base64-encoded `b…` polling entries for the attachments, computed once on first use.
    pub(crate) fn polling_attachments(&self) -> &[std::sync::Arc<str>] {
        match &self.frame {
            crate::packet::EncodedFrame::Text { attachments, .. } => {
                self.polling_attachments.get_or_init(|| {
                    attachments
                        .iter()
                        .map(|bytes| crate::engine::encode_polling_binary(bytes))
                        .collect()
                })
            }
            crate::packet::EncodedFrame::Binary(_) => &[],
        }
    }

    /// Base64 `b…` polling entry for a MessagePack frame, computed once on first use.
    pub(crate) fn polling_binary(&self) -> Option<&std::sync::Arc<str>> {
        match &self.frame {
            crate::packet::EncodedFrame::Binary(bytes) => Some(
                self.polling_binary
                    .get_or_init(|| crate::engine::encode_polling_binary(bytes)),
            ),
            crate::packet::EncodedFrame::Text { .. } => None,
        }
    }

    /// Encode a packet (with an optional acknowledgement id override and recovery offset),
    /// logging and returning `None` on failure. Exposed only so custom [`crate::adapter::Adapter`]
    /// implementations can build [`crate::adapter::RestoredSession`] missed packets.
    #[doc(hidden)]
    pub fn encode(packet: &Packet, id_override: Option<u64>, offset: Option<&str>) -> Option<Self> {
        match packet.encode_frame_with(id_override, offset) {
            Ok(frame) => Some(Self::with_offset(frame, offset)),
            Err(error) => {
                tracing::error!(%error, "failed to encode outgoing Socket.IO packet");
                None
            }
        }
    }

    /// Encode a direct (non-recovery) EVENT whose trailing recovery cursor is appended by
    /// the encoder without allocating a temporary argument string.
    pub(crate) fn encode_event_cursor(
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        cursor: Option<&str>,
    ) -> Option<Self> {
        match crate::packet::encode_event_frame(nsp, event, args, None, cursor) {
            Ok(frame) => Some(Self::new(frame)),
            Err(error) => {
                tracing::error!(%error, "failed to encode outgoing Socket.IO event");
                None
            }
        }
    }

    /// Encode an EVENT straight from its event name and arguments (no intermediate `Value`
    /// tree).
    pub(crate) fn encode_event(
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        id_override: Option<u64>,
        offset: Option<&str>,
    ) -> Option<Self> {
        match crate::packet::encode_event_frame(nsp, event, args, id_override, offset) {
            Ok(frame) => Some(Self::with_offset(frame, offset)),
            Err(error) => {
                tracing::error!(%error, "failed to encode outgoing Socket.IO event");
                None
            }
        }
    }

    /// Encode an ACK straight from its arguments (no intermediate `Value` tree).
    pub(crate) fn encode_ack(nsp: &str, id: u64, args: Vec<Arg>) -> Option<Self> {
        match crate::packet::encode_ack_frame(nsp, id, args) {
            Ok(frame) => Some(Self::new(frame)),
            Err(error) => {
                tracing::error!(%error, "failed to encode outgoing Socket.IO ack");
                None
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn direct_emit_preserves_trailing_string_cursor_for_recovery() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            Some("pid-cursor".to_owned()),
        );
        socket.mark_connected();
        let cursor = Arc::new("1700000000000-7".to_owned());
        socket.set_last_recovery_offset(&cursor);

        // Parse the wire payload regardless of whether JSON text or MessagePack binary
        // framing is enabled, returning the Socket.IO event data array.
        let outgoing_data = |payload: &str| -> Value {
            let packets =
                crate::engine::decode_payload(payload, 1_000_000).expect("valid polling payload");
            assert_eq!(packets.len(), 1);
            match &packets[0] {
                crate::engine::EnginePacket::Message(text) => {
                    // Engine.IO polling decodes the message packet without its leading "4".
                    let json = text
                        .strip_prefix('2')
                        .unwrap_or_else(|| panic!("unexpected text frame: {text}"));
                    serde_json::from_str(json).expect("valid JSON event")
                }
                crate::engine::EnginePacket::MessageBinary(bytes) => {
                    #[cfg(feature = "msgpack")]
                    {
                        crate::packet::decode_msgpack(bytes)
                            .expect("valid msgpack packet")
                            .data
                    }
                    #[cfg(not(feature = "msgpack"))]
                    {
                        let _ = bytes;
                        panic!("binary polling frame without msgpack feature")
                    }
                }
                other => panic!("unexpected polling packet: {other:?}"),
            }
        };

        // Trailing string payload: the valid cursor is appended so the official client's
        // _lastOffset is not replaced by the user payload.
        socket
            .emit("notice", vec![Arg::from("已读")])
            .await
            .unwrap();
        let payload = session.poll().await.unwrap();
        assert_eq!(
            outgoing_data(&payload),
            json!(["notice", "已读", "1700000000000-7"])
        );

        // No payload arguments also ends in a string on the wire (the event name).
        socket.emit("notice", ()).await.unwrap();
        let payload = session.poll().await.unwrap();
        assert_eq!(
            outgoing_data(&payload),
            json!(["notice", "1700000000000-7"])
        );

        // Non-string trailing payloads never overwrite the official client's _lastOffset.
        socket.emit("notice", 123).await.unwrap();
        let payload = session.poll().await.unwrap();
        assert_eq!(outgoing_data(&payload), json!(["notice", 123]));

        // Sessions without a known valid cursor keep the original event unchanged.
        let anonymous = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        anonymous.mark_connected();
        anonymous
            .emit("notice", vec![Arg::from("已读")])
            .await
            .unwrap();
        let payload = session.poll().await.unwrap();
        assert_eq!(outgoing_data(&payload), json!(["notice", "已读"]));
        server.close().await;
    }

    #[tokio::test]
    async fn inbound_drain_reuses_its_worker_and_exits_when_closed() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        let processed = Arc::new(Mutex::new(Vec::<u64>::new()));
        let processed_for_handler = Arc::clone(&processed);
        socket.on("ping", move |_socket: Socket, args: Vec<Arg>| {
            let processed = Arc::clone(&processed_for_handler);
            async move {
                let value = args[0].as_value().and_then(Value::as_u64).unwrap();
                processed.lock().unwrap().push(value);
            }
        });
        socket.mark_connected();
        socket.start_event_loop();

        socket.enqueue_event("ping".into(), vec![Arg::Json(json!(1))], None);
        socket.enqueue_event("ping".into(), vec![Arg::Json(json!(2))], None);
        for _ in 0..100 {
            if processed.lock().unwrap().len() == 2 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*processed.lock().unwrap(), vec![1, 2]);
        assert!(
            socket.inner.inbound.lock().unwrap().draining,
            "drain worker should stay alive briefly for reuse"
        );

        // Still alive after a short idle gap; a later event is handled by the same worker
        // in order without spawning per event.
        tokio::time::sleep(Duration::from_millis(30)).await;
        socket.enqueue_event("ping".into(), vec![Arg::Json(json!(3))], None);
        for _ in 0..100 {
            if processed.lock().unwrap().len() == 3 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*processed.lock().unwrap(), vec![1, 2, 3]);

        socket.close_event_loop();
        for _ in 0..200 {
            if !socket.inner.inbound.lock().unwrap().draining {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let queue = socket.inner.inbound.lock().unwrap();
        assert!(queue.closed);
        assert!(
            !queue.draining,
            "closing must wake the idle worker so it exits"
        );
        drop(queue);
        socket.enqueue_event("ping".into(), vec![Arg::Json(json!(4))], None);
        assert_eq!(*processed.lock().unwrap(), vec![1, 2, 3]);
    }

    #[tokio::test]
    async fn pre_connect_room_joins_sync_with_the_namespace_index_on_add_socket() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        // Simulates connection middleware joining a room before the socket is connected.
        socket.join("pre");
        let pre_flags = BroadcastFlags {
            rooms: vec!["pre".to_owned()],
            ..Default::default()
        };
        let mut targets = Vec::new();
        server.root.matching_sockets_into(&pre_flags, &mut targets);
        assert!(
            targets.is_empty(),
            "pending sockets must not be broadcast targets"
        );

        socket.mark_connected();
        server.root.add_socket(&socket);
        server.root.matching_sockets_into(&pre_flags, &mut targets);
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].id(), socket.id());
        assert_eq!(targets[0].rooms().into_iter().collect::<Vec<_>>().len(), 2);

        // Own-id room is indexed too, and `except`/`except_socket` filter the direct members.
        let own_flags = BroadcastFlags {
            rooms: vec![socket.id().to_owned()],
            ..Default::default()
        };
        assert!(server.root.has_matching_socket(&own_flags));
        let excluded = BroadcastFlags {
            rooms: vec!["pre".to_owned()],
            except_socket: Some(socket.id().to_owned()),
            ..Default::default()
        };
        server.root.matching_sockets_into(&excluded, &mut targets);
        assert!(targets.is_empty());

        // Connected join/leave update the namespace room index directly.
        socket.join("post");
        let post_flags = BroadcastFlags {
            rooms: vec!["post".to_owned()],
            ..Default::default()
        };
        assert!(server.root.has_matching_socket(&post_flags));
        socket.leave_many(&["post".to_owned()]);
        assert!(!server.root.has_matching_socket(&post_flags));
        socket.leave("pre");
        assert!(!server.root.has_matching_socket(&pre_flags));

        // A middleware join followed by leave before connect leaves no stale room index.
        let socket2 = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket2.join("temp");
        socket2.leave("temp");
        socket2.mark_connected();
        server.root.add_socket(&socket2);
        let temp_flags = BroadcastFlags {
            rooms: vec!["temp".to_owned()],
            ..Default::default()
        };
        assert!(!server.root.has_matching_socket(&temp_flags));

        // Removing the socket clears every room entry that still references it.
        socket2.join("kept");
        let kept_flags = BroadcastFlags {
            rooms: vec!["kept".to_owned()],
            ..Default::default()
        };
        let socket2_id = socket2.id().to_owned();
        assert!(server.root.has_matching_socket(&kept_flags));
        server.root.remove_socket(&socket2);
        assert!(!server.root.has_matching_socket(&kept_flags));
        let socket2_own_flags = BroadcastFlags {
            rooms: vec![socket2_id],
            ..Default::default()
        };
        assert!(!server.root.has_matching_socket(&socket2_own_flags));
        server.root.remove_socket(&socket);
        assert!(!server.root.has_matching_socket(&own_flags));
    }

    #[tokio::test]
    async fn namespace_listeners_use_the_registry_shared_with_existing_sockets() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        let order = Arc::new(Mutex::new(Vec::<u8>::new()));
        let order_for_socket = Arc::clone(&order);
        socket.on(
            "shared",
            move |_socket: Socket, _args: Vec<Arg>, _ack: Option<Ack>| {
                let order = Arc::clone(&order_for_socket);
                async move {
                    order.lock().unwrap().push(1);
                }
            },
        );
        // Registered after the socket was constructed: the socket holds the shared registry
        // `Arc`, so it still observes the new namespace listener without a namespace lookup.
        let order_for_namespace = Arc::clone(&order);
        server.root.on(
            "shared",
            move |_socket: Socket, _args: Vec<Arg>, _ack: Option<Ack>| {
                let order = Arc::clone(&order_for_namespace);
                async move {
                    order.lock().unwrap().push(2);
                }
            },
        );
        socket.dispatch_event("shared", Vec::new(), None).await;
        assert_eq!(*order.lock().unwrap(), vec![1, 2]);
    }

    #[tokio::test]
    async fn inbound_queue_limit_rejects_events_beyond_capacity() {
        let server = crate::server::Server::builder()
            .max_inbound_queue(2)
            .build()
            .await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        assert!(socket.enqueue_event("a".into(), Vec::new(), None));
        assert!(socket.enqueue_event("b".into(), Vec::new(), None));
        assert!(!socket.enqueue_event("c".into(), Vec::new(), None));
        assert_eq!(socket.inner.inbound.lock().unwrap().events.len(), 2);
    }

    #[tokio::test]
    async fn closing_an_inbound_worker_discards_its_local_batch() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        let processed = Arc::new(Mutex::new(Vec::<u64>::new()));
        let started = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());
        let processed_for_handler = Arc::clone(&processed);
        let started_for_handler = Arc::clone(&started);
        let gate_for_handler = Arc::clone(&gate);
        socket.on("slow", move |_socket: Socket, args: Vec<Arg>| {
            let value = args[0].as_value().and_then(Value::as_u64).unwrap();
            let processed = Arc::clone(&processed_for_handler);
            let started = Arc::clone(&started_for_handler);
            let gate = Arc::clone(&gate_for_handler);
            async move {
                processed.lock().unwrap().push(value);
                if value == 1 {
                    started.notify_one();
                    gate.notified().await;
                }
            }
        });
        socket.mark_connected();
        // Queue a burst before the drain worker starts: the whole batch is swapped into the
        // worker-local queue, so events 2 and 3 are not in the shared queue anymore when the
        // first handler blocks below.
        for value in 1..=3u64 {
            socket.enqueue_event("slow".into(), vec![Arg::Json(json!(value))], None);
        }
        socket.start_event_loop();
        started.notified().await;
        socket.close_event_loop();
        gate.notify_one();
        for _ in 0..200 {
            if !socket.inner.inbound.lock().unwrap().draining {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(*processed.lock().unwrap(), vec![1]);
        let queue = socket.inner.inbound.lock().unwrap();
        assert!(queue.closed);
        assert!(!queue.draining);
    }

    #[tokio::test]
    async fn on_any_runs_before_specific_listeners_and_skips_lifecycle_events() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        let order = Arc::new(Mutex::new(Vec::<String>::new()));
        let order_for_any = Arc::clone(&order);
        socket.on_any(
            move |_socket: Socket, event: String, args: Vec<Arg>, ack: Option<Ack>| {
                let order = Arc::clone(&order_for_any);
                async move {
                    order.lock().unwrap().push(format!(
                        "any:{event}:{}:{}",
                        args.len(),
                        ack.is_some()
                    ));
                }
            },
        );
        let order_for_short = Arc::clone(&order);
        socket.on_any(move |_socket: Socket, event: String| {
            let order = Arc::clone(&order_for_short);
            async move {
                order.lock().unwrap().push(format!("any-short:{event}"));
            }
        });
        let order_for_socket = Arc::clone(&order);
        socket.on("hello", move |_socket: Socket, _args: Vec<Arg>| {
            let order = Arc::clone(&order_for_socket);
            async move {
                order.lock().unwrap().push("socket".to_owned());
            }
        });
        let order_for_namespace = Arc::clone(&order);
        server
            .root
            .on("hello", move |_socket: Socket, _args: Vec<Arg>| {
                let order = Arc::clone(&order_for_namespace);
                async move {
                    order.lock().unwrap().push("namespace".to_owned());
                }
            });
        let order_for_disconnect = Arc::clone(&order);
        socket.on("disconnect", move |_socket: Socket, args: Vec<Arg>| {
            let order = Arc::clone(&order_for_disconnect);
            async move {
                let reason = args[0]
                    .as_value()
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                order.lock().unwrap().push(format!("disconnect:{reason}"));
            }
        });

        let (ack, _rx) = Ack::channel();
        socket
            .dispatch_event("hello", vec![Arg::from("x")], Some(ack))
            .await;
        assert_eq!(
            *order.lock().unwrap(),
            vec![
                "any:hello:1:true".to_owned(),
                "any-short:hello".to_owned(),
                "socket".to_owned(),
                "namespace".to_owned(),
            ]
        );

        order.lock().unwrap().clear();
        socket
            .emit_lifecycle("disconnect", "client namespace disconnect")
            .await;
        assert_eq!(
            *order.lock().unwrap(),
            vec!["disconnect:client namespace disconnect"]
        );
    }

    #[tokio::test]
    async fn on_any_outgoing_observes_direct_emits_and_ignores_control_packets() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let seen_for_long = Arc::clone(&seen);
        socket.on_any_outgoing(move |_socket: Socket, event: String, args: Vec<Arg>| {
            let seen = Arc::clone(&seen_for_long);
            async move {
                seen.lock().unwrap().push(format!("{event}:{}", args.len()));
            }
        });
        let seen_for_short = Arc::clone(&seen);
        socket.on_any_outgoing(move |_socket: Socket, event: String| {
            let seen = Arc::clone(&seen_for_short);
            async move {
                seen.lock().unwrap().push(format!("short:{event}"));
            }
        });

        socket.emit("hello", vec![Arg::from(1)]).await.unwrap();
        assert_eq!(*seen.lock().unwrap(), vec!["hello:1", "short:hello"]);

        seen.lock().unwrap().clear();
        let _ = socket
            .emit_with_ack("with-ack", vec![Arg::from(2)], Duration::from_millis(5))
            .await;
        assert_eq!(*seen.lock().unwrap(), vec!["with-ack:1", "short:with-ack"]);

        // CONTROL packets (DISCONNECT here) do not go through the catch-all outgoing path.
        seen.lock().unwrap().clear();
        socket.deliver_packet(&Packet::disconnect("/"));
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cancelled_ack_wait_cleans_pending_entry_and_metric() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        for _ in 0..10 {
            let outer = tokio::time::timeout(
                Duration::from_millis(1),
                socket.emit_with_ack("hello", vec![Arg::from(1)], Duration::from_secs(30)),
            )
            .await;
            assert!(outer.is_err(), "outer timeout should cancel the ACK wait");
        }
        assert!(
            socket.inner.acks.lock().unwrap().is_empty(),
            "cancelled ACK futures must not leave entries in the pending map"
        );
        assert_eq!(server.inner.metrics.snapshot().pending_acks, 0);
    }

    #[tokio::test]
    async fn pending_ack_limit_rejects_new_requests() {
        let server = crate::server::Server::builder()
            .max_pending_acks(2)
            .build()
            .await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        // Two waits occupy the whole limit.
        let mut first = Box::pin(socket.emit_with_ack("a", Vec::new(), Duration::from_secs(30)));
        let mut second = Box::pin(socket.emit_with_ack("b", Vec::new(), Duration::from_secs(30)));
        tokio::select! {
            _ = first.as_mut() => panic!("first ack wait should stay pending"),
            _ = tokio::task::yield_now() => {}
        }
        tokio::select! {
            _ = second.as_mut() => panic!("second ack wait should stay pending"),
            _ = tokio::task::yield_now() => {}
        }
        assert_eq!(socket.inner.acks.lock().unwrap().len(), 2);
        let third = socket
            .emit_with_ack("c", Vec::new(), Duration::from_secs(1))
            .await;
        assert!(third.is_err(), "third pending ack should be rejected");
        assert_eq!(socket.inner.acks.lock().unwrap().len(), 2);
        drop(first);
        drop(second);
        assert!(socket.inner.acks.lock().unwrap().is_empty());
        assert_eq!(server.inner.metrics.snapshot().pending_acks, 0);
    }

    #[tokio::test]
    async fn concurrent_join_leave_keeps_socket_and_namespace_index_consistent() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        server.root.add_socket(&socket);
        std::thread::scope(|scope| {
            for worker in 0..8 {
                let socket = socket.clone();
                scope.spawn(move || {
                    for iteration in 0..2_000 {
                        if (worker + iteration) % 2 == 0 {
                            socket.join("race");
                        } else {
                            socket.leave("race");
                        }
                    }
                });
            }
        });
        socket.leave("race");
        assert!(!socket.in_room("race"));
        let flags = BroadcastFlags {
            rooms: vec!["race".to_owned()],
            ..Default::default()
        };
        assert!(
            server.root.matching_sockets(&flags).is_empty(),
            "room index must not retain a socket that left the room"
        );
        assert!(
            socket.rooms().contains(socket.id()),
            "own room membership must remain intact"
        );
    }

    #[tokio::test]
    async fn inbound_byte_limit_rejects_oversized_events() {
        let server = crate::server::Server::builder()
            .max_inbound_bytes(64)
            .build()
            .await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        let payload = "x".repeat(128);
        assert!(!socket.enqueue_event("big".into(), vec![Arg::from(payload.as_str())], None));
        assert_eq!(server.inner.metrics.snapshot().dropped_inbound, 1);
        assert!(socket.enqueue_event("small".into(), Vec::new(), None));
        assert_eq!(server.inner.metrics.snapshot().dropped_inbound, 1);
        assert_eq!(socket.inner.inbound.lock().unwrap().events.len(), 1);
    }

    #[tokio::test]
    async fn all_sockets_returns_cluster_socket_ids() {
        let server = crate::server::Server::builder().build().await;
        assert!(server.all_sockets().await.unwrap().is_empty());
        assert!(server.root.all_sockets().await.unwrap().is_empty());

        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        server.root.add_socket(&socket);

        let ids = server.all_sockets().await.unwrap();
        assert_eq!(ids.len(), 1);
        assert!(ids.contains(socket.id()));
        assert_eq!(server.root.all_sockets().await.unwrap(), ids);

        server.root.remove_socket(&socket);
        assert!(server.all_sockets().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn catch_all_handlers_allocate_lazily_and_track_counts() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        assert!(socket.inner.any_handlers.read().unwrap().is_none());
        assert!(socket.inner.any_outgoing_handlers.read().unwrap().is_none());
        assert_eq!(socket.inner.any_handler_count.load(Ordering::Acquire), 0);

        socket.on_any(|_socket: Socket, _event: String, _args: Vec<Arg>| async move {});
        socket.on_any_outgoing(|_socket: Socket, _event: String| async move {});
        assert_eq!(
            socket
                .inner
                .any_handlers
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            socket
                .inner
                .any_outgoing_handlers
                .read()
                .unwrap()
                .as_ref()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(socket.inner.any_handler_count.load(Ordering::Acquire), 1);
        assert_eq!(
            socket
                .inner
                .any_outgoing_handler_count
                .load(Ordering::Acquire),
            1
        );
    }
    #[tokio::test]
    async fn socket_id_arc_is_shared_across_rooms_namespace_and_room_index() {
        let server = crate::server::Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        let socket = Socket::new(
            &session.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket.mark_connected();
        server.root.add_socket(&socket);
        socket.join("shared-room");

        let id = Arc::clone(&socket.inner.id);
        {
            let sockets = server.root.inner.sockets.read().unwrap();
            let (key, mapped) = sockets
                .iter()
                .find(|(_, candidate)| candidate.id() == socket.id())
                .expect("socket present in namespace map");
            assert!(Arc::ptr_eq(key, &id));
            assert!(Arc::ptr_eq(&mapped.inner.id, &id));
        }
        {
            let rooms = socket.inner.rooms.read().unwrap();
            let own_room = rooms
                .iter()
                .find(|room| room.as_ref() == socket.id())
                .expect("own room present");
            assert!(Arc::ptr_eq(own_room, &id));
        }
        assert!(
            server.root.inner.rooms.room_key_is(socket.id(), &id),
            "own-room key in RoomIndex must share the socket id Arc"
        );
        server
            .root
            .inner
            .rooms
            .with_members(socket.id(), |members| {
                let members = members.expect("own room indexed");
                let (member_id, _) = members
                    .iter()
                    .find(|(_, candidate)| candidate.id() == socket.id())
                    .expect("socket present in own room members");
                assert!(Arc::ptr_eq(member_id, &id));
            });
        server
            .root
            .inner
            .rooms
            .with_members("shared-room", |members| {
                let members = members.expect("joined room indexed");
                let (member_id, _) = members
                    .iter()
                    .find(|(member_id, _)| member_id.as_ref() == socket.id())
                    .expect("socket present in joined room members");
                assert!(Arc::ptr_eq(member_id, &id));
            });
        let canonical_shared = socket
            .inner
            .rooms
            .read()
            .unwrap()
            .get("shared-room")
            .cloned()
            .expect("shared room in first socket");
        assert!(
            server
                .root
                .inner
                .rooms
                .room_key_is("shared-room", &canonical_shared)
        );

        // A second connected socket joining through the batched path shares the exact same
        // room-name `Arc<str>` as the room index and the first socket.
        let session2 = server.inner.create_engine_session(Handshake::default());
        let socket2 = Socket::new(
            &session2.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket2.mark_connected();
        server.root.add_socket(&socket2);
        socket2.join_many(&[
            "shared-room".to_owned(),
            "shared-room".to_owned(),
            "batch-room".to_owned(),
        ]);
        let socket2_shared = socket2
            .inner
            .rooms
            .read()
            .unwrap()
            .get("shared-room")
            .cloned()
            .expect("shared room in second socket");
        assert!(Arc::ptr_eq(&socket2_shared, &canonical_shared));
        let canonical_batch = socket2
            .inner
            .rooms
            .read()
            .unwrap()
            .get("batch-room")
            .cloned()
            .expect("batch room in second socket");
        assert!(
            server
                .root
                .inner
                .rooms
                .room_key_is("batch-room", &canonical_batch)
        );
        server
            .root
            .inner
            .rooms
            .with_members("shared-room", |members| {
                let members = members.expect("shared room indexed");
                assert_eq!(members.len(), 2);
                assert!(members.contains_key(socket.id()));
                assert!(members.contains_key(socket2.id()));
            });

        // Pre-connect joins are re-keyed to the namespace canonical room name by `add_socket`.
        let session3 = server.inner.create_engine_session(Handshake::default());
        let socket3 = Socket::new(
            &session3.client,
            &server.root,
            Arc::new(Handshake::default()),
            "/".to_owned(),
            Arc::downgrade(&server.inner),
            None,
        );
        socket3.join("shared-room");
        socket3.mark_connected();
        server.root.add_socket(&socket3);
        let socket3_shared = socket3
            .inner
            .rooms
            .read()
            .unwrap()
            .get("shared-room")
            .cloned()
            .expect("shared room in pre-connect socket");
        assert!(Arc::ptr_eq(&socket3_shared, &canonical_shared));
        server
            .root
            .inner
            .rooms
            .with_members("shared-room", |members| {
                assert_eq!(members.expect("shared room indexed").len(), 3);
            });
        session2.close("test finished");
        session3.close("test finished");
        session.close("test finished");
        server.close().await;
    }

    #[tokio::test]
    async fn lazy_local_broadcast_skips_encoding_when_no_target_matches() {
        let server = crate::server::Server::builder().build().await;
        let flags = crate::adapter::BroadcastFlags::default();
        let calls = std::sync::atomic::AtomicUsize::new(0);
        server
            .inner
            .local_broadcast_encoded_lazy("/", &flags, || {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok::<_, Error>(EncodedPacket::new(crate::packet::EncodedFrame::text(
                    axum::extract::ws::Utf8Bytes::from_static("42[\"lazy\"]"),
                    Vec::new(),
                )))
            })
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        server.close().await;
    }

    #[tokio::test]
    async fn connected_joins_rekey_after_room_recreation_and_never_leave_own_room() {
        let server = crate::server::Server::builder().build().await;
        let make_socket = |session: &Arc<crate::engine::EngineSession>| {
            let socket = Socket::new(
                &session.client,
                &server.root,
                Arc::new(Handshake::default()),
                "/".to_owned(),
                Arc::downgrade(&server.inner),
                None,
            );
            socket.mark_connected();
            server.root.add_socket(&socket);
            socket
        };
        let session1 = server.inner.create_engine_session(Handshake::default());
        let session2 = server.inner.create_engine_session(Handshake::default());
        let session3 = server.inner.create_engine_session(Handshake::default());
        let socket1 = make_socket(&session1);
        let socket2 = make_socket(&session2);

        // The own-id room uses the socket's canonical id Arc and cannot be removed by join,
        // leave, or leave_many.
        let own_key = socket1
            .inner
            .rooms
            .read()
            .unwrap()
            .get(socket1.id())
            .cloned()
            .expect("own room in socket");
        assert!(Arc::ptr_eq(&own_key, &socket1.inner.id));
        socket1.join(socket1.id());
        socket1.leave(socket1.id());
        socket1.leave_many(&[socket1.id().to_owned()]);
        let own_after = socket1
            .inner
            .rooms
            .read()
            .unwrap()
            .get(socket1.id())
            .cloned()
            .expect("own room must remain after rejected leave");
        assert!(Arc::ptr_eq(&own_after, &own_key));
        assert!(
            server
                .root
                .inner
                .rooms
                .with_members(socket1.id(), |members| members.is_some())
        );

        // Both members join, then leave; the room and its canonical key disappear.
        socket1.join("ephemeral");
        socket2.join("ephemeral");
        let first_key = socket1
            .inner
            .rooms
            .read()
            .unwrap()
            .get("ephemeral")
            .cloned()
            .expect("room in socket1");
        assert!(Arc::ptr_eq(
            &first_key,
            &socket2
                .inner
                .rooms
                .read()
                .unwrap()
                .get("ephemeral")
                .cloned()
                .expect("room in socket2")
        ));
        socket1.leave("ephemeral");
        // Still indexed while socket2 remains; the remaining socket retains the old key.
        assert!(server.root.inner.rooms.room_key_is("ephemeral", &first_key));
        socket2.leave("ephemeral");
        assert!(
            !server
                .root
                .inner
                .rooms
                .with_members("ephemeral", |members| members.is_some())
        );

        // A fresh join recreates the room under a new canonical key; later joiners share it.
        let socket3 = make_socket(&session3);
        socket3.join("ephemeral");
        let recreated_key = socket3
            .inner
            .rooms
            .read()
            .unwrap()
            .get("ephemeral")
            .cloned()
            .expect("recreated room in socket3");
        assert!(!Arc::ptr_eq(&first_key, &recreated_key));
        socket1.join("ephemeral");
        let rejoined_key = socket1
            .inner
            .rooms
            .read()
            .unwrap()
            .get("ephemeral")
            .cloned()
            .expect("rejoined room in socket1");
        assert!(Arc::ptr_eq(&rejoined_key, &recreated_key));
        assert!(
            server
                .root
                .inner
                .rooms
                .room_key_is("ephemeral", &recreated_key)
        );
        assert_eq!(
            server
                .root
                .inner
                .rooms
                .with_members("ephemeral", |members| {
                    members.expect("ephemeral indexed").len()
                }),
            2
        );
        session1.close("test finished");
        session2.close("test finished");
        session3.close("test finished");
        server.close().await;
    }
}
