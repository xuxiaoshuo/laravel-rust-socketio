//! The Socket.IO `Socket` — one client connection to one namespace.

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::oneshot;

use crate::adapter::BroadcastFlags;
use crate::arg::{Ack, Arg, Handshake, IntoArgs, IntoRooms};
use crate::broadcast::{Broadcast, event_args};
use crate::client::Client;
use crate::engine::EnginePacket;
use crate::error::Error;
use crate::namespace::{Namespace, NamespaceInner};
use crate::packet::Packet;
use crate::server::ServerInner;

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

pub(crate) struct SocketInner {
    pub id: String,
    pub nsp: String,
    pub handshake: Handshake,
    pub recovered: bool,
    pub pid: Option<String>,
    pub client: Arc<Client>,
    pub namespace: Weak<NamespaceInner>,
    pub server: Weak<ServerInner>,
    pub data: RwLock<Value>,
    pub rooms: RwLock<HashSet<String>>,
    pub acks: Mutex<HashMap<u64, oneshot::Sender<Vec<Arg>>>>,
    pub next_ack_id: AtomicU64,
    pub connected: AtomicBool,
    pub handlers: RwLock<HashMap<String, Vec<EventHandler>>>,
    pub missed: Mutex<Vec<Packet>>,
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
        handshake: Handshake,
        nsp: String,
        server: Weak<ServerInner>,
        pid: Option<String>,
    ) -> Self {
        let id = crate::util::random_id(15);
        Self {
            inner: Arc::new(SocketInner {
                id,
                nsp,
                handshake,
                recovered: false,
                pid,
                client: Arc::clone(client),
                namespace: Arc::downgrade(&namespace.inner),
                server,
                data: RwLock::new(Value::Null),
                rooms: RwLock::new(HashSet::new()),
                acks: Mutex::new(HashMap::new()),
                next_ack_id: AtomicU64::new(0),
                connected: AtomicBool::new(false),
                handlers: RwLock::new(HashMap::new()),
                missed: Mutex::new(Vec::new()),
            }),
        }
    }

    pub(crate) fn new_restored(
        client: &Arc<Client>,
        namespace: &Namespace,
        handshake: Handshake,
        restored: crate::adapter::RestoredSession,
        nsp: String,
        server: Weak<ServerInner>,
        pid: String,
    ) -> Self {
        let socket = Self {
            inner: Arc::new(SocketInner {
                id: restored.sid,
                nsp,
                handshake,
                recovered: true,
                pid: Some(pid),
                client: Arc::clone(client),
                namespace: Arc::downgrade(&namespace.inner),
                server,
                data: RwLock::new(restored.data),
                rooms: RwLock::new(HashSet::new()),
                acks: Mutex::new(HashMap::new()),
                next_ack_id: AtomicU64::new(0),
                connected: AtomicBool::new(false),
                handlers: RwLock::new(HashMap::new()),
                missed: Mutex::new(restored.missed),
            }),
        };
        for room in restored.rooms {
            socket.join(room);
        }
        socket
    }

    /// The socket id (unique per namespace connection).
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// The namespace name, such as `/` or `/admin`.
    pub fn nsp(&self) -> &str {
        &self.inner.nsp
    }

    /// Whether the socket is currently connected.
    pub fn connected(&self) -> bool {
        self.inner.connected.load(Ordering::SeqCst)
    }

    /// Whether this socket was restored by connection state recovery.
    pub fn recovered(&self) -> bool {
        self.inner.recovered
    }

    /// The private session id used by connection state recovery, when enabled.
    pub fn pid(&self) -> Option<&str> {
        self.inner.pid.as_deref()
    }

    /// Handshake information of the underlying connection (headers, query, auth, address...).
    pub fn handshake(&self) -> &Handshake {
        &self.inner.handshake
    }

    /// The socket's `data` attribute (a free-form JSON value persisted across recovery).
    pub fn data(&self) -> Value {
        self.inner.data.read().expect("socket data poisoned").clone()
    }

    /// Replace the socket's `data` attribute.
    pub fn set_data(&self, data: Value) {
        *self.inner.data.write().expect("socket data poisoned") = data;
    }

    /// The rooms the socket is currently in (always includes its own id).
    pub fn rooms(&self) -> HashSet<String> {
        self.inner.rooms.read().expect("socket rooms poisoned").clone()
    }

    /// Whether the socket is in `room`.
    pub fn in_room(&self, room: &str) -> bool {
        self.inner.rooms.read().expect("socket rooms poisoned").contains(room)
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
        self.inner
            .handlers
            .write()
            .expect("socket handlers poisoned")
            .entry(event.to_owned())
            .or_default()
            .push(handler);
        self
    }

    /// Emit an event to this socket only.
    ///
    /// Like the official server, a direct emit is written straight to the socket's transport:
    /// it carries no recovery offset and is not replayed after a disconnection (use
    /// [`Socket::to`] with the socket id, or a namespace broadcast, for events that must be
    /// recoverable).
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        if !self.connected() {
            return Ok(());
        }
        let packet = Packet::event(self.nsp(), event_args(event, args), None);
        self.deliver_packet(&packet);
        Ok(())
    }

    /// Emit an event and wait for the client's acknowledgement.
    pub async fn emit_with_ack(&self, event: &str, args: impl IntoArgs, timeout: Duration) -> Result<Vec<Arg>, Error> {
        if !self.connected() {
            return Err(Error::Closed);
        }
        let id = self.inner.next_ack_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.inner.acks.lock().expect("socket acks poisoned").insert(id, tx);
        let packet = Packet::event(self.nsp(), event_args(event, args), Some(id));
        self.deliver_packet(&packet);
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(args)) => Ok(args),
            _ => {
                self.inner.acks.lock().expect("socket acks poisoned").remove(&id);
                Err(Error::AckTimeout {
                    responses: Vec::new(),
                    timed_out: vec![self.id().to_owned()],
                })
            }
        }
    }

    /// Join one or more rooms.
    pub fn join(&self, rooms: impl IntoRooms) -> &Self {
        let Some(namespace) = self.namespace() else {
            return self;
        };
        for room in rooms.into_rooms() {
            if room == self.id() {
                continue;
            }
            self.inner.rooms.write().expect("socket rooms poisoned").insert(room.clone());
            namespace
                .inner
                .rooms
                .write()
                .expect("namespace rooms poisoned")
                .entry(room)
                .or_default()
                .insert(self.id().to_owned());
        }
        self
    }

    /// Leave a room.
    pub fn leave(&self, room: &str) -> &Self {
        if room == self.id() {
            return self;
        }
        let Some(namespace) = self.namespace() else {
            return self;
        };
        self.inner.rooms.write().expect("socket rooms poisoned").remove(room);
        let mut rooms = namespace.inner.rooms.write().expect("namespace rooms poisoned");
        if let Some(members) = rooms.get_mut(room) {
            members.remove(&self.inner.id);
            if members.is_empty() {
                rooms.remove(room);
            }
        }
        self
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
        let flags = BroadcastFlags {
            except_socket: Some(self.id().to_owned()),
            ..Default::default()
        };
        Broadcast {
            server: self.server().expect("socket server is gone"),
            nsp: self.nsp().to_owned(),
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
        self.inner.namespace.upgrade().map(|inner| Namespace { inner })
    }

    pub(crate) fn client(&self) -> &Arc<Client> {
        &self.inner.client
    }

    pub(crate) fn mark_connected(&self) {
        self.inner.connected.store(true, Ordering::SeqCst);
        // Every socket automatically joins a room named after its id.
        let id = self.inner.id.clone();
        self.inner.rooms.write().expect("socket rooms poisoned").insert(id.clone());
        if let Some(namespace) = self.namespace() {
            namespace
                .inner
                .rooms
                .write()
                .expect("namespace rooms poisoned")
                .entry(id.clone())
                .or_default()
                .insert(id);
        }
    }

    pub(crate) fn take_missed(&self) -> Vec<Packet> {
        std::mem::take(&mut *self.inner.missed.lock().expect("socket missed poisoned"))
    }

    /// Write a Socket.IO packet (text + binary attachments) to the Engine.IO transport.
    pub(crate) fn deliver_packet(&self, packet: &Packet) {
        let Some(engine) = self.inner.client.engine() else {
            return;
        };
        match packet.encode() {
            Ok((text, attachments)) => {
                engine.send(EnginePacket::Message(text));
                for attachment in attachments {
                    engine.send(EnginePacket::MessageBinary(attachment));
                }
            }
            Err(error) => {
                tracing::error!(%error, "failed to encode outgoing Socket.IO packet");
            }
        }
    }

    /// Emit an already-built EVENT packet to this socket and wait for its acknowledgement.
    /// The packet's `id` is assigned by this method.
    pub(crate) async fn emit_packet_with_ack(&self, packet: &Packet, timeout: Duration) -> Result<Vec<Arg>, ()> {
        if !self.connected() {
            return Err(());
        }
        let id = self.inner.next_ack_id.fetch_add(1, Ordering::SeqCst);
        let (tx, rx) = oneshot::channel();
        self.inner.acks.lock().expect("socket acks poisoned").insert(id, tx);
        let mut stamped = packet.clone();
        stamped.id = Some(id);
        self.deliver_packet(&stamped);
        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(args)) => Ok(args),
            _ => {
                self.inner.acks.lock().expect("socket acks poisoned").remove(&id);
                Err(())
            }
        }
    }

    pub(crate) fn complete_ack(&self, id: u64, args: Vec<Arg>) {
        let sender = self.inner.acks.lock().expect("socket acks poisoned").remove(&id);
        if let Some(sender) = sender {
            let _ = sender.send(args);
        }
    }

    /// Fail acknowledgements that are still pending (called on disconnect).
    pub(crate) fn drop_pending_acks(&self) {
        self.inner.acks.lock().expect("socket acks poisoned").clear();
    }

    /// Run every listener registered for `event` on this socket, the namespace, and (for
    /// `"disconnect"` / `"disconnecting"`) only socket listeners.
    pub(crate) fn dispatch_event(&self, event: &str, args: Vec<Arg>, ack: Option<Ack>) {
        let socket_handlers = self
            .inner
            .handlers
            .read()
            .expect("socket handlers poisoned")
            .get(event)
            .cloned()
            .unwrap_or_default();
        let namespace_handlers = if event == "disconnect" || event == "disconnecting" {
            Vec::new()
        } else {
            self.namespace()
                .map(|namespace| namespace.handlers_for(event))
                .unwrap_or_default()
        };
        for handler in socket_handlers.into_iter().chain(namespace_handlers) {
            let socket = self.clone();
            let args = args.clone();
            let ack = ack.clone();
            tokio::spawn(async move {
                handler(socket, args, ack).await;
            });
        }
    }

    /// Emit a server-side lifecycle event (`disconnect`, `disconnecting`) to this socket's
    /// listeners.
    pub(crate) fn emit_lifecycle(&self, event: &'static str, reason: &'static str) {
        self.dispatch_event(event, vec![Arg::from(reason)], None);
    }
}