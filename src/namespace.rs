//! Namespaces group sockets and their event handlers (for example `/` and `/admin`).

use std::cell::RefCell;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, RwLock, Weak};
use std::time::Duration;

use arc_swap::ArcSwap;

use crate::adapter::{BroadcastFlags, RemoteSocket};
use crate::arg::{Arg, ConnectError, IntoArgs, IntoRooms};
use crate::broadcast::Broadcast;
use crate::error::Error;
use crate::server::ServerInner;
use crate::socket::{EventHandler, IntoEventHandler, Socket};
use crate::util::{FastHashMap, FastHashSet};

/// Guard returned by [`Namespace::pin_pending`]: keeps a dynamic namespace alive while a
/// connection is in progress and triggers reclamation when it is dropped. Static namespaces
/// are never reclaimed, so their guard is empty and costs no atomics or `Arc` clone.
pub(crate) struct PendingNamespaceGuard(Option<Namespace>);

impl Drop for PendingNamespaceGuard {
    fn drop(&mut self) {
        let Some(namespace) = &self.0 else {
            return;
        };
        let inner = &namespace.inner;
        inner.pending.fetch_sub(1, Ordering::SeqCst);
        if inner.pending.load(Ordering::SeqCst) > 0 {
            return;
        }
        let empty = inner.sockets.read().expect("namespace poisoned").is_empty();
        if empty && let Some(server) = inner.server.upgrade() {
            server.maybe_reclaim_namespace(namespace);
        }
    }
}

/// Boxed future returned by connection handlers.
pub type ConnectionFuture = Pin<Box<dyn Future<Output = ()> + Send>>;
/// A `connection` listener.
pub type ConnectionHandler = Arc<dyn Fn(Socket) -> ConnectionFuture + Send + Sync>;
/// Boxed future returned by connection middlewares.
pub type MiddlewareFuture = Pin<Box<dyn Future<Output = Result<(), ConnectError>> + Send>>;
/// A connection middleware: receives the (not yet connected) socket and accepts or rejects
/// it with a [`ConnectError`].
pub type MiddlewareFn = Arc<dyn Fn(Socket) -> MiddlewareFuture + Send + Sync>;

/// Converts a closure `|socket| async { ... }` into a [`ConnectionHandler`].
pub trait IntoConnectionHandler {
    /// Convert into a connection handler.
    fn into_connection_handler(self) -> ConnectionHandler;
}

impl<F, Fut> IntoConnectionHandler for F
where
    F: Fn(Socket) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn into_connection_handler(self) -> ConnectionHandler {
        Arc::new(move |socket| Box::pin(self(socket)))
    }
}

/// Namespace-level event listeners. Shared with every connected socket (as an `Arc` to this
/// registry, not to the namespace itself, so dynamic namespaces can still be reclaimed), which
/// lets dispatch read listeners without upgrading the namespace `Weak` or taking a lock when
/// the namespace has no listeners at all.
pub(crate) struct NamespaceHandlerRegistry {
    /// Immutable snapshot of event → handlers; registration publishes a new snapshot.
    /// Dispatch loads the current snapshot without taking any lock.
    handlers: ArcSwap<FastHashMap<String, Arc<Vec<EventHandler>>>>,
    count: AtomicUsize,
}

impl NamespaceHandlerRegistry {
    fn new() -> Self {
        Self {
            handlers: ArcSwap::from_pointee(FastHashMap::default()),
            count: AtomicUsize::new(0),
        }
    }

    fn copy_from(&self, other: &Self) {
        self.handlers.store(other.handlers.load_full());
        let count = other.count.load(Ordering::Acquire);
        self.count.store(count, Ordering::Release);
    }

    fn register(&self, event: &str, handler: EventHandler) {
        let current = self.handlers.load_full();
        let mut next = current.as_ref().clone();
        match next.entry(event.to_owned()) {
            Entry::Occupied(mut entry) => Arc::make_mut(entry.get_mut()).push(handler),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(vec![handler]));
            }
        }
        self.handlers.store(Arc::new(next));
        self.count.fetch_add(1, Ordering::Release);
    }

    pub(crate) fn lookup(&self, event: &str) -> Option<Arc<Vec<EventHandler>>> {
        if self.count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.handlers.load().get(event).cloned()
    }
}

/// Maximum number of room-index shards per namespace. Power-of-two shard counts let the
/// shard lookup use a bit mask instead of a division.
const MAX_ROOM_SHARDS: usize = 32;

/// Sharded room index: `Vec<RwLock<room → members>>`. Reads and writes only lock the shard
/// owning the room's hash, so activity in different rooms runs concurrently.
type RoomMembers = FastHashMap<Arc<str>, Socket>;
type RoomShard = RwLock<FastHashMap<Arc<str>, RoomMembers>>;

pub(crate) struct RoomIndex {
    shards: Vec<RoomShard>,
    mask: usize,
}

impl RoomIndex {
    fn new() -> Self {
        let cpus = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(4)
            .next_power_of_two()
            .clamp(1, MAX_ROOM_SHARDS);
        let shards = (0..cpus)
            .map(|_| RwLock::new(FastHashMap::default()))
            .collect();
        Self {
            shards,
            mask: cpus - 1,
        }
    }

    #[inline]
    fn shard(&self, room: &str) -> &RoomShard {
        let mut hash = 0x811c_9dc5u32;
        for byte in room.as_bytes() {
            hash ^= u32::from(*byte);
            hash = hash.wrapping_mul(0x0100_0193);
        }
        &self.shards[hash as usize & self.mask]
    }

    pub(crate) fn insert_member(
        &self,
        room: &Arc<str>,
        socket_id: &Arc<str>,
        socket: &Socket,
    ) -> Arc<str> {
        self.insert_member_inner(room.as_ref(), Some(room), socket_id, socket)
    }

    /// Insert a member using a borrowed room name, returning the canonical `Arc<str>` stored
    /// in the room index. Only a brand-new room pays for an `Arc<str>` allocation; joining an
    /// existing room (or an already joined socket) reuses the index's shared key.
    pub(crate) fn insert_member_str(
        &self,
        room: &str,
        socket_id: &Arc<str>,
        socket: &Socket,
    ) -> Arc<str> {
        self.insert_member_inner(room, None, socket_id, socket)
    }

    fn insert_member_inner(
        &self,
        room: &str,
        seed: Option<&Arc<str>>,
        socket_id: &Arc<str>,
        socket: &Socket,
    ) -> Arc<str> {
        let mut shard = self.shard(room).write().expect("namespace poisoned");
        if let Some((key, _)) = shard.get_key_value(room) {
            let canonical = Arc::clone(key);
            if let Some(members) = shard.get_mut(room)
                && let Entry::Vacant(slot) = members.entry(Arc::clone(socket_id))
            {
                slot.insert(socket.clone());
            }
            return canonical;
        }
        let canonical: Arc<str> = seed.map(Arc::clone).unwrap_or_else(|| Arc::from(room));
        let mut members = FastHashMap::default();
        members.insert(Arc::clone(socket_id), socket.clone());
        shard.insert(Arc::clone(&canonical), members);
        canonical
    }

    pub(crate) fn remove_member(&self, room: &str, socket_id: &str) {
        let mut shard = self.shard(room).write().expect("namespace poisoned");
        let empty = if let Some(members) = shard.get_mut(room) {
            members.remove(socket_id);
            members.is_empty()
        } else {
            false
        };
        if empty {
            shard.remove(room);
        }
    }

    #[cfg(test)]
    pub(crate) fn room_key_is(&self, room: &str, expected: &Arc<str>) -> bool {
        let shard = self.shard(room).read().expect("namespace poisoned");
        shard
            .get_key_value(room)
            .is_some_and(|(key, _)| Arc::ptr_eq(key, expected))
    }

    pub(crate) fn with_members<R>(
        &self,
        room: &str,
        f: impl FnOnce(Option<&RoomMembers>) -> R,
    ) -> R {
        let shard = self.shard(room).read().expect("namespace poisoned");
        f(shard.get(room))
    }
}

pub(crate) struct NamespaceInner {
    /// Shared with every socket and client-map key in this namespace, so connecting a socket
    /// only bumps a refcount instead of allocating another namespace string.
    pub name: Arc<str>,
    pub server: Weak<ServerInner>,
    /// `true` for instances created from a regex namespace template: they are reclaimed
    /// once their last socket disconnects and no connection is pending.
    pub dynamic: bool,
    /// Number of connections currently resolving this namespace (between the namespace
    /// lookup and the end of the CONNECT handling).
    pub pending: AtomicUsize,
    pub sockets: RwLock<FastHashMap<Arc<str>, Socket>>,
    /// Sharded room name → member sockets. Members hold the `Socket` handle directly so a
    /// room-targeted broadcast never has to look each id up in `sockets` again (and never
    /// needs to acquire the namespace `sockets` read lock). Sharding by a hash of the room
    /// name spreads join/leave/broadcast lock contention across cores; operations touching
    /// several rooms acquire one shard lock at a time and never nest locks.
    pub rooms: RoomIndex,
    pub connection_handlers: RwLock<Vec<ConnectionHandler>>,
    pub connection_count: AtomicUsize,
    /// Copy-on-write handler lists shared with dispatch (`Arc` clone per event instead of a
    /// `Vec` allocation).
    pub handlers: Arc<NamespaceHandlerRegistry>,
    pub middleware: RwLock<Vec<MiddlewareFn>>,
    pub middleware_count: AtomicUsize,
}

thread_local! {
    /// Reused dedup set for multi-room broadcasts, keyed by the selected socket's `Arc`
    /// address (cheap, no id string clone or extra lifetime coupling to room members).
    static SEEN_SOCKETS_SCRATCH: RefCell<FastHashSet<usize>> = RefCell::new(FastHashSet::default());
    /// Reused excluded-member pointer set for `except(...)` broadcasts. Building it once
    /// from the room index avoids taking every candidate socket's rooms read lock and
    /// scanning the except list for every selected socket.
    static EXCLUDED_SOCKETS_SCRATCH: RefCell<FastHashSet<usize>> = RefCell::new(FastHashSet::default());
    /// Reused room-name snapshot buffer for `add_socket` / `remove_socket`: a socket usually
    /// has 1–2 rooms, so copying them into a temporary `Vec` per connect/disconnect only to
    /// release the socket room lock before taking the namespace room lock would allocate on
    /// every connection churn. Nested use falls back to a temporary `Vec`.
    static ROOM_SNAPSHOT_SCRATCH: RefCell<Vec<Arc<str>>> = const { RefCell::new(Vec::new()) };
}

/// Copy the socket's rooms into the reused thread-local buffer, drop the socket rooms lock
/// first, then run `f` with the snapshot. Keeps the lock order identical to room matching
/// (never hold a socket room lock while acquiring a namespace room lock).
fn with_socket_rooms_snapshot<R>(socket: &Socket, f: impl FnOnce(&[Arc<str>]) -> R) -> R {
    ROOM_SNAPSHOT_SCRATCH.with(|scratch| {
        if let Ok(mut buffer) = scratch.try_borrow_mut() {
            {
                let rooms = socket.inner.rooms.read().expect("socket rooms poisoned");
                buffer.clear();
                buffer.extend(rooms.iter().cloned());
            }
            f(&buffer)
        } else {
            let snapshot: Vec<Arc<str>> = socket
                .inner
                .rooms
                .read()
                .expect("socket rooms poisoned")
                .iter()
                .cloned()
                .collect();
            f(&snapshot)
        }
    })
}

/// Build the pointer set of sockets that belong to any `except` room from the sharded room
/// index. Each except room needs one read lock instead of locking every candidate socket's
/// own room set during matching.
fn fill_excluded_sockets(
    rooms_map: &RoomIndex,
    except: &[String],
    excluded: &mut FastHashSet<usize>,
) {
    excluded.clear();
    for room in except {
        rooms_map.with_members(room, |members| {
            let Some(members) = members else {
                return;
            };
            excluded.extend(
                members
                    .values()
                    .map(|socket| Arc::as_ptr(&socket.inner) as usize),
            );
        });
    }
}

fn collect_room_matches(
    rooms_map: &RoomIndex,
    flags: &BroadcastFlags,
    selected: &mut Vec<Socket>,
    seen: &mut FastHashSet<usize>,
    excluded: Option<&FastHashSet<usize>>,
) {
    seen.clear();
    for room in &flags.rooms {
        rooms_map.with_members(room, |members| {
            let Some(members) = members else {
                return;
            };
            for (id, socket) in members {
                if flags.except_socket.as_deref() == Some(id.as_ref()) {
                    continue;
                }
                let key = Arc::as_ptr(&socket.inner) as usize;
                if excluded.is_some_and(|excluded| excluded.contains(&key)) {
                    continue;
                }
                if !seen.insert(key) {
                    continue;
                }
                selected.push(socket.clone());
            }
        });
    }
}

/// A Socket.IO namespace. Cloning a `Namespace` is cheap and refers to the same namespace.
#[derive(Clone)]
pub struct Namespace {
    pub(crate) inner: Arc<NamespaceInner>,
}

impl std::fmt::Debug for Namespace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Namespace")
            .field("name", &self.inner.name)
            .finish()
    }
}

impl Namespace {
    pub(crate) fn new(name: &str, server: &Weak<ServerInner>) -> Self {
        Self::create(name, server, false)
    }

    fn create(name: &str, server: &Weak<ServerInner>, dynamic: bool) -> Self {
        Self {
            inner: Arc::new(NamespaceInner {
                name: Arc::from(name),
                server: Weak::clone(server),
                dynamic,
                pending: AtomicUsize::new(0),
                sockets: RwLock::new(FastHashMap::default()),
                rooms: RoomIndex::new(),
                connection_handlers: RwLock::new(Vec::new()),
                connection_count: AtomicUsize::new(0),
                handlers: Arc::new(NamespaceHandlerRegistry::new()),
                middleware: RwLock::new(Vec::new()),
                middleware_count: AtomicUsize::new(0),
            }),
        }
    }

    /// Create a dynamic namespace from a template namespace (regex namespaces).
    pub(crate) fn from_template(
        name: &str,
        template: &Namespace,
        server: &Arc<ServerInner>,
    ) -> Self {
        let namespace = Self::create(name, &Arc::downgrade(server), true);
        {
            let copy = template
                .inner
                .connection_handlers
                .read()
                .expect("namespace poisoned")
                .clone();
            *namespace
                .inner
                .connection_handlers
                .write()
                .expect("namespace poisoned") = copy;
            namespace.inner.connection_count.store(
                template.inner.connection_count.load(Ordering::Acquire),
                Ordering::Release,
            );
        }
        namespace.inner.handlers.copy_from(&template.inner.handlers);
        {
            let copy = template
                .inner
                .middleware
                .read()
                .expect("namespace poisoned")
                .clone();
            *namespace
                .inner
                .middleware
                .write()
                .expect("namespace poisoned") = copy;
            namespace.inner.middleware_count.store(
                template.inner.middleware_count.load(Ordering::Acquire),
                Ordering::Release,
            );
        }
        namespace
    }

    /// The namespace name, starting with `/`.
    pub fn name(&self) -> &str {
        self.inner.name.as_ref()
    }

    /// Register a listener called when a socket connects to this namespace.
    ///
    /// ```
    /// # use laravel_socketio::prelude::*;
    /// # async fn example(io: Server) {
    /// io.of("/chat").on_connection(|socket: Socket| async move {
    ///     let _ = socket.emit("welcome", "hello").await;
    /// });
    /// # }
    /// ```
    pub fn on_connection<H: IntoConnectionHandler>(&self, handler: H) -> &Self {
        let handler = handler.into_connection_handler();
        let mut handlers = self
            .inner
            .connection_handlers
            .write()
            .expect("namespace poisoned");
        handlers.push(handler);
        self.inner
            .connection_count
            .store(handlers.len(), Ordering::Release);
        drop(handlers);
        self
    }

    /// Register a listener for a client event sent to any socket of this namespace.
    pub fn on<H, T>(&self, event: &str, handler: H) -> &Self
    where
        H: IntoEventHandler<T> + 'static,
        T: 'static,
    {
        let handler = handler.into_event_handler();
        self.inner.handlers.register(event, handler);
        self
    }

    /// Add a connection middleware.
    ///
    /// Middlewares run in registration order before the socket is connected; returning an
    /// error sends a `CONNECT_ERROR` packet to the client.
    pub fn r#use<F, Fut>(&self, middleware: F) -> &Self
    where
        F: Fn(Socket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ConnectError>> + Send + 'static,
    {
        let handler: MiddlewareFn = Arc::new(move |socket| {
            let future: MiddlewareFuture = Box::pin(middleware(socket));
            future
        });
        let mut middlewares = self.inner.middleware.write().expect("namespace poisoned");
        middlewares.push(handler);
        self.inner
            .middleware_count
            .store(middlewares.len(), Ordering::Release);
        drop(middlewares);
        self
    }

    /// Alias of `Namespace::r#use`.
    pub fn use_middleware<F, Fut>(&self, middleware: F) -> &Self
    where
        F: Fn(Socket) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), ConnectError>> + Send + 'static,
    {
        self.r#use(middleware)
    }

    /// The sockets currently connected to this namespace on this node.
    pub fn sockets(&self) -> Vec<Socket> {
        self.inner
            .sockets
            .read()
            .expect("namespace poisoned")
            .values()
            .cloned()
            .collect()
    }

    /// Emit an event to every socket in this namespace.
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        self.broadcast().emit(event, args).await
    }

    /// Emit an event to every socket in this namespace and collect acknowledgements.
    pub async fn emit_with_ack(
        &self,
        event: &str,
        args: impl IntoArgs,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        self.broadcast().emit_with_ack(event, args).await
    }

    /// Start a broadcast to the sockets in `room`.
    pub fn to(&self, room: impl IntoRooms) -> Broadcast {
        self.broadcast().to(room)
    }

    /// Alias of [`Namespace::to`].
    pub fn in_(&self, room: impl IntoRooms) -> Broadcast {
        self.to(room)
    }

    /// Start a broadcast excluding the sockets in `rooms`.
    pub fn except(&self, rooms: impl IntoRooms) -> Broadcast {
        self.broadcast().except(rooms)
    }

    /// Start a broadcast to every socket of this namespace.
    pub fn broadcast(&self) -> Broadcast {
        Broadcast {
            server: self
                .inner
                .server
                .upgrade()
                .expect("namespace server is gone"),
            namespace: self.clone(),
            flags: crate::broadcast::default_broadcast_flags(),
        }
    }

    /// Only target sockets connected to this node.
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

    /// List the sockets matching the broadcast flags across the cluster.
    pub async fn fetch_sockets(&self) -> Result<Vec<RemoteSocket>, Error> {
        self.broadcast().fetch_sockets().await
    }

    /// Set of every socket id connected to this namespace across the cluster
    /// (the official `io.of(name).allSockets()`).
    pub async fn all_sockets(&self) -> Result<std::collections::HashSet<String>, Error> {
        Ok(self
            .broadcast()
            .fetch_sockets()
            .await?
            .into_iter()
            .map(|socket| socket.id)
            .collect())
    }

    /// Make the selected sockets join `rooms`.
    pub async fn sockets_join(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        self.broadcast().sockets_join(rooms).await
    }

    /// Make the selected sockets leave `rooms`.
    pub async fn sockets_leave(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        self.broadcast().sockets_leave(rooms).await
    }

    /// Disconnect the selected sockets.
    pub async fn disconnect_sockets(&self, close: bool) -> Result<(), Error> {
        self.broadcast().disconnect_sockets(close).await
    }

    /// Pin this namespace while a connection is being established: a dynamic namespace is
    /// not reclaimed until the returned guard is dropped and every socket has left.
    pub(crate) fn pin_pending(&self) -> PendingNamespaceGuard {
        if self.inner.dynamic {
            self.inner.pending.fetch_add(1, Ordering::SeqCst);
            PendingNamespaceGuard(Some(self.clone()))
        } else {
            PendingNamespaceGuard(None)
        }
    }

    pub(crate) fn has_middlewares(&self) -> bool {
        self.inner.middleware_count.load(Ordering::Acquire) != 0
    }

    pub(crate) fn has_connection_handlers(&self) -> bool {
        self.inner.connection_count.load(Ordering::Acquire) != 0
    }

    pub(crate) fn connection_handlers(&self) -> Vec<ConnectionHandler> {
        if !self.has_connection_handlers() {
            return Vec::new();
        }
        self.inner
            .connection_handlers
            .read()
            .expect("namespace poisoned")
            .clone()
    }

    pub(crate) fn middleware_list(&self) -> Vec<MiddlewareFn> {
        if !self.has_middlewares() {
            return Vec::new();
        }
        self.inner
            .middleware
            .read()
            .expect("namespace poisoned")
            .clone()
    }

    pub(crate) fn add_socket(&self, socket: &Socket) {
        if let Some(server) = self.inner.server.upgrade() {
            crate::metrics::Metrics::inc(&server.metrics.sockets_total);
            crate::metrics::Metrics::inc(&server.metrics.sockets_active);
        }
        self.inner
            .sockets
            .write()
            .expect("namespace poisoned")
            .insert(Arc::clone(&socket.inner.id), socket.clone());
        // Hold the socket's room-operation lock while snapshotting and indexing its rooms so
        // a concurrent leave()/join() cannot interleave between the snapshot and the insert.
        // Rooms joined before the socket was marked connected (constructor defaults and
        // connection middleware) are indexed now, after the socket is visible in `sockets`.
        let _room_guard = socket
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        with_socket_rooms_snapshot(socket, |socket_rooms| {
            for room in socket_rooms {
                let canonical = self
                    .inner
                    .rooms
                    .insert_member(room, &socket.inner.id, socket);
                if !Arc::ptr_eq(room, &canonical) {
                    // Re-key the socket's own room set to the canonical index key so sockets
                    // sharing a room stop holding duplicate room-name allocations.
                    let mut socket_rooms =
                        socket.inner.rooms.write().expect("socket rooms poisoned");
                    if socket_rooms.remove(room.as_ref()) {
                        socket_rooms.insert(canonical);
                    }
                }
            }
        });
    }

    /// Remove a socket from the namespace maps and the rooms it had joined.
    ///
    /// Only the socket's own room set is touched (typically 1–2 rooms), instead of scanning
    /// every room in the namespace; the old scan made a mass disconnect O(N²).
    pub(crate) fn remove_socket(&self, socket: &Socket) -> Option<Socket> {
        let socket_id = socket.id();
        // Serialize with per-socket join/leave and wait for an in-flight membership update to
        // finish before snapshotting: whatever rooms the socket has at this point are removed
        // from the index as one atomic per-socket operation.
        let _room_guard = socket
            .inner
            .room_ops
            .lock()
            .expect("socket room ops poisoned");
        let removed = self
            .inner
            .sockets
            .write()
            .expect("namespace poisoned")
            .remove(socket_id);
        // Clone-and-drop before locking the namespace rooms: a socket typically has only a
        // couple of rooms, and never holding both locks in opposite orders avoids deadlocks
        // with room matching.
        with_socket_rooms_snapshot(socket, |socket_rooms| {
            for room in socket_rooms {
                self.inner.rooms.remove_member(room.as_ref(), socket_id);
            }
        });
        removed
    }

    /// Remove a socket from a single room's member index.
    #[allow(dead_code)]
    pub(crate) fn remove_from_room(&self, socket_id: &str, room: &str) {
        self.inner.rooms.remove_member(room, socket_id);
    }

    /// The local sockets selected by `flags`.
    ///
    /// Room membership is checked while holding the socket's room lock: no per-socket room
    /// set is cloned, which matters when broadcasting to thousands of sockets.
    pub(crate) fn matching_sockets(&self, flags: &BroadcastFlags) -> Vec<Socket> {
        let mut selected = Vec::new();
        self.matching_sockets_into(flags, &mut selected);
        selected
    }

    /// Fill `selected` with the local sockets matching `flags`, reusing the caller's buffer
    /// so hot broadcast paths do not allocate a fresh `Vec` per broadcast.
    pub(crate) fn matching_sockets_into(&self, flags: &BroadcastFlags, selected: &mut Vec<Socket>) {
        selected.clear();
        if flags.except.is_empty() {
            self.matching_sockets_prepared(flags, selected, None);
            return;
        }
        EXCLUDED_SOCKETS_SCRATCH.with(|scratch| {
            if let Ok(mut excluded) = scratch.try_borrow_mut() {
                fill_excluded_sockets(&self.inner.rooms, &flags.except, &mut excluded);
                self.matching_sockets_prepared(flags, selected, Some(&excluded));
            } else {
                let mut excluded = FastHashSet::default();
                fill_excluded_sockets(&self.inner.rooms, &flags.except, &mut excluded);
                self.matching_sockets_prepared(flags, selected, Some(&excluded));
            }
        });
    }

    fn matching_sockets_prepared(
        &self,
        flags: &BroadcastFlags,
        selected: &mut Vec<Socket>,
        excluded: Option<&FastHashSet<usize>>,
    ) {
        if flags.rooms.is_empty() {
            let sockets = self.inner.sockets.read().expect("namespace poisoned");
            if sockets.is_empty() {
                return;
            }
            for (id, socket) in sockets.iter() {
                if flags.except_socket.as_deref() == Some(id.as_ref()) {
                    continue;
                }
                if excluded.is_some_and(|set| set.contains(&(Arc::as_ptr(&socket.inner) as usize)))
                {
                    continue;
                }
                selected.push(socket.clone());
            }
            return;
        }
        // Room-targeted broadcasts only need the room index: members carry their `Socket`
        // directly, so the namespace `sockets` read lock is not acquired at all.
        // Fast path for the common `to("room")` case: one room never needs a `seen` set.
        if flags.rooms.len() == 1 {
            self.inner.rooms.with_members(&flags.rooms[0], |members| {
                let Some(members) = members else {
                    return;
                };
                for (id, socket) in members {
                    if flags.except_socket.as_deref() == Some(id.as_ref()) {
                        continue;
                    }
                    if excluded
                        .is_some_and(|set| set.contains(&(Arc::as_ptr(&socket.inner) as usize)))
                    {
                        continue;
                    }
                    selected.push(socket.clone());
                }
            });
            return;
        }
        SEEN_SOCKETS_SCRATCH.with(|scratch| {
            if let Ok(mut seen) = scratch.try_borrow_mut() {
                collect_room_matches(&self.inner.rooms, flags, selected, &mut seen, excluded);
            } else {
                let mut seen = FastHashSet::default();
                collect_room_matches(&self.inner.rooms, flags, selected, &mut seen, excluded);
            }
        });
    }

    /// Whether at least one local socket matches `flags`, without allocating a result list
    /// or cloning any `Socket`. Used by local-first Redis ACK paths and tests.
    #[cfg(any(feature = "redis-stream", test))]
    pub(crate) fn has_matching_socket(&self, flags: &BroadcastFlags) -> bool {
        if flags.except.is_empty() {
            return self.has_matching_socket_prepared(flags, None);
        }
        EXCLUDED_SOCKETS_SCRATCH.with(|scratch| {
            if let Ok(mut excluded) = scratch.try_borrow_mut() {
                fill_excluded_sockets(&self.inner.rooms, &flags.except, &mut excluded);
                self.has_matching_socket_prepared(flags, Some(&excluded))
            } else {
                let mut excluded = FastHashSet::default();
                fill_excluded_sockets(&self.inner.rooms, &flags.except, &mut excluded);
                self.has_matching_socket_prepared(flags, Some(&excluded))
            }
        })
    }

    #[cfg(any(feature = "redis-stream", test))]
    fn has_matching_socket_prepared(
        &self,
        flags: &BroadcastFlags,
        excluded: Option<&FastHashSet<usize>>,
    ) -> bool {
        let is_excluded = |socket: &Socket| {
            excluded.is_some_and(|set| set.contains(&(Arc::as_ptr(&socket.inner) as usize)))
        };
        if flags.rooms.is_empty() {
            let sockets = self.inner.sockets.read().expect("namespace poisoned");
            if sockets.is_empty() {
                return false;
            }
            for (id, socket) in sockets.iter() {
                if flags.except_socket.as_deref() == Some(id.as_ref()) {
                    continue;
                }
                if !is_excluded(socket) {
                    return true;
                }
            }
            return false;
        }
        for room in &flags.rooms {
            let matched = self.inner.rooms.with_members(room, |members| {
                let Some(members) = members else {
                    return false;
                };
                for (id, socket) in members {
                    if flags.except_socket.as_deref() == Some(id.as_ref()) {
                        continue;
                    }
                    if !is_excluded(socket) {
                        return true;
                    }
                }
                false
            });
            if matched {
                return true;
            }
        }
        false
    }
}

#[cfg(test)]
mod tests {
    #[cfg(not(feature = "msgpack"))]
    use super::*;
    #[cfg(not(feature = "msgpack"))]
    use crate::arg::Handshake;
    #[cfg(not(feature = "msgpack"))]
    use crate::server::Server;

    #[cfg(not(feature = "msgpack"))]
    async fn connected_sockets(server: &Server, count: usize) -> Vec<Socket> {
        let mut sessions = Vec::with_capacity(count);
        let mut sockets = Vec::with_capacity(count);
        for _ in 0..count {
            let session = server.inner.create_engine_session(Handshake::default());
            session.client.on_engine_text("0");
            sockets.push(session.client.socket("/").expect("root socket"));
            sessions.push(session);
        }
        // Leaking the session handles into a global is unnecessary: the test server keeps
        // them alive, and the sockets above keep their clients alive.
        drop(sessions);
        sockets
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn room_index_reuses_canonical_keys_and_recreates_after_last_member_leaves() {
        let server = Server::builder().build().await;
        let sockets = connected_sockets(&server, 2).await;
        let index = RoomIndex::new();
        let id_a: Arc<str> = Arc::from(sockets[0].id());
        let id_b: Arc<str> = Arc::from(sockets[1].id());

        let first = index.insert_member_str("room", &id_a, &sockets[0]);
        assert_eq!(first.as_ref(), "room");
        assert!(index.room_key_is("room", &first));
        // Re-inserting the same socket returns the same key and does not duplicate membership.
        let again = index.insert_member_str("room", &id_a, &sockets[0]);
        assert!(Arc::ptr_eq(&first, &again));
        assert_eq!(index.with_members("room", |m| m.unwrap().len()), 1);

        // A different socket joining the existing room shares the canonical key allocation.
        let second = index.insert_member_str("room", &id_b, &sockets[1]);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(index.with_members("room", |m| m.unwrap().len()), 2);

        // Removing one member keeps the room and its key; repeated/unknown removals are no-ops.
        index.remove_member("room", &id_a);
        index.remove_member("room", &id_a);
        index.remove_member("missing", &id_a);
        assert_eq!(index.with_members("room", |m| m.unwrap().len()), 1);
        assert!(index.room_key_is("room", &first));
        assert!(index.with_members("missing", |m| m.is_none()));

        // The last member leaving destroys the room; the next join allocates a fresh key.
        index.remove_member("room", &id_b);
        assert!(index.with_members("room", |m| m.is_none()));
        let recreated = index.insert_member_str("room", &id_a, &sockets[0]);
        assert_eq!(recreated.as_ref(), "room");
        assert!(!Arc::ptr_eq(&first, &recreated));
        assert!(index.room_key_is("room", &recreated));
        assert_eq!(index.with_members("room", |m| m.unwrap().len()), 1);

        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn room_index_insert_member_uses_seed_only_for_new_rooms() {
        let server = Server::builder().build().await;
        let sockets = connected_sockets(&server, 2).await;
        let index = RoomIndex::new();
        let id_a: Arc<str> = Arc::from(sockets[0].id());
        let id_b: Arc<str> = Arc::from(sockets[1].id());

        let seed: Arc<str> = Arc::from("seeded");
        let canonical = index.insert_member(&seed, &id_a, &sockets[0]);
        assert!(Arc::ptr_eq(&seed, &canonical));
        assert!(index.room_key_is("seeded", &seed));

        // The same seed object is ignored for an existing room.
        let second = index.insert_member(&seed, &id_b, &sockets[1]);
        assert!(Arc::ptr_eq(&canonical, &second));
        assert_eq!(index.with_members("seeded", |m| m.unwrap().len()), 2);

        // A different seed with a different name creates its own canonical key.
        let other_seed: Arc<str> = Arc::from("other-room");
        let other = index.insert_member(&other_seed, &id_a, &sockets[0]);
        assert!(Arc::ptr_eq(&other_seed, &other));
        assert!(!index.room_key_is("seeded", &other));
        assert!(index.room_key_is("other-room", &other_seed));

        server.close().await;
    }
}
