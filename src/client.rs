//! A Socket.IO `Client`: multiplexes namespaces (sockets) over one Engine.IO connection.

#[cfg(not(feature = "msgpack"))]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};

use arc_swap::ArcSwapOption;
use bytes::Bytes;
use compact_str::CompactString;
use serde_json::{Value, json};

use crate::arg::{Ack, Arg, Handshake};
use crate::engine::EngineSession;
use crate::metrics::Metrics;
use crate::namespace::{Namespace, PendingNamespaceGuard};
#[cfg(not(feature = "msgpack"))]
use crate::packet::{Decoder, FastBinaryDecoded, decode_plain_ack, decode_plain_event};
use crate::packet::{FastAck, FastEvent, Packet, PacketType};
#[cfg(feature = "msgpack")]
use crate::packet::{MsgpackDecoded, decode_msgpack_fast};
use crate::server::ServerInner;
use crate::socket::{EncodedPacket, Socket, SocketInner};
use crate::util::FastHashMap;

/// Whether the CONNECT payload carries connection-state recovery credentials.
fn has_recovery_credentials(auth: &Value) -> bool {
    auth.get("pid").and_then(Value::as_str).is_some()
        && auth.get("offset").and_then(Value::as_str).is_some()
}

/// Build the handshake for one namespace socket, reusing the Engine.IO session's shared
/// handshake when the CONNECT auth already matches the base auth (`{}` for the common
/// unauthenticated case). Reusing the `Arc` skips cloning the headers/query maps per socket;
/// a custom auth payload clones the base once and replaces only `auth`.
fn socket_handshake(engine: Option<&Arc<EngineSession>>, auth: Value) -> Arc<Handshake> {
    let Some(engine) = engine else {
        let handshake = Handshake {
            auth,
            ..Handshake::default()
        };
        return Arc::new(handshake);
    };
    let base = engine.handshake_arc();
    if base.auth == auth {
        return base;
    }
    let mut handshake = (*base).clone();
    handshake.auth = auth;
    Arc::new(handshake)
}

pub(crate) struct Client {
    engine: Weak<EngineSession>,
    /// Shared server counters (cheap `Arc` clone per connection, no `Weak` upgrade on events).
    metrics: Arc<Metrics>,
    /// Connection-owned gauge shard, shared by every namespace socket on this connection.
    metric_shard: usize,
    /// Lock-free mirror of the root namespace (`"/"`) socket, the hot path for EVENT/ACK.
    /// Root sockets are stored only here; the non-root map is not cloned for them. Storing
    /// the inner `Arc` directly avoids wrapping `Socket` (already an `Arc` handle) in a
    /// second allocation and refcount pair on every root event lookup.
    root_socket: ArcSwapOption<SocketInner>,
    /// Lazily allocated copy-on-write snapshot of non-root namespace sockets. The common
    /// root-only connection leaves this empty without allocating a map; EVENT/ACK reads for
    /// non-root namespaces stay lock-free and writes clone the small map under
    /// `sockets_write` before publishing a new snapshot.
    sockets: ArcSwapOption<FastHashMap<Arc<str>, Socket>>,
    sockets_write: Mutex<()>,
    #[cfg(not(feature = "msgpack"))]
    decoder: Mutex<Decoder>,
    /// Mirrors `Decoder::is_pending()`: lets plain EVENT/ACK frames parse without locking
    /// the decoder mutex while no binary attachment assembly is in progress.
    #[cfg(not(feature = "msgpack"))]
    decoder_pending: AtomicBool,
}

impl Client {
    pub(crate) fn new(
        engine: Weak<EngineSession>,
        metrics: Arc<Metrics>,
        metric_shard: usize,
    ) -> Self {
        Self {
            engine,
            metrics,
            metric_shard,
            root_socket: ArcSwapOption::empty(),
            sockets: ArcSwapOption::empty(),
            sockets_write: Mutex::new(()),
            #[cfg(not(feature = "msgpack"))]
            decoder: Mutex::new(Decoder::new()),
            #[cfg(not(feature = "msgpack"))]
            decoder_pending: AtomicBool::new(false),
        }
    }

    pub(crate) fn engine(&self) -> Option<Arc<EngineSession>> {
        self.engine.upgrade()
    }

    pub(crate) fn metrics(&self) -> &Arc<Metrics> {
        &self.metrics
    }

    #[inline]
    pub(crate) fn metric_shard(&self) -> usize {
        self.metric_shard
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.engine().and_then(|engine| engine.server())
    }

    pub(crate) fn socket(&self, nsp: &str) -> Option<Socket> {
        if nsp == "/" {
            return self.root_socket.load_full().map(|inner| Socket { inner });
        }
        let sockets = self.sockets.load();
        sockets.as_ref().and_then(|map| map.get(nsp).cloned())
    }

    fn has_socket(&self, nsp: &str) -> bool {
        if nsp == "/" {
            return self.root_socket.load().is_some();
        }
        self.sockets
            .load()
            .as_ref()
            .is_some_and(|map| map.contains_key(nsp))
    }

    /// Insert a namespace socket. Root sockets live only in the lock-free mirror; non-root
    /// sockets update the lazily allocated copy-on-write map under `sockets_write`.
    fn insert_socket(&self, nsp: Arc<str>, socket: Socket) {
        let _guard = self
            .sockets_write
            .lock()
            .expect("client sockets write lock poisoned");
        if nsp.as_ref() == "/" {
            self.root_socket.store(Some(Arc::clone(&socket.inner)));
            return;
        }
        let mut map = self
            .sockets
            .load()
            .as_ref()
            .map(|current| (**current).clone())
            .unwrap_or_default();
        map.insert(nsp, socket);
        self.sockets.store(Some(Arc::new(map)));
    }

    pub(crate) fn remove_socket(&self, nsp: &str) -> Option<Socket> {
        let _guard = self
            .sockets_write
            .lock()
            .expect("client sockets write lock poisoned");
        if nsp == "/" {
            return self.root_socket.swap(None).map(|inner| Socket { inner });
        }
        let current = self.sockets.load();
        let current = current.as_ref()?;
        let mut map = (**current).clone();
        let removed = map.remove(nsp);
        if removed.is_some() {
            if map.is_empty() {
                self.sockets.store(None);
            } else {
                self.sockets.store(Some(Arc::new(map)));
            }
        }
        removed
    }

    fn close_transport(&self) {
        if let Some(engine) = self.engine() {
            engine.close("transport error");
        }
    }

    #[cfg(feature = "msgpack")]
    pub(crate) fn on_engine_text(self: &Arc<Self>, _text: &str) {
        // With the MessagePack parser every Socket.IO packet travels as a binary Engine.IO
        // message; a text frame cannot be decoded as MessagePack and is a protocol error.
        tracing::warn!("text Socket.IO packet received while the msgpack parser is enabled");
        self.close_transport();
    }

    #[cfg(not(feature = "msgpack"))]
    pub(crate) fn on_engine_text(self: &Arc<Self>, text: &str) {
        // Plain EVENT (`2…`) and ACK (`3…`) frames never change decoder assembly state, so
        // while no binary header is pending they parse and dispatch without acquiring the
        // decoder mutex. The second pending load guards against a concurrent frame switching
        // the decoder into binary assembly; in that case fall through to the locked decoder,
        // which reports the protocol error consistently.
        if !self.decoder_pending.load(Ordering::Acquire) {
            if let Some(result) = decode_plain_event(text) {
                if !self.decoder_pending.load(Ordering::Acquire) {
                    match result {
                        Ok(event) => self.handle_fast_event(event),
                        Err(error) => {
                            tracing::warn!(%error, "invalid Socket.IO packet");
                            self.close_transport();
                        }
                    }
                    return;
                }
            } else if let Some(result) = decode_plain_ack(text)
                && !self.decoder_pending.load(Ordering::Acquire)
            {
                match result {
                    Ok(ack) => self.handle_fast_ack(ack),
                    Err(error) => {
                        tracing::warn!(%error, "invalid Socket.IO packet");
                        self.close_transport();
                    }
                }
                return;
            }
        }
        let mut decoder = self.decoder.lock().expect("client decoder poisoned");
        if let Some(result) = decoder.decode_binary_header_fast(text) {
            let pending = decoder.is_pending();
            self.decoder_pending.store(pending, Ordering::Release);
            drop(decoder);
            if let Err(error) = result {
                tracing::warn!(%error, "invalid Socket.IO packet");
                self.close_transport();
            }
            return;
        }
        if let Some(result) = decoder.decode_event_fast(text) {
            drop(decoder);
            match result {
                Ok(event) => self.handle_fast_event(event),
                Err(error) => {
                    tracing::warn!(%error, "invalid Socket.IO packet");
                    self.close_transport();
                }
            }
            return;
        }
        if let Some(result) = decoder.decode_ack_fast(text) {
            drop(decoder);
            match result {
                Ok(ack) => self.handle_fast_ack(ack),
                Err(error) => {
                    tracing::warn!(%error, "invalid Socket.IO packet");
                    self.close_transport();
                }
            }
            return;
        }
        let decoded = decoder.decode_text_measured(text);
        let pending = decoder.is_pending();
        self.decoder_pending.store(pending, Ordering::Release);
        drop(decoder);
        match decoded {
            Ok(Some((packet, bytes))) => self.on_packet_with_bytes(packet, Some(bytes)),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "invalid Socket.IO packet");
                self.close_transport();
            }
        }
    }

    #[cfg(feature = "msgpack")]
    pub(crate) fn on_engine_binary(self: &Arc<Self>, data: Bytes) {
        match decode_msgpack_fast(&data) {
            Ok(MsgpackDecoded::Event(event)) => self.handle_fast_event(event),
            Ok(MsgpackDecoded::Ack(ack)) => self.handle_fast_ack(ack),
            Ok(MsgpackDecoded::Packet(packet)) => self.on_packet(packet),
            Err(error) => {
                tracing::warn!(%error, "invalid Socket.IO msgpack packet");
                self.close_transport();
            }
        }
    }

    #[cfg(not(feature = "msgpack"))]
    pub(crate) fn on_engine_binary(self: &Arc<Self>, data: Bytes) {
        enum BinaryDecoded {
            Fast(Result<Option<FastBinaryDecoded>, crate::error::Error>),
            Full(Result<Option<(Packet, usize)>, crate::error::Error>),
        }
        let decoded = {
            let mut decoder = self.decoder.lock().expect("client decoder poisoned");
            let decoded = if decoder.has_fast_pending() {
                BinaryDecoded::Fast(decoder.decode_binary_fast(data))
            } else {
                BinaryDecoded::Full(decoder.decode_binary_measured(data))
            };
            self.decoder_pending
                .store(decoder.is_pending(), Ordering::Release);
            decoded
        };
        match decoded {
            BinaryDecoded::Fast(Ok(Some(FastBinaryDecoded::Event(event)))) => {
                self.handle_fast_event(event)
            }
            BinaryDecoded::Fast(Ok(Some(FastBinaryDecoded::Ack(ack)))) => self.handle_fast_ack(ack),
            BinaryDecoded::Fast(Ok(None)) => {}
            BinaryDecoded::Fast(Err(error)) => {
                tracing::warn!(%error, "invalid Socket.IO binary packet");
                self.close_transport();
            }
            BinaryDecoded::Full(Ok(Some((packet, bytes)))) => {
                self.on_packet_with_bytes(packet, Some(bytes))
            }
            BinaryDecoded::Full(Ok(None)) => {}
            BinaryDecoded::Full(Err(error)) => {
                tracing::warn!(%error, "invalid Socket.IO binary packet");
                self.close_transport();
            }
        }
    }

    #[cfg(feature = "msgpack")]
    fn on_packet(self: &Arc<Self>, packet: Packet) {
        self.on_packet_with_bytes(packet, None);
    }

    fn on_packet_with_bytes(self: &Arc<Self>, packet: Packet, wire_bytes: Option<usize>) {
        match packet.packet_type {
            PacketType::Connect => {
                // Common case (existing namespace without middlewares, no recovery
                // credentials): complete the handshake inline on the transport task so no
                // task spawn is paid per connection.
                if let Some((server, namespace, _pending_guard)) =
                    self.inline_connect_target(&packet)
                {
                    self.handle_connect_inline(packet, server, namespace);
                    return;
                }
                let client = Arc::clone(self);
                tokio::spawn(async move { client.handle_connect(packet).await });
            }
            PacketType::Disconnect => {
                let client = Arc::clone(self);
                tokio::spawn(async move { client.handle_disconnect(packet).await });
            }
            PacketType::Event | PacketType::BinaryEvent => {
                let Some(socket) = self.socket(&packet.nsp) else {
                    tracing::debug!(nsp = %packet.nsp, "event received for a namespace that is not connected");
                    return;
                };
                // Queue on the socket: its worker dispatches events strictly in order.
                self.handle_event(socket, packet, wire_bytes);
            }
            PacketType::Ack | PacketType::BinaryAck => {
                let Some(socket) = self.socket(&packet.nsp) else {
                    return;
                };
                if let Some(id) = packet.id {
                    socket.complete_ack(id, packet.into_args());
                }
            }
            PacketType::ConnectError => {}
        }
    }

    fn handle_event(&self, socket: Socket, packet: Packet, wire_bytes: Option<usize>) {
        let event_id = packet.id;
        let Some((name, args)) = packet.into_event_parts() else {
            tracing::warn!("EVENT packet without an event name");
            self.close_transport();
            return;
        };
        self.dispatch_client_event(socket, event_id, name.into(), args, wire_bytes);
    }

    fn enqueue_fast_event_inner(inner: &Arc<SocketInner>, event: FastEvent<'_>) -> bool {
        if is_reserved_event(&event.event) {
            tracing::warn!(event = %event.event, "client attempted to emit a reserved event");
            return false;
        }
        let ack = event
            .id
            .map(|id| Ack::for_client_event(Arc::downgrade(inner), id));
        inner.enqueue_event_with_bytes_arc(event.event, event.args, ack, event.bytes)
    }

    fn handle_fast_event(self: &Arc<Self>, event: FastEvent<'_>) {
        self.metrics.inc_events_received();
        // Root-namespace events use the lock-free mirror of the sockets map; other
        // namespaces read the copy-on-write map snapshot without locking. Loading a borrow
        // guard instead of `load_full` avoids an Arc refcount round-trip per event.
        if event.nsp == "/" {
            let guard = self.root_socket.load();
            if let Some(inner) = guard.as_ref() {
                let queued = Self::enqueue_fast_event_inner(inner, event);
                drop(guard);
                if !queued {
                    self.close_transport();
                }
                return;
            }
        }
        let sockets = self.sockets.load();
        let Some(socket) = sockets.as_ref().and_then(|map| map.get(event.nsp.as_ref())) else {
            tracing::debug!(nsp = %event.nsp, "event received for a namespace that is not connected");
            return;
        };
        let queued = Self::enqueue_fast_event_inner(&socket.inner, event);
        drop(sockets);
        if !queued {
            self.close_transport();
        }
    }

    fn handle_fast_ack(&self, ack: FastAck<'_>) {
        // Root-namespace ACKs avoid even the snapshot load; non-root namespaces complete
        // from the lock-free snapshot (complete_ack never re-enters the map).
        if ack.nsp == "/" {
            let guard = self.root_socket.load();
            if let Some(inner) = guard.as_ref() {
                inner.complete_ack(ack.id, ack.args);
                return;
            }
        }
        let sockets = self.sockets.load();
        if let Some(socket) = sockets.as_ref().and_then(|map| map.get(ack.nsp.as_ref())) {
            socket.complete_ack(ack.id, ack.args);
        }
    }

    fn dispatch_client_event(
        &self,
        socket: Socket,
        event_id: Option<u64>,
        name: CompactString,
        args: Vec<Arg>,
        wire_bytes: Option<usize>,
    ) {
        self.metrics.inc_events_received();
        if is_reserved_event(&name) {
            tracing::warn!(event = %name, "client attempted to emit a reserved event");
            self.close_transport();
            return;
        }
        let ack = event_id.map(|id| {
            // Client-event acks are answered straight from `Ack::send`; only a weak socket
            // handle and the ack id are kept, so the namespace name is read from the socket
            // when the handler replies instead of being cloned into a closure per event.
            Ack::for_client_event(Arc::downgrade(&socket.inner), id)
        });
        let queued = match wire_bytes {
            Some(bytes) => socket.enqueue_event_with_bytes(name, args, ack, bytes),
            None => socket.enqueue_event(name, args, ack),
        };
        if !queued {
            socket.client().close_transport();
        }
    }

    async fn handle_disconnect(self: &Arc<Self>, packet: Packet) {
        let Some(socket) = self.socket(&packet.nsp) else {
            return;
        };
        if let Some(server) = self.server() {
            server
                .close_socket(socket, "client namespace disconnect", false, true)
                .await;
        }
    }

    /// Resolve an already-existing, middleware-free namespace for the inline connect path.
    fn inline_connect_target(
        &self,
        packet: &Packet,
    ) -> Option<(Arc<ServerInner>, Namespace, PendingNamespaceGuard)> {
        let server = self.server()?;
        if server.opts.connection_state_recovery.is_some() && has_recovery_credentials(&packet.data)
        {
            return None;
        }
        let (namespace, guard) = server.inline_connect_namespace(packet.nsp.as_ref())?;
        Some((server, namespace, guard))
    }

    /// Complete a simple CONNECT without spawning a task: no middlewares and no recovery
    /// lookup need to be awaited, so everything runs inline on the transport task.
    fn handle_connect_inline(
        self: &Arc<Self>,
        packet: Packet,
        server: Arc<ServerInner>,
        namespace: Namespace,
    ) {
        let target_nsp: Arc<str> = Arc::clone(&namespace.inner.name);
        if self.has_socket(&target_nsp) {
            tracing::debug!(nsp = %target_nsp, "duplicate CONNECT packet ignored");
            return;
        }
        let engine = self.engine();
        if engine.as_ref().is_some_and(|engine| engine.is_closed()) {
            return;
        }
        let auth = match packet.data {
            Value::Null => json!({}),
            auth => auth,
        };
        let handshake = socket_handshake(engine.as_ref(), auth);
        let pid = server
            .opts
            .connection_state_recovery
            .is_some()
            .then(|| crate::util::random_id(12));
        let socket = Socket::new(
            self,
            &namespace,
            handshake,
            Arc::clone(&target_nsp),
            Arc::downgrade(&server),
            pid,
        );
        self.finish_connect(&namespace, target_nsp, socket, engine.as_ref());
    }

    /// Register a connected socket, reply `CONNECT` and flush missed broadcasts. The
    /// Engine.IO session was already resolved by the caller, so connect delivery and event
    /// loop startup do not upgrade weak handles; the namespace handle is likewise reused.
    fn finish_connect(
        &self,
        namespace: &Namespace,
        target_nsp: Arc<str>,
        socket: Socket,
        engine: Option<&Arc<EngineSession>>,
    ) {
        if socket.recovered() {
            // The recovered CONNECT + replay bundle was already atomically queued by
            // `try_recover`; only register the restored socket and start dispatch here.
            self.insert_socket(target_nsp, socket.clone());
        } else {
            let frame =
                crate::packet::encode_connect_frame(target_nsp.as_ref(), socket.id(), socket.pid());
            self.insert_socket(target_nsp, socket.clone());
            if let Some(engine) = engine {
                let encoded = EncodedPacket::new(frame);
                engine.send_encoded(&encoded);
            }
        }
        socket.mark_connected();
        namespace.add_socket(&socket);
        socket.start_event_loop_in(namespace);
    }

    async fn handle_connect(self: &Arc<Self>, packet: Packet) {
        let Some(server) = self.server() else {
            return;
        };
        let target_nsp = packet.nsp.into_owned();
        if self.has_socket(&target_nsp) {
            // A socket is already connected (or connecting) to this namespace: ignore.
            tracing::debug!(nsp = %target_nsp, "duplicate CONNECT packet ignored");
            return;
        }
        let Some((namespace, _pending_guard)) = server.namespace_for(&target_nsp) else {
            let error = crate::arg::ConnectError::new("Invalid namespace");
            self.send_connect_error(&target_nsp, &error);
            return;
        };
        let socket_nsp: Arc<str> = Arc::clone(&namespace.inner.name);
        // `_pending_guard` keeps a dynamic namespace alive while this handshake is in flight;
        // dropping it on any exit path reclaims the namespace if no socket ended up joining.

        let engine = self.engine();
        // Move the auth object out of the CONNECT packet (no extra clone before the
        // handshake construction below).
        let auth = match packet.data {
            Value::Null => json!({}),
            auth => auth,
        };
        let has_recovery_auth = has_recovery_credentials(&auth);
        let recovery = server.opts.connection_state_recovery.clone();

        // 1. Try connection state recovery first when middlewares should be skipped.
        let mut recovered_socket: Option<Socket> = None;
        if let Some(options) = &recovery
            && options.skip_middlewares
            && has_recovery_auth
            && let Some(pid) = auth.get("pid").and_then(Value::as_str)
        {
            recovered_socket = self
                .try_recover(&server, &namespace, &socket_nsp, pid, &auth)
                .await;
        }

        // A recovered socket skips the throwaway pending socket (and its handshake clone)
        // entirely; only non-recovered connections need a socket for middlewares/recovery.
        let socket = if let Some(socket) = recovered_socket {
            socket
        } else {
            let handshake = socket_handshake(engine.as_ref(), auth.clone());
            let pending_socket = Socket::new(
                self,
                &namespace,
                handshake,
                Arc::clone(&socket_nsp),
                Arc::downgrade(&server),
                recovery.as_ref().map(|_| crate::util::random_id(12)),
            );

            // Expose the socket to middleware code while they run.
            self.insert_socket(Arc::clone(&socket_nsp), pending_socket.clone());
            for middleware in namespace.middleware_list() {
                if let Err(error) = middleware(pending_socket.clone()).await {
                    self.fail_connect(&socket_nsp, &error);
                    return;
                }
            }
            // The client may have disconnected (or sent DISCONNECT) while middlewares ran.
            let engine_closed = engine.as_ref().is_some_and(|engine| engine.is_closed());
            let still_pending = self
                .socket(&socket_nsp)
                .is_some_and(|current| current.id() == pending_socket.id());
            if engine_closed || !still_pending {
                self.remove_socket(&socket_nsp);
                return;
            }

            // 2. Connection state recovery (regular path: after middlewares).
            let mut chosen = None;
            if recovery.is_some()
                && has_recovery_auth
                && let Some(pid) = auth.get("pid").and_then(Value::as_str)
            {
                tracing::debug!(pid, "attempting connection state recovery");
                chosen = self
                    .try_recover(&server, &namespace, &socket_nsp, pid, &auth)
                    .await;
                if chosen.is_none() {
                    tracing::debug!(pid, "connection state recovery failed");
                }
            }
            chosen.unwrap_or(pending_socket)
        };

        // The client may have disconnected while recovery was running.
        if engine.as_ref().is_some_and(|engine| engine.is_closed()) {
            self.remove_socket(&socket_nsp);
            return;
        }
        self.finish_connect(&namespace, socket_nsp, socket, engine.as_ref());
    }

    async fn try_recover(
        self: &Arc<Self>,
        server: &Arc<ServerInner>,
        namespace: &Namespace,
        nsp: &Arc<str>,
        pid: &str,
        auth: &Value,
    ) -> Option<Socket> {
        let offset = auth.get("offset").and_then(Value::as_str)?;
        let restored = server
            .adapter
            .restore_session(pid, offset, nsp.as_ref())
            .await
            .ok()??;
        let crate::adapter::RestoredSession {
            sid,
            rooms,
            data,
            missed,
        } = restored;
        // Enforce the replay byte budget for custom/cluster adapters as well: never deliver a
        // partial or oversized recovery replay.
        let replay_bytes = missed.iter().fold(0usize, |total, packet| {
            total.saturating_add(packet.payload_bytes())
        });
        if replay_bytes > server.max_recovery_replay_bytes {
            tracing::debug!(
                pid,
                replay_bytes,
                budget = server.max_recovery_replay_bytes,
                "session recovery rejected: replay exceeds byte budget"
            );
            return None;
        }
        let engine = self.engine()?;
        let handshake = socket_handshake(Some(&engine), auth.clone());
        // The official client keeps the newest recovery offset it received (or reconnected
        // with); seed the restored socket with the last replayed offset, or the anchor when
        // nothing was missed, so later non-recoverable events preserve that cursor.
        let last_offset = missed
            .last()
            .and_then(|packet| packet.recovery_offset_arc())
            .or_else(|| Some(Arc::new(offset.to_owned())));
        let socket = Socket::new_restored(
            self,
            namespace,
            handshake,
            sid,
            rooms,
            data,
            Arc::clone(nsp),
            Arc::downgrade(server),
            pid.to_owned(),
            last_offset,
        );
        // Queue CONNECT + every missed packet atomically before any recovery metric is
        // updated. If the replay cannot fit the transport's packet/byte limits, reject
        // recovery untouched so the caller falls back to a normal connection.
        let connect_frame =
            crate::packet::encode_connect_frame(nsp.as_ref(), socket.id(), socket.pid());
        let connect_encoded = EncodedPacket::new(connect_frame);
        if !engine.enqueue_recovery_replay(
            &connect_encoded,
            &missed,
            server.max_recovery_replay_packets,
        ) {
            tracing::debug!(
                pid,
                missed = missed.len(),
                packets_budget = server.max_recovery_replay_packets,
                "session recovery rejected: replay does not fit the outbound queue"
            );
            return None;
        }
        crate::metrics::Metrics::inc(&server.metrics.recovery_success);
        crate::metrics::Metrics::add(&server.metrics.recovery_missed_packets, missed.len() as u64);
        Some(socket)
    }

    fn fail_connect(&self, nsp: &str, error: &crate::arg::ConnectError) {
        self.remove_socket(nsp);
        self.send_connect_error(nsp, error);
        if nsp == "/" {
            // Rejecting a connection to the main namespace closes the connection, after the
            // CONNECT_ERROR packet has been handed to the transport.
            if let Some(engine) = self.engine() {
                engine.close_gracefully("transport error");
            }
        }
    }

    fn send_connect_error(&self, nsp: &str, error: &crate::arg::ConnectError) {
        if let Some(engine) = self.engine() {
            // Encode directly into the complete Engine.IO frame and push text + attachments
            // to the session in one lock acquisition (no intermediate `Packet::encode`).
            if let Some(encoded) =
                EncodedPacket::encode(&Packet::connect_error(nsp, error), None, None)
            {
                engine.send_encoded(&encoded);
            }
        }
    }

    /// Called when the Engine.IO connection is closed: closes every namespace socket.
    pub(crate) fn on_engine_close(self: &Arc<Self>, reason: &'static str) {
        let sockets: Vec<Socket> = {
            let _guard = self
                .sockets_write
                .lock()
                .expect("client sockets write lock poisoned");
            let mut sockets = Vec::new();
            if let Some(inner) = self.root_socket.swap(None) {
                sockets.push(Socket { inner });
            }
            if let Some(previous) = self.sockets.swap(None) {
                sockets.extend(previous.values().cloned());
            }
            sockets
        };
        if sockets.is_empty() {
            return;
        }
        let Some(server) = self.server() else {
            return;
        };
        // `transport close` and `ping timeout` are recoverable reasons; anything else
        // (transport error, server/client disconnect...) must not leave a recoverable session.
        let persist = matches!(reason, "transport close" | "ping timeout");
        tokio::spawn(async move {
            for socket in sockets {
                server.close_socket(socket, reason, persist, false).await;
            }
        });
    }
}

/// Events that clients are not allowed to emit.
pub(crate) fn is_reserved_event(name: &str) -> bool {
    matches!(
        name,
        "connect"
            | "connect_error"
            | "disconnect"
            | "disconnecting"
            | "newListener"
            | "removeListener"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arg::Handshake;
    use crate::server::Server;
    #[cfg(feature = "msgpack")]
    use std::sync::atomic::Ordering;
    #[cfg(not(feature = "msgpack"))]
    use std::time::Duration;

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn simple_connect_completes_inline_without_spawning() {
        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        // The socket exists immediately: no spawned task had to run first.
        let socket = session
            .client
            .socket("/")
            .expect("inline connect must install the root socket synchronously");
        assert!(socket.connected());
        assert!(
            session.client.sockets.load().is_none(),
            "root-only connections must not allocate a non-root socket map"
        );
        let payload = session.poll().await.unwrap();
        assert!(
            payload.starts_with("40{\"sid\":"),
            "unexpected payload: {payload}"
        );
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn middleware_connect_takes_the_async_path() {
        let server = Server::builder().build().await;
        server.r#use(|_socket: Socket| async move { Ok(()) });
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        assert!(
            session.client.socket("/").is_none(),
            "connections with middleware must go through the spawned handshake task"
        );
        let mut socket = None;
        for _ in 0..100 {
            socket = session.client.socket("/");
            if socket.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(socket.is_some(), "middleware handshake should finish");
        let payload = session.poll().await.unwrap();
        assert!(
            payload.starts_with("40{\"sid\":"),
            "unexpected payload: {payload}"
        );
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn handshake_arc_is_shared_for_empty_auth_and_cloned_for_custom_auth() {
        let server = Server::builder().build().await;
        let mut base_handshake = Handshake::default();
        base_handshake.headers.push(("x-test".into(), "1".into()));
        base_handshake.query.insert("token".into(), "query".into());
        base_handshake.auth = json!({});
        let session = server.inner.create_engine_session(base_handshake);
        let base = session.handshake_arc();
        session.client.on_engine_text("0");
        let socket = session.client.socket("/").unwrap();
        assert!(
            Arc::ptr_eq(&socket.inner.handshake, &base),
            "unauthenticated CONNECT should reuse the shared handshake Arc"
        );
        assert_eq!(socket.handshake().auth, json!({}));
        assert_eq!(socket.handshake().header("x-test"), Some("1"));
        assert_eq!(socket.handshake().query("token"), Some("query"));
        let payload = session.poll().await.unwrap();
        assert!(
            payload.starts_with("40{\"sid\":"),
            "unexpected payload: {payload}"
        );

        let mut custom_handshake = Handshake::default();
        custom_handshake.headers.push(("x-test".into(), "2".into()));
        custom_handshake.auth = json!({});
        let session = server.inner.create_engine_session(custom_handshake);
        let base = session.handshake_arc();
        session.client.on_engine_text("0{\"token\":\"abc\"}");
        let socket = session.client.socket("/").unwrap();
        assert!(
            !Arc::ptr_eq(&socket.inner.handshake, &base),
            "custom auth must get its own handshake without mutating the session base"
        );
        assert_eq!(socket.handshake().auth, json!({"token": "abc"}));
        assert_eq!(socket.handshake().header("x-test"), Some("2"));
        assert_eq!(base.auth, json!({}));
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn fast_plain_frames_parse_lock_free_and_track_binary_pending_state() {
        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let socket = session.client.socket("/").unwrap();
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hits_for_handler = Arc::clone(&hits);
        socket.on("ev", move |_socket: Socket, _args: Vec<Arg>| {
            let hits = Arc::clone(&hits_for_handler);
            async move {
                hits.fetch_add(1, Ordering::SeqCst);
            }
        });

        session.client.on_engine_text("2[\"ev\",1]");
        for _ in 0..100 {
            if hits.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert!(!session.client.decoder_pending.load(Ordering::Acquire));

        // A binary-event header flips the mirrored pending flag; the fast deferred-placeholder
        // path resolves the attachment and dispatches it with its bytes.
        let bin_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bin_bytes = Arc::new(Mutex::new(Vec::<u8>::new()));
        let bin_hits_for_handler = Arc::clone(&bin_hits);
        let bin_bytes_for_handler = Arc::clone(&bin_bytes);
        socket.on("bin", move |_socket: Socket, args: Vec<Arg>| {
            let bin_hits = Arc::clone(&bin_hits_for_handler);
            let bin_bytes = Arc::clone(&bin_bytes_for_handler);
            async move {
                if let Some(Arg::Binary(bytes)) = args.first() {
                    bin_bytes.lock().unwrap().extend_from_slice(bytes);
                }
                bin_hits.fetch_add(1, Ordering::SeqCst);
            }
        });
        session
            .client
            .on_engine_text("51-[\"bin\",{\"_placeholder\":true,\"num\":0}]");
        assert!(session.client.decoder_pending.load(Ordering::Acquire));
        session
            .client
            .on_engine_binary(Bytes::from_static(&[1, 2, 3]));
        assert!(!session.client.decoder_pending.load(Ordering::Acquire));
        for _ in 0..100 {
            if bin_hits.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(bin_hits.load(Ordering::SeqCst), 1);
        assert_eq!(*bin_bytes.lock().unwrap(), vec![1, 2, 3]);
    }

    #[cfg(feature = "msgpack")]
    fn binary_frame(packet: &Packet) -> Bytes {
        match packet.encode_frame_with(None, None).unwrap() {
            crate::packet::EncodedFrame::Binary(bytes) => bytes,
            crate::packet::EncodedFrame::Text { .. } => {
                panic!("msgpack must encode to a binary frame")
            }
        }
    }

    #[cfg(feature = "msgpack")]
    #[tokio::test]
    async fn msgpack_connect_event_and_binary_arguments_roundtrip() {
        use base64::Engine as _;

        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session
            .client
            .on_engine_binary(binary_frame(&Packet::connect("/", serde_json::Value::Null)));
        let socket = session
            .client
            .socket("/")
            .expect("msgpack CONNECT must install the root socket synchronously");
        assert!(socket.connected());

        // Polling carries the MessagePack CONNECT ack as a base64 `b…` entry.
        let payload = session.poll().await.unwrap();
        let encoded = payload
            .strip_prefix('b')
            .unwrap_or_else(|| panic!("expected binary polling entry, got {payload}"));
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded.split('\x1e').next().unwrap())
            .unwrap();
        let ack = crate::packet::decode_msgpack(&bytes).unwrap();
        assert_eq!(ack.packet_type, crate::packet::PacketType::Connect);
        assert_eq!(ack.nsp, "/");
        assert!(ack.data.get("sid").and_then(Value::as_str).is_some());

        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let received_binary = Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
        let hits_for_handler = Arc::clone(&hits);
        let binary_for_handler = Arc::clone(&received_binary);
        socket.on("ev", move |_socket: Socket, args: Vec<Arg>| {
            let hits = Arc::clone(&hits_for_handler);
            let received_binary = Arc::clone(&binary_for_handler);
            async move {
                if let Some(Arg::Binary(bytes)) = args.get(1) {
                    received_binary.lock().unwrap().extend_from_slice(bytes);
                }
                hits.fetch_add(1, Ordering::SeqCst);
            }
        });

        session.client.on_engine_binary(binary_frame(&Packet::event(
            "/",
            vec![
                Arg::Json(json!("ev")),
                Arg::Json(json!({"n": 1})),
                Arg::Binary(Bytes::from_static(&[0, 1, 2, 255])),
            ],
            Some(9),
        )));
        for _ in 0..100 {
            if hits.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        assert_eq!(*received_binary.lock().unwrap(), vec![0, 1, 2, 255]);
    }

    #[cfg(feature = "msgpack")]
    #[tokio::test]
    async fn msgpack_rejects_text_frames_and_invalid_binary_packets() {
        let server = Server::builder().build().await;

        let text_session = server.inner.create_engine_session(Handshake::default());
        text_session.client.on_engine_text("40");
        assert!(
            text_session.client.socket("/").is_none(),
            "text frames must be rejected when msgpack is enabled"
        );

        let bad_session = server.inner.create_engine_session(Handshake::default());
        bad_session.client.on_engine_binary(Bytes::from_static(&[
            0x81, 0xa4, b't', b'y', b'p', b'e', 0x05,
        ]));
        assert!(
            bad_session.client.socket("/").is_none(),
            "invalid msgpack packet types must not connect"
        );
    }

    #[test]
    fn reserved_event_names_are_classified_exactly() {
        for name in [
            "connect",
            "connect_error",
            "disconnect",
            "disconnecting",
            "newListener",
            "removeListener",
        ] {
            assert!(is_reserved_event(name), "{name} must be reserved");
        }
        for name in [
            "",
            "Connect",
            "CONNECT",
            "connection",
            "disconnect_all",
            "listener",
            "message",
        ] {
            assert!(!is_reserved_event(name), "{name} must be allowed");
        }
    }

    #[cfg(not(feature = "msgpack"))]
    async fn wait_for_connected_socket(session: &Arc<crate::engine::EngineSession>) -> Socket {
        for _ in 0..200 {
            if let Some(socket) = session.client.socket("/")
                && socket.connected()
            {
                return socket;
            }
            tokio::task::yield_now().await;
        }
        panic!("connect did not finish");
    }

    #[cfg(not(feature = "msgpack"))]
    fn event_args_from_poll(payload: &str) -> Vec<Value> {
        let frame = payload.split('\x1e').next().expect("poll frame");
        let json = frame
            .strip_prefix("42")
            .unwrap_or_else(|| panic!("expected EVENT frame, got {frame:?}"));
        serde_json::from_str(json).expect("event JSON")
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn fail_connect_closes_root_engine_but_keeps_child_namespaces_open() {
        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let _ = session.poll().await.unwrap();
        let error = crate::arg::ConnectError::with_data("denied", json!({"retry": 3}));

        // A child namespace rejection sends CONNECT_ERROR on the same transport without
        // closing the Engine.IO session.
        session.client.fail_connect("/chat", &error);
        assert!(!session.is_closed());
        let payload = session.poll().await.unwrap();
        let chat_json = payload
            .strip_prefix("44/chat,")
            .unwrap_or_else(|| panic!("unexpected CONNECT_ERROR frame {payload:?}"));
        assert_eq!(
            serde_json::from_str::<Value>(chat_json).unwrap(),
            json!({"message": "denied", "data": {"retry": 3}})
        );

        // Rejecting the root namespace closes the engine after flushing CONNECT_ERROR + close.
        session.client.fail_connect("/", &error);
        assert!(session.is_closed());
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        let frames: Vec<&str> = payload.split('\x1e').collect();
        assert_eq!(frames.len(), 2, "{payload:?}");
        let root_json = frames[0]
            .strip_prefix("44")
            .unwrap_or_else(|| panic!("unexpected CONNECT_ERROR frame {:?}", frames[0]));
        assert_eq!(
            serde_json::from_str::<Value>(root_json).unwrap(),
            json!({"message": "denied", "data": {"retry": 3}})
        );
        assert_eq!(frames[1], "1");
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn recovery_reconnect_restores_socket_replays_missed_packets_and_updates_metrics() {
        use crate::adapter::StoredSession;

        let server = Server::builder()
            .connection_state_recovery(Duration::from_secs(60), false)
            .build()
            .await;
        let session1 = server.inner.create_engine_session(Handshake::default());
        session1.client.on_engine_text("0");
        let socket1 = session1.client.socket("/").expect("root socket");
        socket1.join("room");
        let _ = session1.poll().await.unwrap();
        let pid = socket1.pid().expect("recovery pid").to_owned();
        let old_sid = socket1.id().to_owned();

        // First broadcast gives the client a real recovery offset and history anchor.
        server.emit("seen", vec![Arg::from("first")]).await.unwrap();
        let seen = event_args_from_poll(&session1.poll().await.unwrap());
        let anchor = seen
            .last()
            .and_then(Value::as_str)
            .expect("seen offset")
            .to_owned();

        let stored = StoredSession {
            sid: old_sid.clone(),
            rooms: socket1.rooms().into_iter().collect(),
            data: json!({"counter": 7}),
        };
        server
            .inner
            .adapter
            .persist_session(&pid, stored)
            .await
            .unwrap();
        // Remove the live socket without overwriting the persisted recovery session.
        server
            .inner
            .close_socket(socket1.clone(), "client namespace disconnect", false, true)
            .await;

        // Broadcast while the client is away; it must be replayed in order after CONNECT.
        server.emit("missed", vec![Arg::from(7)]).await.unwrap();
        assert_eq!(server.metrics().recovery_success, 0);

        let session2 = server.inner.create_engine_session(Handshake::default());
        let auth = json!({"pid": pid, "offset": anchor});
        session2.client.on_engine_text(&format!("0{auth}"));
        let recovered = wait_for_connected_socket(&session2).await;
        assert!(recovered.recovered());
        assert_eq!(recovered.id(), old_sid);
        assert_eq!(recovered.pid(), Some(pid.as_str()));
        assert_eq!(recovered.data(), json!({"counter": 7}));
        assert!(recovered.rooms().iter().any(|room| room == "room"));
        let metrics = server.metrics();
        assert_eq!(metrics.recovery_success, 1);
        assert_eq!(metrics.recovery_missed_packets, 1);

        let payload = tokio::time::timeout(Duration::from_secs(1), session2.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        let frames: Vec<&str> = payload.split('\x1e').collect();
        assert_eq!(frames.len(), 2, "unexpected replay payload: {payload:?}");
        assert!(
            frames[0].starts_with(&format!("40{{\"sid\":\"{old_sid}\"")),
            "{}",
            frames[0]
        );
        let missed = event_args_from_poll(frames[1]);
        assert_eq!(missed[0], json!("missed"));
        assert_eq!(missed[1], json!(7));
        assert!(
            missed
                .last()
                .and_then(Value::as_str)
                .is_some_and(|offset| offset != anchor),
            "replayed packet must carry the new recovery offset: {missed:?}"
        );

        // The stored session was claimed: a second reconnect with the same credentials
        // falls back to a fresh normal socket and leaves recovery metrics unchanged.
        let session3 = server.inner.create_engine_session(Handshake::default());
        session3.client.on_engine_text(&format!("0{auth}"));
        let fallback = wait_for_connected_socket(&session3).await;
        assert!(!fallback.recovered());
        assert_ne!(fallback.id(), old_sid);
        let metrics = server.metrics();
        assert_eq!(metrics.recovery_success, 1);
        assert_eq!(metrics.recovery_missed_packets, 1);
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn recovery_replay_budget_rejection_falls_back_without_touching_metrics() {
        use crate::adapter::StoredSession;

        let server = Server::builder()
            .connection_state_recovery(Duration::from_secs(60), false)
            .max_recovery_replay_packets(1)
            .build()
            .await;
        let session1 = server.inner.create_engine_session(Handshake::default());
        session1.client.on_engine_text("0");
        let socket1 = session1.client.socket("/").expect("root socket");
        let _ = session1.poll().await.unwrap();
        let pid = socket1.pid().expect("recovery pid").to_owned();
        let old_sid = socket1.id().to_owned();
        server.emit("seen", vec![Arg::from("first")]).await.unwrap();
        let seen = event_args_from_poll(&session1.poll().await.unwrap());
        let anchor = seen
            .last()
            .and_then(Value::as_str)
            .expect("seen offset")
            .to_owned();
        server
            .inner
            .adapter
            .persist_session(
                &pid,
                StoredSession {
                    sid: old_sid.clone(),
                    rooms: vec!["room".to_owned()],
                    data: json!({}),
                },
            )
            .await
            .unwrap();
        server
            .inner
            .close_socket(socket1.clone(), "client namespace disconnect", false, true)
            .await;
        // One missed packet plus the CONNECT frame need two replay slots; the budget is one.
        server.emit("missed", vec![Arg::from(1)]).await.unwrap();

        let session2 = server.inner.create_engine_session(Handshake::default());
        let auth = json!({"pid": pid, "offset": anchor});
        session2.client.on_engine_text(&format!("0{auth}"));
        let fallback = wait_for_connected_socket(&session2).await;
        assert!(!fallback.recovered());
        assert_ne!(fallback.id(), old_sid);
        let metrics = server.metrics();
        assert_eq!(metrics.recovery_success, 0);
        assert_eq!(metrics.recovery_missed_packets, 0);
        let payload = session2.poll().await.unwrap();
        assert!(payload.starts_with("40{\"sid\":"), "{payload:?}");
        assert!(!payload.contains("missed"), "{payload:?}");
        assert!(!payload.contains(&old_sid), "{payload:?}");
        server.close().await;
    }
}
