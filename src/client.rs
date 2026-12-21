//! A Socket.IO `Client`: multiplexes namespaces (sockets) over one Engine.IO connection.

use std::sync::{Arc, Mutex, Weak};

use bytes::Bytes;
use serde_json::{Value, json};

use crate::arg::{Ack, Arg};
use crate::engine::EngineSession;
use crate::namespace::Namespace;
use crate::packet::{Decoder, FastEvent, Packet, PacketType};
use crate::server::ServerInner;
use crate::socket::{EncodedPacket, Socket};
use crate::util::FastHashMap;

pub(crate) struct Client {
    engine: Weak<EngineSession>,
    sockets: Mutex<FastHashMap<String, Socket>>,
    decoder: Mutex<Decoder>,
}

impl Client {
    pub(crate) fn new(engine: Weak<EngineSession>) -> Self {
        Self {
            engine,
            sockets: Mutex::new(FastHashMap::default()),
            decoder: Mutex::new(Decoder::new()),
        }
    }

    pub(crate) fn engine(&self) -> Option<Arc<EngineSession>> {
        self.engine.upgrade()
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.engine().and_then(|engine| engine.server())
    }

    pub(crate) fn socket(&self, nsp: &str) -> Option<Socket> {
        self.sockets.lock().expect("client sockets poisoned").get(nsp).cloned()
    }

    pub(crate) fn remove_socket(&self, nsp: &str) -> Option<Socket> {
        self.sockets.lock().expect("client sockets poisoned").remove(nsp)
    }

    fn close_transport(&self) {
        if let Some(engine) = self.engine() {
            engine.close("transport error");
        }
    }

    pub(crate) fn on_engine_text(self: &Arc<Self>, text: &str) {
        let mut decoder = self.decoder.lock().expect("client decoder poisoned");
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
        let decoded = decoder.decode_text(text);
        drop(decoder);
        match decoded {
            Ok(Some(packet)) => self.on_packet(packet),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "invalid Socket.IO packet");
                self.close_transport();
            }
        }
    }

    pub(crate) fn on_engine_binary(self: &Arc<Self>, data: Bytes) {
        let decoded = self
            .decoder
            .lock()
            .expect("client decoder poisoned")
            .decode_binary(data);
        match decoded {
            Ok(Some(packet)) => self.on_packet(packet),
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "invalid Socket.IO binary packet");
                self.close_transport();
            }
        }
    }

    fn on_packet(self: &Arc<Self>, packet: Packet) {
        match packet.packet_type {
            PacketType::Connect => {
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
                self.handle_event(socket, packet);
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

    fn handle_event(&self, socket: Socket, packet: Packet) {
        let event_id = packet.id;
        let Some((name, args)) = packet.into_event_parts() else {
            tracing::warn!("EVENT packet without an event name");
            self.close_transport();
            return;
        };
        self.dispatch_client_event(socket, event_id, name, args);
    }

    fn handle_fast_event(self: &Arc<Self>, event: FastEvent) {
        let Some(socket) = self.socket(&event.nsp) else {
            tracing::debug!(nsp = %event.nsp, "event received for a namespace that is not connected");
            return;
        };
        self.dispatch_client_event(socket, event.id, event.event, event.args);
    }

    fn dispatch_client_event(&self, socket: Socket, event_id: Option<u64>, name: String, args: Vec<Arg>) {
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
        socket.enqueue_event(name, args, ack);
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

    async fn handle_connect(self: &Arc<Self>, packet: Packet) {
        let Some(server) = self.server() else {
            return;
        };
        let target_nsp = packet.nsp.clone();
        if self.socket(&target_nsp).is_some() {
            // A socket is already connected (or connecting) to this namespace: ignore.
            tracing::debug!(nsp = %target_nsp, "duplicate CONNECT packet ignored");
            return;
        }
        let Some((namespace, _pending_guard)) = server.namespace_for(&target_nsp) else {
            let error = crate::arg::ConnectError::new("Invalid namespace");
            self.send_connect_error(&target_nsp, &error);
            return;
        };
        // `_pending_guard` keeps a dynamic namespace alive while this handshake is in flight;
        // dropping it on any exit path reclaims the namespace if no socket ended up joining.

        let engine = self.engine();
        let mut handshake = engine.as_ref().map(|engine| engine.handshake()).unwrap_or_default();
        // Move the auth object out of the CONNECT packet and clone it once for the socket
        // handshake (previously `packet.data` and `auth` were both cloned).
        let auth = match packet.data {
            Value::Null => json!({}),
            auth => auth,
        };
        handshake.auth = auth.clone();
        let has_recovery_auth = auth.get("pid").and_then(Value::as_str).is_some()
            && auth.get("offset").and_then(Value::as_str).is_some();
        let recovery = server.opts.connection_state_recovery.clone();

        // 1. Try connection state recovery first when middlewares should be skipped.
        let mut skip_middlewares = false;
        let mut recovered_socket: Option<Socket> = None;
        if let Some(options) = &recovery {
            if options.skip_middlewares && has_recovery_auth {
                if let Some(pid) = auth.get("pid").and_then(Value::as_str) {
                    recovered_socket = self
                        .try_recover(&server, &namespace, &target_nsp, pid, &auth)
                        .await;
                }
                if recovered_socket.is_some() {
                    skip_middlewares = true;
                }
            }
        }

        let pending_socket = Socket::new(
            self,
            &namespace,
            handshake,
            target_nsp.to_string(),
            Arc::downgrade(&server),
            recovery.as_ref().map(|_| crate::util::random_id(12)),
        );

        if !skip_middlewares {
            // Expose the socket to middleware code while they run.
            self.sockets
                .lock()
                .expect("client sockets poisoned")
                .insert(target_nsp.to_string(), pending_socket.clone());
            for middleware in namespace.middleware_list() {
                if let Err(error) = middleware(pending_socket.clone()).await {
                    self.fail_connect(&target_nsp, &error);
                    return;
                }
            }
            // The client may have disconnected (or sent DISCONNECT) while middlewares ran.
            let engine_closed = engine.as_ref().is_some_and(|engine| engine.is_closed());
            let still_pending = self
                .socket(&target_nsp)
                .is_some_and(|current| current.id() == pending_socket.id());
            if engine_closed || !still_pending {
                self.remove_socket(&target_nsp);
                return;
            }
        }

        // 2. Connection state recovery (regular path: after middlewares).
        let socket = match recovered_socket {
            Some(socket) => socket,
            None => {
                let mut chosen = None;
                if recovery.is_some() && has_recovery_auth && !skip_middlewares {
                    if let Some(pid) = auth.get("pid").and_then(Value::as_str) {
                        tracing::debug!(pid, "attempting connection state recovery");
                        chosen = self
                            .try_recover(&server, &namespace, &target_nsp, pid, &auth)
                            .await;
                        if chosen.is_none() {
                            tracing::debug!(pid, "connection state recovery failed");
                        }
                    }
                }
                chosen.unwrap_or(pending_socket)
            }
        };

        // The client may have disconnected while recovery was running.
        if engine.as_ref().is_some_and(|engine| engine.is_closed()) {
            self.remove_socket(&target_nsp);
            return;
        }
        self.sockets
            .lock()
            .expect("client sockets poisoned")
            .insert(target_nsp.to_string(), socket.clone());

        // 3. Reply with CONNECT.
        let mut data = serde_json::Map::new();
        data.insert("sid".into(), Value::String(socket.id().to_owned()));
        if let Some(pid) = socket.pid() {
            data.insert("pid".into(), Value::String(pid.to_owned()));
        }
        socket.deliver_packet(&Packet::connect(target_nsp.as_ref(), Value::Object(data)));

        // 4. Register the socket.
        socket.mark_connected();
        namespace.add_socket(&socket);

        // 5. Flush broadcasts missed while the connection was down (already encoded frames).
        for missed in socket.take_missed() {
            socket.deliver_encoded(&missed);
        }

        // 6. Start the socket worker: connection listeners run first, then client events in
        // arrival order.
        socket.start_event_loop();
    }

    async fn try_recover(
        self: &Arc<Self>,
        server: &Arc<ServerInner>,
        namespace: &Namespace,
        nsp: &str,
        pid: &str,
        auth: &Value,
    ) -> Option<Socket> {
        let offset = auth.get("offset").and_then(Value::as_str)?;
        let restored = server.adapter.restore_session(pid, offset, nsp).await.ok()??;
        let engine = self.engine();
        let mut handshake = engine.as_ref().map(|engine| engine.handshake()).unwrap_or_default();
        handshake.auth = auth.clone();
        Some(Socket::new_restored(
            self,
            namespace,
            handshake,
            restored,
            nsp.to_owned(),
            Arc::downgrade(server),
            pid.to_owned(),
        ))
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
            if let Some(encoded) = EncodedPacket::encode(&Packet::connect_error(nsp, error), None, None) {
                engine.send_encoded(&encoded);
            }
        }
    }

    /// Called when the Engine.IO connection is closed: closes every namespace socket.
    pub(crate) fn on_engine_close(self: &Arc<Self>, reason: &'static str) {
        let sockets: Vec<Socket> = {
            let mut map = self.sockets.lock().expect("client sockets poisoned");
            map.drain().map(|(_, socket)| socket).collect()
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
        "connect" | "connect_error" | "disconnect" | "disconnecting" | "newListener" | "removeListener"
    )
}