//! Broadcast builders (`io.to("room").except("other").emit(...)`).

use std::sync::{Arc, LazyLock};
use std::time::Duration;

use crate::adapter::{BroadcastFlags, RemoteSocket};
use crate::arg::{Arg, IntoArgs, IntoRooms};
use crate::error::Error;
use crate::namespace::Namespace;
use crate::packet::Packet;
use crate::server::ServerInner;

/// Build the `data` array of an EVENT packet: `[event, ...args]`.
pub fn event_args(event: &str, args: impl IntoArgs) -> Vec<Arg> {
    let args = args.into_args();
    let mut all = Vec::with_capacity(args.len() + 1);
    all.push(Arg::Json(serde_json::Value::String(event.to_owned())));
    all.extend(args);
    all
}

/// Shared immutable default flags so plain `io.emit()` builds a broadcast without an Arc
/// allocation; builder methods detach via `Arc::make_mut` only when flags are actually set.
static DEFAULT_BROADCAST_FLAGS: LazyLock<Arc<BroadcastFlags>> =
    LazyLock::new(|| Arc::new(BroadcastFlags::default()));

pub(crate) fn default_broadcast_flags() -> Arc<BroadcastFlags> {
    Arc::clone(&DEFAULT_BROADCAST_FLAGS)
}

/// A broadcast in progress. Created by [`crate::Server::to`], [`crate::Namespace::to`],
/// [`crate::Socket::to`] and friends (or directly from `emit`/`broadcast` builders).
///
/// Flags can be chained in any order before terminating with [`Broadcast::emit`] or one of
/// the socket management methods.
#[derive(Clone)]
pub struct Broadcast {
    pub(crate) server: Arc<ServerInner>,
    /// The target namespace handle: cloning it is an `Arc` bump and local broadcasts no
    /// longer need to clone the namespace name or look it up in the namespace registry.
    pub(crate) namespace: Namespace,
    /// Shared so `emit` does not deep-clone the room / except lists on every broadcast.
    pub(crate) flags: Arc<BroadcastFlags>,
}

impl std::fmt::Debug for Broadcast {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Broadcast")
            .field("nsp", &self.namespace.name())
            .field("flags", &self.flags)
            .finish()
    }
}

impl Broadcast {
    /// Restrict the broadcast to the given room(s). Repeated calls add more rooms (the
    /// socket must be in at least one of them).
    pub fn to(mut self, rooms: impl IntoRooms) -> Self {
        Arc::make_mut(&mut self.flags)
            .rooms
            .extend(rooms.into_rooms());
        self
    }

    /// Alias of [`Broadcast::to`].
    pub fn in_(self, rooms: impl IntoRooms) -> Self {
        self.to(rooms)
    }

    /// Exclude the sockets in the given room(s).
    pub fn except(mut self, rooms: impl IntoRooms) -> Self {
        Arc::make_mut(&mut self.flags)
            .except
            .extend(rooms.into_rooms());
        self
    }

    /// Only deliver to sockets connected to this node (skip the cluster adapter and
    /// connection state recovery offsets).
    pub fn local(mut self) -> Self {
        Arc::make_mut(&mut self.flags).local = true;
        self
    }

    /// Drop the packet for sockets whose transport is not currently writable.
    pub fn volatile(mut self) -> Self {
        Arc::make_mut(&mut self.flags).volatile = true;
        self
    }

    /// Set how long to wait for acknowledgements (default: the server's adapter timeout).
    pub fn timeout(mut self, duration: Duration) -> Self {
        Arc::make_mut(&mut self.flags).timeout_ms = Some(duration.as_millis() as u64);
        self
    }

    /// Emit an event to the selected sockets.
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        self.server.metrics.inc_broadcasts_total();
        let args = args.into_args();
        let nsp = self.namespace.name();
        // `.local()` broadcasts are delegated to the adapter:
        // * LocalAdapter records them in its recovery history with a real offset, so they
        //   are replayed after a reconnect like any other broadcast on that node.
        // * Cluster adapters deliver them locally without a synthetic offset, preserving the
        //   client's last valid cluster recovery cursor (the local event is not persisted in
        //   the cluster stream and therefore cannot be replayed).
        self.server
            .adapter
            .broadcast_event_shared(nsp, event, args, Arc::clone(&self.flags))
            .await
    }

    /// Emit an event and collect every recipient's acknowledgement.
    ///
    /// Returns one argument list per acknowledgement; recipients that did not acknowledge
    /// within the timeout are reported in [`Error::AckTimeout`].
    pub async fn emit_with_ack(
        &self,
        event: &str,
        args: impl IntoArgs,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        self.server.metrics.inc_broadcasts_total();
        let nsp = self.namespace.name();
        let packet = Packet::event(nsp, event_args(event, args), None);
        let timeout = self
            .flags
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(self.server.opts.adapter_timeout);
        self.server
            .adapter
            .broadcast_with_ack(nsp, packet, (*self.flags).clone(), timeout)
            .await
    }

    /// List the sockets selected by this broadcast across the cluster.
    pub async fn fetch_sockets(&self) -> Result<Vec<RemoteSocket>, Error> {
        let nsp = self.namespace.name();
        if self.flags.local {
            return Ok(self.server.local_fetch_sockets(nsp, &self.flags));
        }
        self.server
            .adapter
            .fetch_sockets(nsp, (*self.flags).clone())
            .await
    }

    /// Make the selected sockets join `rooms`.
    pub async fn sockets_join(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        let rooms = rooms.into_rooms();
        let nsp = self.namespace.name();
        if self.flags.local {
            self.server.local_sockets_join(nsp, &self.flags, &rooms);
            return Ok(());
        }
        self.server
            .adapter
            .sockets_join(nsp, (*self.flags).clone(), rooms)
            .await
    }

    /// Make the selected sockets leave `rooms`.
    pub async fn sockets_leave(&self, rooms: impl IntoRooms) -> Result<(), Error> {
        let rooms = rooms.into_rooms();
        let nsp = self.namespace.name();
        if self.flags.local {
            self.server.local_sockets_leave(nsp, &self.flags, &rooms);
            return Ok(());
        }
        self.server
            .adapter
            .sockets_leave(nsp, (*self.flags).clone(), rooms)
            .await
    }

    /// Disconnect the selected sockets. With `close`, also close the underlying connection.
    pub async fn disconnect_sockets(&self, close: bool) -> Result<(), Error> {
        let nsp = self.namespace.name();
        if self.flags.local {
            self.server
                .local_disconnect_sockets(nsp, &self.flags, close)
                .await;
            return Ok(());
        }
        self.server
            .adapter
            .disconnect_sockets(nsp, (*self.flags).clone(), close)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(not(feature = "msgpack"))]
    use crate::arg::Handshake;
    use crate::server::Server;
    use serde_json::json;

    #[test]
    fn event_args_places_event_name_first_and_keeps_argument_order() {
        let empty = event_args("ping", ());
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0].as_value(), Some(&json!("ping")));

        let args = event_args("message", ("hello", 42, true, vec![1u8, 2]));
        assert_eq!(args.len(), 5);
        assert_eq!(args[0].as_value(), Some(&json!("message")));
        assert_eq!(args[1].as_value(), Some(&json!("hello")));
        assert_eq!(args[2].as_value(), Some(&json!(42)));
        assert_eq!(args[3].as_value(), Some(&json!(true)));
        assert_eq!(args[4].as_binary().unwrap().as_ref(), &[1, 2]);
    }

    #[tokio::test]
    async fn broadcast_builder_shares_default_flags_and_detaches_before_mutating() {
        let server = Server::builder().build().await;
        let plain = server.broadcast();
        assert!(Arc::ptr_eq(&plain.flags, &default_broadcast_flags()));
        assert!(plain.flags.is_default());

        // Cloning keeps sharing the same flags allocation until a builder method mutates one.
        let clone = plain.clone();
        assert!(Arc::ptr_eq(&plain.flags, &clone.flags));
        let configured = clone
            .to("room-a")
            .in_(["room-b", "room-c"])
            .except("muted")
            .local()
            .volatile()
            .timeout(Duration::from_millis(1234));
        assert_eq!(configured.flags.rooms, ["room-a", "room-b", "room-c"]);
        assert_eq!(configured.flags.except, ["muted"]);
        assert!(configured.flags.local);
        assert!(configured.flags.volatile);
        assert_eq!(configured.flags.timeout_ms, Some(1234));
        assert!(!configured.flags.is_default());
        // The base broadcast was not mutated by the detached child.
        assert!(plain.flags.is_default());
        assert!(Arc::ptr_eq(&plain.flags, &default_broadcast_flags()));
        assert!(!Arc::ptr_eq(&configured.flags, &plain.flags));

        // `Namespace::broadcast` also starts from the shared default flags.
        let namespaced = server.of("/").broadcast();
        assert!(Arc::ptr_eq(&namespaced.flags, &default_broadcast_flags()));
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn local_broadcast_operations_join_fetch_leave_emit_and_disconnect() {
        let server = Server::builder().build().await;
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let socket = session.client.socket("/").expect("root socket");
        let _ = session.poll().await.unwrap();
        socket.join("room");

        server
            .to("room")
            .local()
            .sockets_join(["joined", "extra"])
            .await
            .unwrap();
        let rooms = socket.rooms();
        for room in ["room", "joined", "extra"] {
            assert!(rooms.iter().any(|value| value == room), "missing {room}");
        }
        let fetched = server.to("room").local().fetch_sockets().await.unwrap();
        assert_eq!(fetched.len(), 1);
        assert_eq!(fetched[0].id, socket.id());
        assert!(fetched[0].rooms.iter().any(|room| room == "joined"));

        // except() filters selected room members before fetch/emit.
        let excluded = server
            .to("room")
            .except("joined")
            .local()
            .fetch_sockets()
            .await
            .unwrap();
        assert!(excluded.is_empty());
        server
            .to("room")
            .except("joined")
            .local()
            .emit("skipped", ())
            .await
            .unwrap();
        server
            .to("room")
            .local()
            .emit("hello", ("world", 1))
            .await
            .unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert!(payload.contains("[\"hello\",\"world\",1]"), "{payload:?}");
        assert!(!payload.contains("skipped"), "{payload:?}");

        server
            .to("room")
            .local()
            .sockets_leave("joined")
            .await
            .unwrap();
        assert!(!socket.rooms().iter().any(|room| room == "joined"));
        // Leaving the last selected room removes the socket from that broadcast.
        assert!(
            server
                .to("joined")
                .local()
                .fetch_sockets()
                .await
                .unwrap()
                .is_empty()
        );

        server
            .to("room")
            .local()
            .disconnect_sockets(false)
            .await
            .unwrap();
        assert!(!socket.connected());
        server.close().await;
    }
}
