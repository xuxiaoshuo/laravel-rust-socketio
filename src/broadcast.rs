//! Broadcast builders (`io.to("room").except("other").emit(...)`).

use std::sync::Arc;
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
    pub(crate) flags: BroadcastFlags,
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
        self.flags.rooms.extend(rooms.into_rooms());
        self
    }

    /// Alias of [`Broadcast::to`].
    pub fn in_(self, rooms: impl IntoRooms) -> Self {
        self.to(rooms)
    }

    /// Exclude the sockets in the given room(s).
    pub fn except(mut self, rooms: impl IntoRooms) -> Self {
        self.flags.except.extend(rooms.into_rooms());
        self
    }

    /// Only deliver to sockets connected to this node (skip the cluster adapter and
    /// connection state recovery offsets).
    pub fn local(mut self) -> Self {
        self.flags.local = true;
        self
    }

    /// Drop the packet for sockets whose transport is not currently writable.
    pub fn volatile(mut self) -> Self {
        self.flags.volatile = true;
        self
    }

    /// Set how long to wait for acknowledgements (default: the server's adapter timeout).
    pub fn timeout(mut self, duration: Duration) -> Self {
        self.flags.timeout_ms = Some(duration.as_millis() as u64);
        self
    }

    /// Emit an event to the selected sockets.
    pub async fn emit(&self, event: &str, args: impl IntoArgs) -> Result<(), Error> {
        crate::metrics::Metrics::inc(&self.server.metrics.broadcasts_total);
        let args = args.into_args();
        let nsp = self.namespace.name();
        if self.flags.local {
            // Keep recovery offsets monotonic for clients connected here: local broadcasts
            // never enter the stream, so they get a local pseudo-offset. The frame is
            // encoded directly from event + args without building a Packet/Value tree.
            let offset = self
                .server
                .opts
                .connection_state_recovery
                .is_some()
                .then(crate::util::local_offset);
            return self.server.local_broadcast_event_in(
                &self.namespace,
                event,
                args,
                &self.flags,
                offset.as_deref(),
            );
        }
        self.server
            .adapter
            .broadcast_event(nsp, event, args, self.flags.clone())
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
        crate::metrics::Metrics::inc(&self.server.metrics.broadcasts_total);
        let nsp = self.namespace.name();
        let packet = Packet::event(nsp, event_args(event, args), None);
        let timeout = self
            .flags
            .timeout_ms
            .map(Duration::from_millis)
            .unwrap_or(self.server.opts.adapter_timeout);
        self.server
            .adapter
            .broadcast_with_ack(nsp, packet, self.flags.clone(), timeout)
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
            .fetch_sockets(nsp, self.flags.clone())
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
            .sockets_join(nsp, self.flags.clone(), rooms)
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
            .sockets_leave(nsp, self.flags.clone(), rooms)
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
            .disconnect_sockets(nsp, self.flags.clone(), close)
            .await
    }
}
