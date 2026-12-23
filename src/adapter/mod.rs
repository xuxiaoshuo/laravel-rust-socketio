//! Cluster adapters.
//!
//! Two adapters ship with this crate:
//!
//! * [`LocalAdapter`] — in-process fan-out for a single server (used by default and in tests).
//! * [`RedisStreamAdapter`] — fans packets out through a Redis Stream so several server nodes
//!   behave as one Socket.IO cluster, without Redis Pub/Sub.
//!
//! Adapters own the cluster-wide operations: broadcasts (with optional acknowledgements),
//! `fetchSockets`, `socketsJoin` / `socketsLeave`, `disconnectSockets`, `serverSideEmit`
//! and the connection state recovery store.

mod local;
#[cfg(feature = "redis-stream")]
mod redis_stream;

use std::sync::{Arc, Weak};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::arg::{Arg, Handshake};
use crate::error::Error;
use crate::packet::{Packet, PacketType};
use crate::server::ServerInner;
use crate::socket::EncodedPacket;

pub use local::LocalAdapter;
#[cfg(feature = "redis-stream")]
pub use redis_stream::{RedisStreamAdapter, RedisStreamOptions};

/// Options that select which sockets an operation applies to, plus Socket.IO broadcast flags.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BroadcastFlags {
    /// Only sockets in at least one of these rooms (empty = every socket of the namespace).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rooms: Vec<String>,
    /// Never sockets in any of these rooms.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub except: Vec<String>,
    /// Never this socket (used by `socket.to(..)` and `socket.broadcast()`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub except_socket: Option<String>,
    /// Only sockets connected to the node that issued the operation.
    #[serde(default, skip_serializing_if = "is_false")]
    pub local: bool,
    /// Drop the packet for sockets whose transport is not writable right now.
    #[serde(default, skip_serializing_if = "is_false")]
    pub volatile: bool,
    /// Acknowledgement timeout for broadcast-with-ack operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl BroadcastFlags {
    /// Whether no flag is set; cluster messages can omit their metadata in that case.
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) fn is_default(&self) -> bool {
        self.rooms.is_empty()
            && self.except.is_empty()
            && self.except_socket.is_none()
            && !self.local
            && !self.volatile
            && self.timeout_ms.is_none()
    }

    /// Whether a socket with the given rooms is selected by these flags.
    pub fn matches(&self, socket_id: &str, rooms: &std::collections::HashSet<String>) -> bool {
        if self.except_socket.as_deref() == Some(socket_id) {
            return false;
        }
        if self.except.iter().any(|room| rooms.contains(room)) {
            return false;
        }
        self.rooms.is_empty() || self.rooms.iter().any(|room| rooms.contains(room))
    }
}

/// A socket as seen by `fetchSockets()` (also for sockets living on another node).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RemoteSocket {
    /// The Socket.IO socket id.
    pub id: String,
    /// The rooms the socket is in.
    pub rooms: Vec<String>,
    /// The socket's `data` attribute.
    #[serde(default)]
    pub data: Value,
    /// Handshake information of the underlying connection.
    pub handshake: Handshake,
}

/// The state stored for connection state recovery when a socket disconnects.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StoredSession {
    /// Socket id to restore.
    pub sid: String,
    /// Rooms to restore.
    pub rooms: Vec<String>,
    /// `socket.data` to restore.
    #[serde(default)]
    pub data: Value,
}

/// The result of a successful session recovery: the restored state plus the packets that
/// were broadcast while the client was away.
#[derive(Clone, Debug)]
pub struct RestoredSession {
    /// Socket id to restore.
    pub sid: String,
    /// Rooms to restore.
    pub rooms: Vec<String>,
    /// `socket.data` to restore.
    pub data: Value,
    /// Missed packets, with their recovery offset already appended to the text frame and
    /// encoded once (no intermediate `Packet`/`Value` tree is rebuilt at reconnect time).
    pub missed: Vec<EncodedPacket>,
}

/// Acknowledgements collected for a cluster-wide broadcast with ack.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct AckResponses {
    /// One entry per socket that acknowledged.
    #[serde(default)]
    pub responses: Vec<Vec<Arg>>,
    /// Socket ids that did not acknowledge before the timeout.
    #[serde(default)]
    pub timed_out: Vec<String>,
}

impl AckResponses {
    /// Merge responses collected by another node.
    pub fn merge(&mut self, other: AckResponses) {
        self.responses.extend(other.responses);
        self.timed_out.extend(other.timed_out);
    }

    /// Turn the collected responses into a result, failing when any socket timed out.
    pub fn into_result(self) -> Result<Vec<Vec<Arg>>, Error> {
        if self.timed_out.is_empty() {
            Ok(self.responses)
        } else {
            Err(Error::AckTimeout {
                responses: self.responses,
                timed_out: self.timed_out,
            })
        }
    }
}

/// The serializable form of a [`Packet`] used in adapter messages.
///
/// Binary attachments are not embedded (base64) in the JSON payload: `bin` only records how
/// many attachments follow, and transports carry the raw bytes out of band (for example in
/// dedicated Redis Stream fields) to avoid the 33% base64 overhead and the encode/decode CPU.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
pub(crate) struct WirePacket {
    t: u8,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    nsp: String,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    id: Option<u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    bin: usize,
}

#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
fn is_zero(value: &usize) -> bool {
    *value == 0
}

#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
impl WirePacket {
    /// Rebuild the packet from its JSON form plus the raw attachments carried out of band.
    pub(crate) fn into_packet(self, attachments: Vec<Bytes>) -> Option<Packet> {
        let packet_type = PacketType::from_u8(self.t)?;
        if attachments.len() != self.bin {
            return None;
        }
        Some(Packet {
            packet_type,
            nsp: std::borrow::Cow::Owned(if self.nsp.is_empty() {
                "/".into()
            } else {
                self.nsp
            }),
            data: self.data,
            id: self.id,
            attachments,
        })
    }
}

/// Borrowing counterpart of [`WirePacket`] for serialization: avoids cloning `nsp` and the
/// whole `data` JSON tree before writing the cluster message.
#[derive(Serialize)]
#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
pub(crate) struct WirePacketRef<'a> {
    t: u8,
    #[serde(skip_serializing_if = "is_empty_str")]
    nsp: &'a str,
    #[serde(skip_serializing_if = "Value::is_null")]
    data: &'a Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<u64>,
    #[serde(skip_serializing_if = "is_zero")]
    bin: usize,
}

#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
fn is_empty_str(value: &&str) -> bool {
    value.is_empty()
}

#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
impl<'a> WirePacketRef<'a> {
    pub(crate) fn from_packet(packet: &'a Packet) -> Self {
        Self {
            t: packet.packet_type as u8,
            nsp: packet.nsp.as_ref(),
            data: &packet.data,
            id: packet.id,
            bin: packet.attachments.len(),
        }
    }
}

/// Whether a packet broadcast with `flags` concerns a recovered socket in `rooms`.
///
/// Takes the socket's room list directly: recovery room lists are tiny (typically 1–2
/// entries), so linear membership checks avoid allocating and hashing a temporary set.
pub(crate) fn recovery_matches(rooms: &[String], socket_id: &str, flags: &BroadcastFlags) -> bool {
    if flags.except_socket.as_deref() == Some(socket_id) {
        return false;
    }
    let joined = |room: &String| rooms.iter().any(|candidate| candidate == room);
    if flags.except.iter().any(joined) {
        return false;
    }
    flags.rooms.is_empty() || flags.rooms.iter().any(joined)
}

/// The cluster adapter contract.
///
/// Room bookkeeping for local sockets stays in memory on each node; an adapter only has to
/// fan operations out to the other nodes (and back to its own node) and implement the
/// connection state recovery store.
#[async_trait]
pub trait Adapter: Send + Sync + 'static {
    /// The unique id of this server node within the cluster.
    fn node_id(&self) -> &str;

    /// Called once by the server after it has been built; adapters start their background
    /// tasks (stream consumers, heartbeats, ...) here.
    fn bind(&self, server: Weak<ServerInner>);

    /// Broadcast a packet to every matching socket in the cluster.
    async fn broadcast(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
    ) -> Result<(), Error>;

    /// Broadcast an event straight from its name and arguments.
    ///
    /// Adapters that can encode the final Socket.IO frame themselves (Local and Redis
    /// Streams) override this to skip building an intermediate `Packet`/`Value` tree. The
    /// default implementation preserves compatibility for custom adapters.
    async fn broadcast_event(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        let mut all = Vec::with_capacity(args.len() + 1);
        all.push(Arg::Json(Value::String(event.to_owned())));
        all.extend(args);
        let packet = Packet::event(nsp.to_owned(), all, None);
        self.broadcast(nsp, packet, flags).await
    }

    /// [`Adapter::broadcast`] taking shared flags so built-in adapters avoid deep-cloning
    /// the room lists on every broadcast. Custom adapters inherit a cloning fallback.
    async fn broadcast_shared(
        &self,
        nsp: &str,
        packet: Packet,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast(nsp, packet, (*flags).clone()).await
    }

    /// [`Adapter::broadcast_event`] taking shared flags. Built-in adapters override both
    /// this and `broadcast_event_shared` to avoid cloning the flags per broadcast.
    async fn broadcast_event_shared(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast_event(nsp, event, args, (*flags).clone())
            .await
    }

    /// Broadcast a packet and collect one acknowledgement per targeted socket.
    async fn broadcast_with_ack(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error>;

    /// List the sockets matching `flags` across the cluster.
    async fn fetch_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
    ) -> Result<Vec<RemoteSocket>, Error>;

    /// Make every matching socket join `rooms`.
    async fn sockets_join(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error>;

    /// Make every matching socket leave `rooms`.
    async fn sockets_leave(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error>;

    /// Disconnect every matching socket (`close` also closes the low-level connection).
    async fn disconnect_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        close: bool,
    ) -> Result<(), Error>;

    /// Send a server-side event to the other nodes of the cluster.
    async fn server_side_emit(&self, event: &str, args: Vec<Arg>) -> Result<(), Error>;

    /// Send a server-side event to the other nodes and collect their acknowledgements
    /// (one entry per responding node).
    async fn server_side_emit_with_ack(
        &self,
        event: &str,
        args: Vec<Arg>,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error>;

    /// Store a disconnected socket's state so it can be recovered later.
    async fn persist_session(&self, pid: &str, session: StoredSession) -> Result<(), Error>;

    /// Try to restore a session. Returns `None` when the session expired, was already
    /// restored, or the offset is no longer in the retained history.
    async fn restore_session(
        &self,
        pid: &str,
        offset: &str,
        nsp: &str,
    ) -> Result<Option<RestoredSession>, Error>;

    /// Stop background tasks and release resources.
    async fn close(&self);
}

/// Default timeout for cluster request/response operations (fetchSockets, serverSideEmit).
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
