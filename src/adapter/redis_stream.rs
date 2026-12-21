//! Redis Streams cluster adapter.
//!
//! Everything that has to cross nodes travels through Redis Streams — there is no Redis
//! Pub/Sub involved:
//!
//! * `{stream}` — the cluster log. Every node `XADD`s operations to it and every node
//!   (including the publisher) consumes it with `XREAD BLOCK`, applying each entry to its
//!   local sockets. The stream entry id doubles as the connection state recovery offset.
//! * `{stream}:replies:{node}` — per-node reply stream used by request/response operations
//!   (`fetchSockets`, `serverSideEmitWithAck`, broadcast with acknowledgements).
//! * `{stream}:nodes` — sorted set of live nodes (`node id` → expiry timestamp in ms), kept
//!   up to date by a heartbeat task so requesters know which nodes must answer.
//! * `{session_key_prefix}{pid}` — connection state recovery sessions, stored as plain
//!   keys with a TTL (`SET ... PX`).
//!
//! Because consumers resume from the last entry id they processed, a temporary Redis
//! disconnection does not lose packets.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{
    AckResponses, Adapter, BroadcastFlags, RemoteSocket, RestoredSession, StoredSession,
    WirePacket, WirePacketRef, append_offset, recovery_matches,
};
use crate::arg::{Ack, Arg};
use crate::error::Error;
use crate::packet::Packet;
use crate::server::ServerInner;

const OP_BROADCAST: &str = "b";
const OP_BROADCAST_ACK: &str = "ba";
const OP_FETCH: &str = "f";
const OP_JOIN: &str = "j";
const OP_LEAVE: &str = "l";
const OP_DISCONNECT: &str = "d";
const OP_SERVER_EMIT: &str = "se";
const OP_SERVER_EMIT_ACK: &str = "sea";

const REPLY_ACK: &str = "ack";
const REPLY_FETCH: &str = "fetch";
const REPLY_SERVER_ACK: &str = "server_ack";
const REPLY_SERVER_TIMEOUT: &str = "server_timeout";

/// Options for [`RedisStreamAdapter`].
#[derive(Clone, Debug)]
pub struct RedisStreamOptions {
    /// Name of the Redis stream used to forward messages between nodes.
    pub stream_name: String,
    /// Approximate maximum number of entries kept in the stream (`XADD ... MAXLEN ~`).
    /// Recovery can only replay offsets that are still present in the stream.
    pub max_len: usize,
    /// Number of entries fetched per `XREAD` call.
    pub read_count: usize,
    /// How long one blocking `XREAD` waits before looping, in milliseconds.
    pub block_ms: usize,
    /// Prefix of the keys used to store recovery sessions.
    pub session_key_prefix: String,
    /// A node that has not sent a heartbeat for this long is considered gone.
    pub node_ttl: Duration,
    /// How often the node refreshes its heartbeat.
    pub heartbeat_interval: Duration,
    /// Default timeout of request/response operations (`fetchSockets`, `serverSideEmit`).
    pub request_timeout: Duration,
}

impl Default for RedisStreamOptions {
    fn default() -> Self {
        Self {
            stream_name: "socket.io".to_owned(),
            max_len: 10_000,
            read_count: 100,
            block_ms: 2_000,
            session_key_prefix: "sio:session:".to_owned(),
            node_ttl: Duration::from_secs(10),
            heartbeat_interval: Duration::from_secs(3),
            request_timeout: super::DEFAULT_REQUEST_TIMEOUT,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ClusterMessage {
    uid: String,
    op: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    nsp: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    req: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    flags: Option<BroadcastFlags>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    packet: Option<WirePacket>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rooms: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    close: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    event: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args: Option<Vec<Arg>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u64>,
}

/// Borrowing counterpart of [`ClusterMessage`] for the broadcast / broadcast-with-ack hot
/// path: serializes `packet.data`, `nsp` and `flags` in place instead of deep-cloning them.
#[derive(Serialize)]
struct ClusterMessageRef<'a> {
    uid: &'a str,
    op: &'a str,
    #[serde(skip_serializing_if = "is_empty_str")]
    nsp: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    req: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    flags: Option<&'a BroadcastFlags>,
    #[serde(skip_serializing_if = "Option::is_none")]
    packet: Option<WirePacketRef<'a>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    timeout_ms: Option<u64>,
}

fn is_empty_str(value: &&str) -> bool {
    value.is_empty()
}

#[derive(Serialize, Deserialize)]
struct ReplyMessage {
    req: String,
    from: String,
    kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    ack: Option<AckResponses>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sockets: Option<Vec<RemoteSocket>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    args: Option<Vec<Arg>>,
}

struct Inner {
    node_id: String,
    redis: redis::Client,
    manager: ConnectionManager,
    options: RedisStreamOptions,
    server: OnceLock<Weak<ServerInner>>,
    pending: Mutex<HashMap<String, mpsc::UnboundedSender<ReplyMessage>>>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl Inner {
    fn stream(&self) -> &str {
        &self.options.stream_name
    }

    fn nodes_key(&self) -> String {
        format!("{}:nodes", self.options.stream_name)
    }

    fn reply_key(&self, node_id: &str) -> String {
        format!("{}:replies:{node_id}", self.options.stream_name)
    }

    fn session_key(&self, pid: &str) -> String {
        format!("{}{}", self.options.session_key_prefix, pid)
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.get().and_then(Weak::upgrade)
    }

    /// `XADD` one cluster entry. Besides the JSON payload (`m`), the entry carries `op`, `nsp`
/// and `uid` as separate fields (so consumers and recovery replay can filter without parsing
/// JSON) and each binary attachment in its own field (`a0`, `a1`, ...) as raw bytes instead
/// of base64.
    async fn add_entry_raw<T: Serialize>(
        &self,
        uid: &str,
        op: &str,
        nsp: &str,
        message: &T,
        attachments: &[Bytes],
    ) -> Result<String, Error> {
        let payload = serde_json::to_string(message).map_err(|error| Error::Adapter(error.to_string()))?;
        let mut conn = self.manager.clone();
        let mut cmd = redis::cmd("XADD");
        cmd.arg(self.stream())
            .arg("MAXLEN")
            .arg("~")
            .arg(self.options.max_len)
            .arg("*")
            .arg("m")
            .arg(&payload)
            .arg("op")
            .arg(op);
        if !nsp.is_empty() {
            cmd.arg("nsp").arg(nsp);
        }
        cmd.arg("u").arg(uid);
        for (index, bytes) in attachments.iter().enumerate() {
            cmd.arg(format!("a{index}")).arg(bytes.as_ref());
        }
        let id: String = cmd.query_async(&mut conn).await.map_err(redis_error)?;
        Ok(id)
    }

    async fn add_entry(&self, message: &ClusterMessage, attachments: &[Bytes]) -> Result<String, Error> {
        self.add_entry_raw(&message.uid, &message.op, &message.nsp, message, attachments)
            .await
    }

    async fn send_reply(&self, requester: &str, reply: &ReplyMessage) {
        let Ok(payload) = serde_json::to_string(reply) else {
            return;
        };
        let mut conn = self.manager.clone();
        let result: Result<String, _> = redis::cmd("XADD")
            .arg(self.reply_key(requester))
            .arg("MAXLEN")
            .arg("~")
            .arg(1_000)
            .arg("*")
            .arg("m")
            .arg(payload)
            .query_async(&mut conn)
            .await;
        if let Err(error) = result {
            tracing::warn!(%error, "failed to publish cluster reply");
        }
    }

    /// Publish a request and wait until `expected` replies arrived or `timeout` elapsed.
    async fn request<T: Serialize>(
        &self,
        req: &str,
        uid: &str,
        op: &str,
        nsp: &str,
        message: &T,
        expected: usize,
        timeout: Duration,
        attachments: &[Bytes],
    ) -> Result<Vec<ReplyMessage>, Error> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.pending
            .lock()
            .expect("pending mutex poisoned")
            .insert(req.to_owned(), tx);
        if let Err(error) = self.add_entry_raw(uid, op, nsp, message, attachments).await {
            self.pending.lock().expect("pending mutex poisoned").remove(req);
            return Err(error);
        }
        let deadline = tokio::time::Instant::now() + timeout;
        let mut replies = Vec::with_capacity(expected);
        while replies.len() < expected {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(reply)) => replies.push(reply),
                _ => break,
            }
        }
        self.pending.lock().expect("pending mutex poisoned").remove(req);
        Ok(replies)
    }

    /// Node ids with a fresh heartbeat, always including this node.
    ///
    /// One `EVAL` round trip: `TIME`, cutoff computation and `ZRANGEBYSCORE` run atomically
    /// on the Redis server (scores were written with Redis time, so clocks never mismatch).
    async fn alive_nodes(&self) -> Result<Vec<String>, Error> {
        let mut conn = self.manager.clone();
        let ttl_ms = self.options.node_ttl.as_millis().max(1) as i64;
        let mut nodes: Vec<String> = redis::cmd("EVAL")
            .arg(ALIVE_NODES_SCRIPT)
            .arg(1)
            .arg(self.nodes_key())
            .arg(ttl_ms)
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        if !nodes.iter().any(|node| node == &self.node_id) {
            nodes.push(self.node_id.clone());
        }
        Ok(nodes)
    }
}

/// `KEYS[1]` = nodes zset, `ARGV[1]` = node ttl in ms. Returns live node ids.
const ALIVE_NODES_SCRIPT: &str = r#"
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
return redis.call('ZRANGEBYSCORE', KEYS[1], now - tonumber(ARGV[1]), '+inf')
"#;

/// `KEYS[1]` = nodes zset, `ARGV[1]` = node id, `ARGV[2]` = node ttl in ms. Refreshes this
/// node's heartbeat and prunes expired nodes in a single round trip.
const HEARTBEAT_SCRIPT: &str = r#"
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
redis.call('ZADD', KEYS[1], now, ARGV[1])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - tonumber(ARGV[2]))
return now
"#;

/// Cluster adapter backed by Redis Streams.
///
/// Create one with [`RedisStreamAdapter::connect`], hand it to the server builder, and run
/// the same binary on every node. Room membership stays local to each node; broadcasts and
/// socket management operations are forwarded through the stream.
pub struct RedisStreamAdapter {
    inner: Arc<Inner>,
}

impl RedisStreamAdapter {
    /// Connect to Redis and prepare the adapter. Background loops start when the adapter is
    /// bound to a server ([`Adapter::bind`]).
    pub async fn connect(redis_url: &str, options: RedisStreamOptions) -> Result<Arc<Self>, Error> {
        let redis = redis::Client::open(redis_url).map_err(redis_error)?;
        let manager = ConnectionManager::new_with_config(redis.clone(), manager_config())
            .await
            .map_err(redis_error)?;
        let inner = Arc::new(Inner {
            node_id: crate::util::random_id(12),
            redis,
            manager,
            options,
            server: OnceLock::new(),
            pending: Mutex::new(HashMap::new()),
            handles: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        });
        Ok(Arc::new(Self { inner }))
    }

    fn local(&self) -> Option<Arc<ServerInner>> {
        self.inner.server()
    }
}

#[async_trait]
impl Adapter for RedisStreamAdapter {
    fn node_id(&self) -> &str {
        &self.inner.node_id
    }

    fn bind(&self, server: Weak<ServerInner>) {
        let _ = self.inner.server.set(server);
        let mut handles = self.inner.handles.lock().expect("handles mutex poisoned");

        // Heartbeat: register this node and expire dead nodes.
        handles.push(tokio::spawn(heartbeat(Arc::clone(&self.inner))));
        // Cluster log consumer.
        handles.push(tokio::spawn(consume_stream(Arc::clone(&self.inner))));
        // Replies addressed to this node.
        handles.push(tokio::spawn(consume_replies(Arc::clone(&self.inner))));
    }

    async fn broadcast(&self, nsp: &str, packet: Packet, flags: BroadcastFlags) -> Result<(), Error> {
        if flags.local {
            if let Some(server) = self.local() {
                if server.opts.connection_state_recovery.is_some() {
                    let offset = format!("local-{}", crate::util::random_id(8));
                    server.local_broadcast(nsp, &packet, &flags, Some(&offset));
                } else {
                    server.local_broadcast(nsp, &packet, &flags, None);
                }
            }
            return Ok(());
        }
        let node_id = self.inner.node_id.as_str();
        let message = ClusterMessageRef {
            uid: node_id,
            op: OP_BROADCAST,
            nsp,
            req: None,
            flags: Some(&flags),
            packet: Some(WirePacketRef::from_packet(&packet)),
            timeout_ms: None,
        };
        let id = self
            .inner
            .add_entry_raw(node_id, OP_BROADCAST, nsp, &message, &packet.attachments)
            .await?;
        // Deliver locally right away instead of waiting for our own entry to come back
        // through the stream; the consumer skips entries published by this node (see
        // `OP_BROADCAST` in `handle_stream_entry`). The stream id is still used as the
        // recovery offset so offsets stay identical across nodes.
        if let Some(server) = self.local() {
            let offset = server.opts.connection_state_recovery.is_some().then_some(id.as_str());
            server.local_broadcast(nsp, &packet, &flags, offset);
        }
        Ok(())
    }

    async fn broadcast_with_ack(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        if flags.local {
            let Some(server) = self.local() else {
                return Err(Error::Closed);
            };
            return server
                .local_broadcast_with_ack(nsp, &packet, &flags, timeout)
                .await
                .into_result();
        }
        let req = crate::util::random_id(12);
        let nodes = self.inner.alive_nodes().await?;
        let mut message_flags = flags.clone();
        message_flags.local = false;
        let node_id = self.inner.node_id.as_str();
        let message = ClusterMessageRef {
            uid: node_id,
            op: OP_BROADCAST_ACK,
            nsp,
            req: Some(req.as_str()),
            flags: Some(&message_flags),
            packet: Some(WirePacketRef::from_packet(&packet)),
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let replies = self
            .inner
            .request(
                &req,
                node_id,
                OP_BROADCAST_ACK,
                nsp,
                &message,
                nodes.len(),
                timeout + Duration::from_secs(2),
                &packet.attachments,
            )
            .await?;
        let mut combined = AckResponses::default();
        let mut answered = HashSet::new();
        for reply in replies {
            if reply.kind == REPLY_ACK
                && let Some(ack) = reply.ack
            {
                answered.insert(reply.from);
                combined.merge(ack);
            }
        }
        let mut missing: Vec<String> = nodes.into_iter().filter(|node| !answered.contains(node)).collect();
        if missing.is_empty() {
            combined.into_result()
        } else {
            combined.timed_out.append(&mut missing);
            combined.into_result()
        }
    }

    async fn fetch_sockets(&self, nsp: &str, flags: BroadcastFlags) -> Result<Vec<RemoteSocket>, Error> {
        if flags.local {
            let Some(server) = self.local() else {
                return Err(Error::Closed);
            };
            return Ok(server.local_fetch_sockets(nsp, &flags));
        }
        let req = crate::util::random_id(12);
        let nodes = self.inner.alive_nodes().await?;
        let mut message_flags = flags.clone();
        message_flags.local = false;
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_FETCH.into(),
            nsp: nsp.to_owned(),
            req: Some(req.clone()),
            flags: Some(message_flags),
            packet: None,
            rooms: None,
            close: None,
            event: None,
            args: None,
            timeout_ms: None,
        };
        let replies = self
            .inner
            .request(
                &req,
                &self.inner.node_id,
                OP_FETCH,
                nsp,
                &message,
                nodes.len(),
                self.inner.options.request_timeout,
                &[],
            )
            .await?;
        if replies.len() < nodes.len() {
            tracing::warn!(
                received = replies.len(),
                expected = nodes.len(),
                "fetchSockets timed out before every node replied"
            );
        }
        let mut sockets = Vec::new();
        for reply in replies {
            if reply.kind == REPLY_FETCH
                && let Some(mut part) = reply.sockets
            {
                sockets.append(&mut part);
            }
        }
        Ok(sockets)
    }

    async fn sockets_join(&self, nsp: &str, flags: BroadcastFlags, rooms: Vec<String>) -> Result<(), Error> {
        if flags.local {
            if let Some(server) = self.local() {
                server.local_sockets_join(nsp, &flags, &rooms);
            }
            return Ok(());
        }
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_JOIN.into(),
            nsp: nsp.to_owned(),
            req: None,
            flags: Some(flags),
            packet: None,
            rooms: Some(rooms),
            close: None,
            event: None,
            args: None,
            timeout_ms: None,
        };
        self.inner.add_entry(&message, &[]).await.map(|_| ())
    }

    async fn sockets_leave(&self, nsp: &str, flags: BroadcastFlags, rooms: Vec<String>) -> Result<(), Error> {
        if flags.local {
            if let Some(server) = self.local() {
                server.local_sockets_leave(nsp, &flags, &rooms);
            }
            return Ok(());
        }
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_LEAVE.into(),
            nsp: nsp.to_owned(),
            req: None,
            flags: Some(flags),
            packet: None,
            rooms: Some(rooms),
            close: None,
            event: None,
            args: None,
            timeout_ms: None,
        };
        self.inner.add_entry(&message, &[]).await.map(|_| ())
    }

    async fn disconnect_sockets(&self, nsp: &str, flags: BroadcastFlags, close: bool) -> Result<(), Error> {
        if flags.local {
            if let Some(server) = self.local() {
                server.local_disconnect_sockets(nsp, &flags, close).await;
            }
            return Ok(());
        }
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_DISCONNECT.into(),
            nsp: nsp.to_owned(),
            req: None,
            flags: Some(flags),
            packet: None,
            rooms: None,
            close: Some(close),
            event: None,
            args: None,
            timeout_ms: None,
        };
        self.inner.add_entry(&message, &[]).await.map(|_| ())
    }

    async fn server_side_emit(&self, event: &str, args: Vec<Arg>) -> Result<(), Error> {
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_SERVER_EMIT.into(),
            nsp: String::new(),
            req: None,
            flags: None,
            packet: None,
            rooms: None,
            close: None,
            event: Some(event.to_owned()),
            args: Some(args),
            timeout_ms: None,
        };
        self.inner.add_entry(&message, &[]).await.map(|_| ())
    }

    async fn server_side_emit_with_ack(
        &self,
        event: &str,
        args: Vec<Arg>,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        let nodes: Vec<String> = self
            .inner
            .alive_nodes()
            .await?
            .into_iter()
            .filter(|node| node != &self.inner.node_id)
            .collect();
        if nodes.is_empty() {
            return Ok(Vec::new());
        }
        let req = crate::util::random_id(12);
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_SERVER_EMIT_ACK.into(),
            nsp: String::new(),
            req: Some(req.clone()),
            flags: None,
            packet: None,
            rooms: None,
            close: None,
            event: Some(event.to_owned()),
            args: Some(args),
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let replies = self
            .inner
            .request(
                &req,
                &self.inner.node_id,
                OP_SERVER_EMIT_ACK,
                "",
                &message,
                nodes.len(),
                timeout + Duration::from_secs(2),
                &[],
            )
            .await?;
        let mut responses = Vec::new();
        let mut answered = HashSet::new();
        let mut timed_out = Vec::new();
        for reply in replies {
            if reply.kind == REPLY_SERVER_ACK {
                answered.insert(reply.from);
                responses.push(reply.args.unwrap_or_default());
            } else if reply.kind == REPLY_SERVER_TIMEOUT {
                answered.insert(reply.from.clone());
                timed_out.push(reply.from);
            }
        }
        for node in nodes {
            if !answered.contains(&node) {
                timed_out.push(node);
            }
        }
        if timed_out.is_empty() {
            Ok(responses)
        } else {
            Err(Error::AckTimeout {
                responses,
                timed_out,
            })
        }
    }

    async fn persist_session(&self, pid: &str, session: StoredSession) -> Result<(), Error> {
        let Some(server) = self.local() else {
            return Ok(());
        };
        let duration = server
            .opts
            .connection_state_recovery
            .as_ref()
            .map(|recovery| recovery.max_disconnection_duration)
            .unwrap_or(Duration::from_secs(120));
        let ttl_ms = duration.as_millis().max(1) as u64;
        // Redis strings are binary safe: store the JSON bytes directly instead of paying
        // base64's 33% size overhead and CPU on every persisted session.
        let payload = serde_json::to_vec(&session).map_err(|error| Error::Adapter(error.to_string()))?;
        let mut conn = self.inner.manager.clone();
        let _: String = redis::cmd("SET")
            .arg(self.inner.session_key(pid))
            .arg(payload)
            .arg("PX")
            .arg(ttl_ms)
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        Ok(())
    }

    async fn restore_session(&self, pid: &str, offset: &str, nsp: &str) -> Result<Option<RestoredSession>, Error> {
        let Some(server) = self.local() else {
            return Ok(None);
        };
        let key = self.inner.session_key(pid);
        let mut conn = self.inner.manager.clone();

        // GETDEL is Redis 6.2+; use an atomic GET+DEL pipeline so Redis 5.0 works as well.
        let (raw_session, _deleted): (Option<Vec<u8>>, i64) = redis::pipe()
            .atomic()
            .get(&key)
            .del(&key)
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        let Some(raw_session) = raw_session else {
            tracing::debug!(pid, "session recovery rejected: no stored session");
            return Ok(None);
        };
        let session = match serde_json::from_slice::<StoredSession>(&raw_session) {
            Ok(session) => session,
            Err(_) => {
                // Backward compatibility: earlier versions stored base64-encoded JSON.
                let Ok(decoded) = STANDARD.decode(&raw_session) else {
                    tracing::warn!(pid, "session recovery rejected: invalid session payload");
                    return Ok(None);
                };
                let Ok(session) = serde_json::from_slice::<StoredSession>(&decoded) else {
                    tracing::warn!(pid, "session recovery rejected: invalid session payload");
                    return Ok(None);
                };
                session
            }
        };

        // The offset must still exist in the stream.
        let anchor: redis::Value = redis::cmd("XRANGE")
            .arg(self.inner.stream())
            .arg(offset)
            .arg(offset)
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        if parse_entries(anchor).is_empty() {
            tracing::debug!(pid, offset, "session recovery rejected: offset no longer in the stream");
            return Ok(None);
        }

        let rooms: HashSet<String> = session.rooms.iter().cloned().collect();
        let mut missed = Vec::new();
        let mut cursor = next_offset(offset);
        const MAX_ROUNDS: usize = 200;
        for _ in 0..MAX_ROUNDS {
            let value: redis::Value = redis::cmd("XRANGE")
                .arg(self.inner.stream())
                .arg(&cursor)
                .arg("+")
                .arg("COUNT")
                .arg(self.inner.options.read_count.max(1))
                .query_async(&mut conn)
                .await
                .map_err(redis_error)?;
            let entries = parse_entries(value);
            if entries.is_empty() {
                break;
            }
            for entry in entries {
                cursor = next_offset(&entry.id);
                // Filter on the dedicated stream fields before paying for JSON parsing:
                // busy streams mostly contain entries for other namespaces or operations.
                if entry.op.as_deref() != Some(OP_BROADCAST) || entry.nsp.as_deref() != Some(nsp) {
                    continue;
                }
                let Ok(message) = serde_json::from_str::<ClusterMessage>(&entry.payload) else {
                    continue;
                };
                let Some(flags) = message.flags.as_ref() else {
                    continue;
                };
                let Some(packet) = message.packet.and_then(|wire| wire.into_packet(entry.attachments)) else {
                    continue;
                };
                if recovery_matches(&rooms, &session.sid, flags) {
                    missed.push(append_offset(&packet, &entry.id));
                }
            }
        }
        let _ = server;
        Ok(Some(RestoredSession {
            sid: session.sid,
            rooms: session.rooms,
            data: session.data,
            missed,
        }))
    }

    async fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        {
            let mut handles = self.inner.handles.lock().expect("handles mutex poisoned");
            for handle in handles.drain(..) {
                handle.abort();
            }
        }
        self.inner.pending.lock().expect("pending mutex poisoned").clear();
        let mut conn = self.inner.manager.clone();
        let _: Result<i64, _> = redis::cmd("ZREM")
            .arg(self.inner.nodes_key())
            .arg(&self.inner.node_id)
            .query_async(&mut conn)
            .await;
    }
}


async fn heartbeat(inner: Arc<Inner>) {
    let ttl_ms = inner.options.node_ttl.as_millis() as i64;
    loop {
        if inner.closed.load(Ordering::Acquire) {
            break;
        }
        match heartbeat_once(&inner, ttl_ms).await {
            Ok(()) => {}
            Err(error) => tracing::debug!(%error, "redis heartbeat failed"),
        }
        tokio::time::sleep(inner.options.heartbeat_interval).await;
    }
}

async fn heartbeat_once(inner: &Inner, ttl_ms: i64) -> Result<(), Error> {
    let mut conn = inner.manager.clone();
    let _: i64 = redis::cmd("EVAL")
        .arg(HEARTBEAT_SCRIPT)
        .arg(1)
        .arg(inner.nodes_key())
        .arg(&inner.node_id)
        .arg(ttl_ms)
        .query_async(&mut conn)
        .await
        .map_err(redis_error)?;
    Ok(())
}

/// Connection manager settings: the default response timeout (500 ms) is shorter than a
/// blocking `XREAD ... BLOCK`, so command responses must never time out here.
fn manager_config() -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_response_timeout(None)
        .set_connection_timeout(Some(Duration::from_secs(5)))
}

async fn consume_stream(inner: Arc<Inner>) {
    let mut connection = match ConnectionManager::new_with_config(inner.redis.clone(), manager_config()).await {
        Ok(connection) => connection,
        Err(error) => {
            tracing::error!(%error, "redis stream consumer could not connect");
            return;
        }
    };
    let mut last_id = "$".to_owned();
    while !inner.closed.load(Ordering::Acquire) {
        let result: Result<redis::Value, redis::RedisError> = redis::cmd("XREAD")
            .arg("COUNT")
            .arg(inner.options.read_count.max(1))
            .arg("BLOCK")
            .arg(inner.options.block_ms)
            .arg("STREAMS")
            .arg(inner.stream())
            .arg(&last_id)
            .query_async(&mut connection)
            .await;
        match result {
            Ok(value) => {
                for entry in parse_entries(value) {
                    last_id = entry.id.clone();
                    if let Err(error) = handle_stream_entry(&inner, entry).await {
                        tracing::warn!(%error, entry = %last_id, "failed to handle cluster message");
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, "redis XREAD failed; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

async fn handle_stream_entry(inner: &Arc<Inner>, entry: StreamEntry) -> Result<(), Error> {
    // Cheap routing-field filters before paying for JSON deserialization: drop our own
    // broadcasts (already delivered locally right after `XADD`) and unknown operations.
    if entry.op.as_deref() == Some(OP_BROADCAST) && entry.uid.as_deref() == Some(inner.node_id.as_str()) {
        return Ok(());
    }
    if let Some(op) = entry.op.as_deref()
        && !matches!(
            op,
            OP_BROADCAST | OP_BROADCAST_ACK | OP_FETCH | OP_JOIN | OP_LEAVE | OP_DISCONNECT | OP_SERVER_EMIT | OP_SERVER_EMIT_ACK
        )
    {
        tracing::debug!(op, "ignoring unknown cluster op");
        return Ok(());
    }
    let message: ClusterMessage = serde_json::from_str(&entry.payload)
        .map_err(|error| Error::Adapter(format!("invalid cluster message: {error}")))?;
    let Some(server) = inner.server() else {
        return Ok(());
    };
    let ClusterMessage {
        uid,
        op,
        nsp,
        req,
        flags,
        packet,
        rooms,
        close,
        event,
        args,
        timeout_ms,
    } = message;
    let flags = flags.unwrap_or_default();
    match op.as_str() {
        OP_BROADCAST => {
            // Fallback for entries produced before the `u` stream field existed.
            if uid == inner.node_id {
                return Ok(());
            }
            let Some(packet) = packet.and_then(|wire| wire.into_packet(entry.attachments)) else {
                return Ok(());
            };
            let offset = server
                .opts
                .connection_state_recovery
                .is_some()
                .then_some(entry.id.as_str());
            server.local_broadcast(&nsp, &packet, &flags, offset);
        }
        OP_BROADCAST_ACK => {
            // Waiting for client acknowledgements can take up to `timeout_ms`: run it off the
            // stream consumer so later entries (broadcasts, joins, ...) are not blocked.
            let Some(req) = req else {
                return Ok(());
            };
            let Some(packet) = packet.and_then(|wire| wire.into_packet(entry.attachments)) else {
                return Ok(());
            };
            let timeout = Duration::from_millis(timeout_ms.unwrap_or(5_000));
            if !server.local_has_targets(&nsp, &flags) {
                // Nothing to wait for on this node: reply immediately, off the consumer loop.
                let reply = ReplyMessage {
                    req,
                    from: inner.node_id.clone(),
                    kind: REPLY_ACK.into(),
                    ack: Some(AckResponses::default()),
                    sockets: None,
                    args: None,
                };
                let inner = Arc::clone(inner);
                tokio::spawn(async move {
                    inner.send_reply(&uid, &reply).await;
                });
                return Ok(());
            }
            let inner = Arc::clone(inner);
            tokio::spawn(async move {
                let Some(server) = inner.server() else {
                    return;
                };
                let ack = server.local_broadcast_with_ack(&nsp, &packet, &flags, timeout).await;
                let reply = ReplyMessage {
                    req,
                    from: inner.node_id.clone(),
                    kind: REPLY_ACK.into(),
                    ack: Some(ack),
                    sockets: None,
                    args: None,
                };
                inner.send_reply(&uid, &reply).await;
            });
        }
        OP_FETCH => {
            let Some(req) = req else {
                return Ok(());
            };
            let sockets = server.local_fetch_sockets(&nsp, &flags);
            let reply = ReplyMessage {
                req,
                from: inner.node_id.clone(),
                kind: REPLY_FETCH.into(),
                ack: None,
                sockets: Some(sockets),
                args: None,
            };
            // The reply is a Redis round trip: never block the stream consumer on it.
            let inner = Arc::clone(inner);
            tokio::spawn(async move {
                inner.send_reply(&uid, &reply).await;
            });
        }
        OP_JOIN => {
            if let Some(rooms) = rooms.as_deref() {
                server.local_sockets_join(&nsp, &flags, rooms);
            }
        }
        OP_LEAVE => {
            if let Some(rooms) = rooms.as_deref() {
                server.local_sockets_leave(&nsp, &flags, rooms);
            }
        }
        OP_DISCONNECT => {
            // Disconnecting sockets may persist recovery sessions (one Redis write per
            // socket): keep it off the stream consumer.
            let close = close.unwrap_or(false);
            let inner = Arc::clone(inner);
            tokio::spawn(async move {
                let Some(server) = inner.server() else {
                    return;
                };
                server.local_disconnect_sockets(&nsp, &flags, close).await;
            });
        }
        OP_SERVER_EMIT => {
            if uid == inner.node_id {
                return Ok(());
            }
            if let Some(event) = event.as_deref() {
                server.local_server_side_emit(event, args.unwrap_or_default(), None);
            }
        }
        OP_SERVER_EMIT_ACK => {
            if uid == inner.node_id {
                return Ok(());
            }
            let (Some(req), Some(event)) = (req, event) else {
                return Ok(());
            };
            let timeout = Duration::from_millis(timeout_ms.unwrap_or(5_000));
            let (ack, rx) = Ack::channel();
            server.local_server_side_emit(&event, args.unwrap_or_default(), Some(ack));
            let inner = Arc::clone(inner);
            let requester = uid;
            tokio::spawn(async move {
                let reply = match tokio::time::timeout(timeout, rx).await {
                    Ok(Ok(args)) => ReplyMessage {
                        req,
                        from: inner.node_id.clone(),
                        kind: REPLY_SERVER_ACK.into(),
                        ack: None,
                        sockets: None,
                        args: Some(args),
                    },
                    _ => ReplyMessage {
                        req,
                        from: inner.node_id.clone(),
                        kind: REPLY_SERVER_TIMEOUT.into(),
                        ack: None,
                        sockets: None,
                        args: None,
                    },
                };
                inner.send_reply(&requester, &reply).await;
            });
        }
        other => {
            tracing::debug!(op = other, "ignoring unknown cluster op");
        }
    }
    Ok(())
}

async fn consume_replies(inner: Arc<Inner>) {
    let mut connection = match ConnectionManager::new_with_config(inner.redis.clone(), manager_config()).await {
        Ok(connection) => connection,
        Err(error) => {
            tracing::error!(%error, "redis reply consumer could not connect");
            return;
        }
    };
    let key = inner.reply_key(&inner.node_id);
    // Replaying old replies is harmless: replies whose request is no longer pending are
    // dropped, and the stream is trimmed.
    let mut last_id = "0-0".to_owned();
    while !inner.closed.load(Ordering::Acquire) {
        let result: Result<redis::Value, redis::RedisError> = redis::cmd("XREAD")
            .arg("COUNT")
            .arg(100)
            .arg("BLOCK")
            .arg(inner.options.block_ms)
            .arg("STREAMS")
            .arg(&key)
            .arg(&last_id)
            .query_async(&mut connection)
            .await;
        match result {
            Ok(value) => {
                for entry in parse_entries(value) {
                    last_id = entry.id;
                    let Ok(reply) = serde_json::from_str::<ReplyMessage>(&entry.payload) else {
                        continue;
                    };
                    let sender = inner
                        .pending
                        .lock()
                        .expect("pending mutex poisoned")
                        .get(&reply.req)
                        .cloned();
                    if let Some(sender) = sender {
                        let _ = sender.send(reply);
                    }
                }
            }
            Err(error) => {
                tracing::warn!(%error, "redis reply XREAD failed; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

fn redis_error(error: redis::RedisError) -> Error {
    Error::Adapter(format!("redis: {error}"))
}

/// Increment the sequence part of a stream id (`"<ms>-<seq>"`). Redis 5.0 does not support
/// exclusive ranges, so replay starts at the next id instead.
fn next_offset(offset: &str) -> String {
    match offset.split_once('-') {
        Some((millis, sequence)) => {
            let sequence = sequence.parse::<u64>().unwrap_or(0);
            format!("{millis}-{}", sequence + 1)
        }
        None => offset.to_owned(),
    }
}

/// One stream entry with its routing fields and raw binary attachments already split out.
struct StreamEntry {
    id: String,
    payload: String,
    op: Option<String>,
    nsp: Option<String>,
    uid: Option<String>,
    attachments: Vec<Bytes>,
}

fn value_as_bytes(value: &redis::Value) -> Option<&[u8]> {
    match value {
        redis::Value::BulkString(bytes) => Some(bytes.as_slice()),
        redis::Value::SimpleString(text) => Some(text.as_bytes()),
        redis::Value::VerbatimString { text, .. } => Some(text.as_bytes()),
        _ => None,
    }
}

fn value_into_string(value: redis::Value) -> Option<String> {
    match value {
        redis::Value::BulkString(bytes) => String::from_utf8(bytes).ok(),
        redis::Value::SimpleString(text) => Some(text),
        redis::Value::VerbatimString { text, .. } => Some(text),
        _ => None,
    }
}

/// Extract stream entries from an `XREAD` or `XRANGE` reply, taking ownership of the bytes
/// (no payload copies).
///
/// `XREAD` wraps the entries of each stream in a `[stream_name, [entry, ...]]` block, while
/// `XRANGE` returns the entries directly as `[[id, [field, value, ...]], ...]`.
fn parse_entries(value: redis::Value) -> Vec<StreamEntry> {
    let mut out = Vec::new();
    let redis::Value::Array(items) = value else {
        return out;
    };
    for item in items {
        let redis::Value::Array(parts) = item else {
            continue;
        };
        if parts.len() < 2 {
            continue;
        }
        let stream_block = matches!(
            &parts[1],
            redis::Value::Array(entries)
                if entries.first().is_some_and(|first| matches!(first, redis::Value::Array(_)))
        );
        if stream_block {
            let mut iter = parts.into_iter();
            let _stream_name = iter.next();
            if let Some(redis::Value::Array(entries)) = iter.next() {
                for entry in entries {
                    if let redis::Value::Array(entry_parts) = entry {
                        collect_entry(entry_parts, &mut out);
                    }
                }
            }
        } else {
            collect_entry(parts, &mut out);
        }
    }
    out
}

fn collect_entry(parts: Vec<redis::Value>, out: &mut Vec<StreamEntry>) {
    let mut parts = parts.into_iter();
    let Some(id) = parts.next().and_then(value_into_string) else {
        return;
    };
    let Some(redis::Value::Array(fields)) = parts.next() else {
        return;
    };
    let mut payload = None;
    let mut op = None;
    let mut nsp = None;
    let mut uid = None;
    let mut attachments: Vec<Option<Bytes>> = Vec::new();
    let mut fields = fields.into_iter();
    loop {
        let Some(key) = fields.next() else {
            break;
        };
        let Some(value) = fields.next() else {
            break;
        };
        // Match the field name bytes in place: no temporary `String` per field per entry.
        match value_as_bytes(&key) {
            Some(b"m") => payload = value_into_string(value),
            Some(b"op") => op = value_into_string(value),
            Some(b"nsp") => nsp = value_into_string(value),
            Some(b"u") => uid = value_into_string(value),
            Some(other) => {
                if let Some(index) = other
                    .strip_prefix(b"a")
                    .and_then(|digits| std::str::from_utf8(digits).ok())
                    .and_then(|digits| digits.parse::<usize>().ok())
                    && let redis::Value::BulkString(bytes) = value
                {
                    if attachments.len() <= index {
                        attachments.resize_with(index + 1, || None);
                    }
                    attachments[index] = Some(Bytes::from(bytes));
                }
            }
            None => {}
        }
    }
    let Some(payload) = payload else {
        return;
    };
    out.push(StreamEntry {
        id,
        payload,
        op,
        nsp,
        uid,
        attachments: attachments.into_iter().map(Option::unwrap_or_default).collect(),
    });
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn check<T: Send + Sync>() {}
    check::<RedisStreamAdapter>();
}