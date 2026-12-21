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
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{
    AckResponses, Adapter, BroadcastFlags, RemoteSocket, RestoredSession, StoredSession,
    WirePacket, append_offset, recovery_matches,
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

    async fn add_entry(&self, message: &ClusterMessage) -> Result<String, Error> {
        let payload = serde_json::to_string(message).map_err(|error| Error::Adapter(error.to_string()))?;
        let mut conn = self.manager.clone();
        let id: String = redis::cmd("XADD")
            .arg(self.stream())
            .arg("MAXLEN")
            .arg("~")
            .arg(self.options.max_len)
            .arg("*")
            .arg("m")
            .arg(payload)
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        Ok(id)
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
    async fn request(
        &self,
        req: &str,
        message: &ClusterMessage,
        expected: usize,
        timeout: Duration,
    ) -> Result<Vec<ReplyMessage>, Error> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.pending
            .lock()
            .expect("pending mutex poisoned")
            .insert(req.to_owned(), tx);
        if let Err(error) = self.add_entry(message).await {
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
    async fn alive_nodes(&self) -> Result<Vec<String>, Error> {
        let mut conn = self.manager.clone();
        let now_ms = redis_time_ms(&mut conn).await?;
        let cutoff = now_ms.saturating_sub(self.options.node_ttl.as_millis() as i64);
        let mut nodes: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(self.nodes_key())
            .arg(cutoff)
            .arg("+inf")
            .query_async(&mut conn)
            .await
            .map_err(redis_error)?;
        if !nodes.iter().any(|node| node == &self.node_id) {
            nodes.push(self.node_id.clone());
        }
        Ok(nodes)
    }
}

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
                    server.local_broadcast(nsp, &append_offset(&packet, &offset), &flags);
                } else {
                    server.local_broadcast(nsp, &packet, &flags);
                }
            }
            return Ok(());
        }
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_BROADCAST.into(),
            nsp: nsp.to_owned(),
            req: None,
            flags: Some(flags),
            packet: Some(WirePacket::from_packet(&packet)),
            rooms: None,
            close: None,
            event: None,
            args: None,
            timeout_ms: None,
        };
        self.inner.add_entry(&message).await.map(|_| ())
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
        let message = ClusterMessage {
            uid: self.inner.node_id.clone(),
            op: OP_BROADCAST_ACK.into(),
            nsp: nsp.to_owned(),
            req: Some(req.clone()),
            flags: Some(message_flags),
            packet: Some(WirePacket::from_packet(&packet)),
            rooms: None,
            close: None,
            event: None,
            args: None,
            timeout_ms: Some(timeout.as_millis() as u64),
        };
        let replies = self
            .inner
            .request(&req, &message, nodes.len(), timeout + Duration::from_secs(2))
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
            .request(&req, &message, nodes.len(), self.inner.options.request_timeout)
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
        self.inner.add_entry(&message).await.map(|_| ())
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
        self.inner.add_entry(&message).await.map(|_| ())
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
        self.inner.add_entry(&message).await.map(|_| ())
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
        self.inner.add_entry(&message).await.map(|_| ())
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
            .request(&req, &message, nodes.len(), timeout + Duration::from_secs(2))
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
        let encoded = STANDARD.encode(serde_json::to_vec(&session).map_err(|error| Error::Adapter(error.to_string()))?);
        let mut conn = self.inner.manager.clone();
        let _: String = redis::cmd("SET")
            .arg(self.inner.session_key(pid))
            .arg(encoded)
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
        let (raw_session, _deleted): (Option<String>, i64) = redis::pipe()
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
        let Ok(decoded) = STANDARD.decode(raw_session.as_bytes()) else {
            tracing::warn!(pid, "session recovery rejected: invalid base64 payload");
            return Ok(None);
        };
        let Ok(session) = serde_json::from_slice::<StoredSession>(&decoded) else {
            tracing::warn!(pid, "session recovery rejected: invalid session payload");
            return Ok(None);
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
            for (id, payload) in entries {
                cursor = next_offset(&id);
                let Ok(message) = serde_json::from_str::<ClusterMessage>(&payload) else {
                    continue;
                };
                if message.nsp != nsp || message.op != OP_BROADCAST {
                    continue;
                }
                let Some(flags) = message.flags.as_ref() else {
                    continue;
                };
                let Some(packet) = message.packet.and_then(WirePacket::into_packet) else {
                    continue;
                };
                if recovery_matches(&rooms, &session.sid, flags) {
                    missed.push(append_offset(&packet, &id));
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
        self.inner.closed.store(true, Ordering::SeqCst);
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
        if inner.closed.load(Ordering::SeqCst) {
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
    let now_ms = redis_time_ms(&mut conn).await?;
    let _: i64 = redis::cmd("ZADD")
        .arg(inner.nodes_key())
        .arg(now_ms)
        .arg(&inner.node_id)
        .query_async(&mut conn)
        .await
        .map_err(redis_error)?;
    let _: i64 = redis::cmd("ZREMRANGEBYSCORE")
        .arg(inner.nodes_key())
        .arg("-inf")
        .arg(now_ms - ttl_ms)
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
    while !inner.closed.load(Ordering::SeqCst) {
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
                for (id, payload) in parse_entries(value) {
                    last_id = id.clone();
                    if let Err(error) = handle_stream_entry(&inner, &id, &payload).await {
                        tracing::warn!(%error, entry = %id, "failed to handle cluster message");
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

async fn handle_stream_entry(inner: &Arc<Inner>, entry_id: &str, payload: &str) -> Result<(), Error> {
    let message: ClusterMessage =
        serde_json::from_str(payload).map_err(|error| Error::Adapter(format!("invalid cluster message: {error}")))?;
    let Some(server) = inner.server() else {
        return Ok(());
    };
    let flags = message.flags.clone().unwrap_or_default();
    match message.op.as_str() {
        OP_BROADCAST => {
            let Some(packet) = message.packet.and_then(WirePacket::into_packet) else {
                return Ok(());
            };
            let packet = if server.opts.connection_state_recovery.is_some() {
                append_offset(&packet, entry_id)
            } else {
                packet
            };
            server.local_broadcast(&message.nsp, &packet, &flags);
        }
        OP_BROADCAST_ACK => {
            // Waiting for client acknowledgements can take up to `timeout_ms`: run it off the
            // stream consumer so later entries (broadcasts, joins, ...) are not blocked.
            let Some(req) = message.req.clone() else {
                return Ok(());
            };
            let Some(packet) = message.packet.and_then(WirePacket::into_packet) else {
                return Ok(());
            };
            let timeout = Duration::from_millis(message.timeout_ms.unwrap_or(5_000));
            let inner = Arc::clone(inner);
            let nsp = message.nsp.clone();
            let uid = message.uid.clone();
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
            let Some(req) = message.req.clone() else {
                return Ok(());
            };
            let sockets = server.local_fetch_sockets(&message.nsp, &flags);
            let reply = ReplyMessage {
                req,
                from: inner.node_id.clone(),
                kind: REPLY_FETCH.into(),
                ack: None,
                sockets: Some(sockets),
                args: None,
            };
            inner.send_reply(&message.uid, &reply).await;
        }
        OP_JOIN => {
            if let Some(rooms) = message.rooms.as_deref() {
                server.local_sockets_join(&message.nsp, &flags, rooms);
            }
        }
        OP_LEAVE => {
            if let Some(rooms) = message.rooms.as_deref() {
                server.local_sockets_leave(&message.nsp, &flags, rooms);
            }
        }
        OP_DISCONNECT => {
            // Disconnecting sockets may persist recovery sessions (one Redis write per
            // socket): keep it off the stream consumer.
            let nsp = message.nsp.clone();
            let close = message.close.unwrap_or(false);
            let inner = Arc::clone(inner);
            tokio::spawn(async move {
                let Some(server) = inner.server() else {
                    return;
                };
                server.local_disconnect_sockets(&nsp, &flags, close).await;
            });
        }
        OP_SERVER_EMIT => {
            if message.uid == inner.node_id {
                return Ok(());
            }
            if let Some(event) = message.event.as_deref() {
                server.local_server_side_emit(event, message.args.unwrap_or_default(), None);
            }
        }
        OP_SERVER_EMIT_ACK => {
            if message.uid == inner.node_id {
                return Ok(());
            }
            let (Some(req), Some(event)) = (message.req.clone(), message.event.clone()) else {
                return Ok(());
            };
            let timeout = Duration::from_millis(message.timeout_ms.unwrap_or(5_000));
            let (ack, rx) = Ack::channel();
            server.local_server_side_emit(&event, message.args.unwrap_or_default(), Some(ack));
            let inner = Arc::clone(inner);
            let requester = message.uid.clone();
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
    while !inner.closed.load(Ordering::SeqCst) {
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
                for (id, payload) in parse_entries(value) {
                    last_id = id;
                    let Ok(reply) = serde_json::from_str::<ReplyMessage>(&payload) else {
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

async fn redis_time_ms(conn: &mut ConnectionManager) -> Result<i64, Error> {
    let (seconds, microseconds): (i64, i64) = redis::cmd("TIME").query_async(conn).await.map_err(redis_error)?;
    Ok(seconds * 1_000 + microseconds / 1_000)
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

fn value_as_string(value: &redis::Value) -> Option<String> {
    match value {
        redis::Value::BulkString(bytes) => String::from_utf8(bytes.clone()).ok(),
        redis::Value::SimpleString(text) => Some(text.clone()),
        redis::Value::VerbatimString { text, .. } => Some(text.clone()),
        _ => None,
    }
}

/// Extract `(entry id, payload)` pairs from an `XREAD` or `XRANGE` reply.
///
/// `XREAD` wraps the entries of each stream in a `[stream_name, [entry, ...]]` block, while
/// `XRANGE` returns the entries directly as `[[id, [field, value, ...]], ...]`.
fn parse_entries(value: redis::Value) -> Vec<(String, String)> {
    let mut out = Vec::new();
    let redis::Value::Array(items) = value else {
        return out;
    };
    for item in &items {
        let redis::Value::Array(parts) = item else {
            continue;
        };
        if parts.len() < 2 {
            continue;
        }
        let stream_block = match &parts[1] {
            redis::Value::Array(inner) if inner.first().is_some_and(|first| matches!(first, redis::Value::Array(_))) => {
                Some(inner)
            }
            _ => None,
        };
        match stream_block {
            Some(entries) => collect_entries(entries, &mut out),
            None => collect_entries(std::slice::from_ref(item), &mut out),
        }
    }
    out
}

fn collect_entries(entries: &[redis::Value], out: &mut Vec<(String, String)>) {
    for entry in entries {
        let redis::Value::Array(parts) = entry else {
            continue;
        };
        if parts.len() < 2 {
            continue;
        }
        let Some(id) = value_as_string(&parts[0]) else {
            continue;
        };
        let redis::Value::Array(fields) = &parts[1] else {
            continue;
        };
        let mut index = 0;
        while index + 1 < fields.len() {
            if value_as_string(&fields[index]).as_deref() == Some("m")
                && let Some(payload) = value_as_string(&fields[index + 1])
            {
                out.push((id.clone(), payload));
            }
            index += 2;
        }
    }
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn check<T: Send + Sync>() {}
    check::<RedisStreamAdapter>();
}