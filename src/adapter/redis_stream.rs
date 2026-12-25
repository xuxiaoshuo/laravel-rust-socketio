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

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::extract::ws::Utf8Bytes;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::{
    AckResponses, Adapter, BroadcastFlags, RemoteSocket, RestoredSession, StoredSession,
    WirePacket, WirePacketRef, recovery_matches,
};

/// Precompiled script handles: `redis::Script` caches the SHA1 and sends `EVALSHA`,
/// falling back to `EVAL` only when Redis reports `NOSCRIPT` (for example after restart).
static HEARTBEAT_SCRIPT_HANDLE: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(HEARTBEAT_SCRIPT));
static CLAIM_SESSION_SCRIPT_HANDLE: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(CLAIM_SESSION_SCRIPT));
static ALIVE_NODES_SCRIPT_HANDLE: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(ALIVE_NODES_SCRIPT));
static REPLY_STREAM_SCRIPT_HANDLE: LazyLock<redis::Script> =
    LazyLock::new(|| redis::Script::new(REPLY_STREAM_SCRIPT));
use crate::arg::{Ack, Arg};
use crate::error::Error;
use crate::packet::{EncodedFrame, Packet, append_offset_to_frame, encode_event_frame};
use crate::server::ServerInner;
use crate::socket::EncodedPacket;
use crate::util::{FastHashMap, FastHashSet};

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

/// Compact metadata of a default broadcast (no `flags` field). Skipping serde_json for this
/// static string removes JSON parsing/serialization from the default broadcast hot path.
const DEFAULT_BROADCAST_METADATA: &str = "{}";

/// Default TTL refreshed on every write to a node's reply stream.
const DEFAULT_REPLY_STREAM_TTL: Duration = Duration::from_secs(60);

/// Options for [`RedisStreamAdapter`].
#[derive(Clone, Debug)]
pub struct RedisStreamOptions {
    /// Name of the Redis stream used to forward messages between nodes. When
    /// `stream_count > 1` the streams are named `{stream_name}-0`, `{stream_name}-1`, ...
    pub stream_name: String,
    /// Number of streams to shard namespaces over (default `1`). Each namespace is routed
    /// to one stream by a stable hash of its name, preserving per-namespace ordering while
    /// spreading writes and consumer connections across multiple Redis keys. Multiple
    /// streams only help when several namespaces are used.
    pub stream_count: usize,
    /// Approximate maximum number of entries kept in the stream (`XADD ... MAXLEN ~`).
    /// Recovery can only replay offsets that are still present in the stream.
    pub max_len: usize,
    /// Number of entries fetched per `XREAD` call.
    pub read_count: usize,
    /// How long one blocking `XREAD` waits before looping, in milliseconds.
    pub block_ms: usize,
    /// Declare that cluster payloads never contain binary attachments. When enabled,
    /// attachment fields are neither written nor parsed on the cluster hot path.
    pub only_plaintext: bool,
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
            stream_count: 1,
            max_len: 10_000,
            read_count: 100,
            block_ms: 2_000,
            only_plaintext: false,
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

/// Minimal metadata decoded on the pre-encoded broadcast hot path: only `flags` is needed
/// because routing fields and the frame come from the stream entry itself. Avoids building
/// a full `ClusterMessage` (uid/op/nsp/req/packet/... fields) for every remote broadcast.
#[derive(Deserialize)]
struct BroadcastMeta {
    #[serde(default)]
    flags: Option<BroadcastFlags>,
}

/// Decode broadcast routing flags from the compact metadata JSON. Missing `flags` means a
/// default broadcast (which targets every socket in the namespace), not an invalid entry.
fn decode_broadcast_flags(payload: &str) -> Result<BroadcastFlags, serde_json::Error> {
    if payload == DEFAULT_BROADCAST_METADATA {
        return Ok(BroadcastFlags::default());
    }
    serde_json::from_str::<BroadcastMeta>(payload).map(|meta| meta.flags.unwrap_or_default())
}

fn recovery_broadcast_flags(payload: &str) -> Option<BroadcastFlags> {
    decode_broadcast_flags(payload).ok()
}

/// Compare-and-delete a stale recovery session after its offset disappeared from the stream.
/// Errors are recorded and logged but never turn a rejected recovery into a request failure.
async fn cleanup_stale_session(
    inner: &Inner,
    conn: &mut ConnectionManager,
    key: &str,
    raw_session: &[u8],
    pid: &str,
    offset: &str,
) {
    let claimed: Result<i64, _> = CLAIM_SESSION_SCRIPT_HANDLE
        .key(key)
        .arg(raw_session)
        .invoke_async(&mut *conn)
        .await;
    if let Err(error) = claimed {
        inner.record_redis_error();
        tracing::debug!(%error, pid, "failed to clean up stale recovery session");
    }
    tracing::debug!(
        pid,
        offset,
        "session recovery rejected: offset no longer in the stream"
    );
}

/// Convert one accepted broadcast stream entry into the recovery representation. Pre-encoded
/// frames have the stream offset spliced in once here so cached pages can share the resulting
/// `EncodedPacket` across every recovering session.
fn prepare_recovery_entry(entry: StreamEntry) -> Option<CachedRecoveryEntry> {
    let Some(frame) = entry.frame else {
        // Backward compatibility: entries produced before broadcast frames were pre-encoded
        // carry the structured packet in `m`.
        let Ok(message) = serde_json::from_str::<ClusterMessage>(entry.payload.as_str()) else {
            return None;
        };
        let flags = message.flags.as_ref().cloned().unwrap_or_default();
        let packet = message
            .packet
            .and_then(|wire| wire.into_packet(entry.attachments))?;
        let encoded = EncodedPacket::encode(&packet, None, Some(&entry.id))?;
        return Some(CachedRecoveryEntry { flags, encoded });
    };
    // Hot path: parse only the broadcast flags, not the full ClusterMessage.
    let flags = recovery_broadcast_flags(entry.payload.as_str())?;
    let encoded_frame = frame.into_encoded(entry.attachments);
    let frame_with_offset = append_offset_to_frame(&encoded_frame, &entry.id);
    let encoded = EncodedPacket::with_offset_shared(frame_with_offset, Some(Arc::new(entry.id)));
    Some(CachedRecoveryEntry { flags, encoded })
}

fn build_recovery_page(
    raw: redis::Value,
    offset: &str,
    nsp: &str,
    parse_attachments: bool,
) -> XRangePage {
    let accept = |meta: &EntryMeta<'_>| meta.op == Some(OP_BROADCAST) && meta.nsp == Some(nsp);
    let batch = parse_batch_filtered_skip(raw, 1, &accept, parse_attachments);
    let cursor = batch
        .last_id
        .as_deref()
        .map(next_offset)
        .unwrap_or_else(|| next_offset(offset));
    let mut entries = Vec::with_capacity(batch.entries.len());
    let mut bytes = 0usize;
    for entry in batch.entries {
        if let Some(cached) = prepare_recovery_entry(entry) {
            bytes = bytes.saturating_add(cached.encoded.payload_bytes());
            entries.push(cached);
        }
    }
    XRangePage {
        created: Instant::now(),
        entries,
        cursor,
        raw_entries: batch.raw_entries,
        bytes,
    }
}

/// Fetch the cached first page's continuation for one recovery request: the session GET,
/// anchor existence probe and delta `XRANGE` from the cached cursor run in one pipeline, so
/// newly appended entries after the cached page are never missed.
async fn fetch_cached_recovery_page(
    inner: &Inner,
    key: &str,
    stream: &str,
    offset: &str,
    page_count: usize,
    cached: &XRangePage,
) -> Result<(Option<Vec<u8>>, bool, redis::Value), Error> {
    let mut range_conn = inner.range_manager.clone();
    let (raw_session, anchor, delta): (Option<Vec<u8>>, redis::Value, redis::Value) = redis::pipe()
        .cmd("GET")
        .arg(key)
        .cmd("XRANGE")
        .arg(stream)
        .arg(offset)
        .arg(offset)
        .arg("COUNT")
        .arg(1)
        .cmd("XRANGE")
        .arg(stream)
        .arg(&cached.cursor)
        .arg("+")
        .arg("COUNT")
        .arg(page_count)
        .query_async(&mut range_conn)
        .await
        .map_err(|error| {
            inner.record_redis_error();
            redis_error(error)
        })?;
    let anchor_ok = first_stream_entry_id(&anchor) == Some(offset);
    Ok((raw_session, anchor_ok, delta))
}

fn apply_cached_entries(
    entries: &[CachedRecoveryEntry],
    rooms: &[String],
    sid: &str,
    replay_limit: usize,
    missed: &mut Vec<EncodedPacket>,
    missed_bytes: &mut usize,
) -> bool {
    for entry in entries {
        if recovery_matches(rooms, sid, &entry.flags) {
            *missed_bytes = missed_bytes.saturating_add(entry.encoded.payload_bytes());
            if *missed_bytes > replay_limit {
                return false;
            }
            missed.push(entry.encoded.clone());
        }
    }
    true
}

fn apply_parsed_entries(
    entries: Vec<StreamEntry>,
    rooms: &[String],
    sid: &str,
    replay_limit: usize,
    missed: &mut Vec<EncodedPacket>,
    missed_bytes: &mut usize,
) -> bool {
    for entry in entries {
        let Some(cached) = prepare_recovery_entry(entry) else {
            continue;
        };
        if recovery_matches(rooms, sid, &cached.flags) {
            *missed_bytes = missed_bytes.saturating_add(cached.encoded.payload_bytes());
            if *missed_bytes > replay_limit {
                return false;
            }
            missed.push(cached.encoded);
        }
    }
    true
}

/// Borrowing counterpart of [`ClusterMessage`] for the broadcast hot path.
///
/// Routing fields (`op`, `uid`, `nsp`) and the pre-encoded frame already travel as raw
/// stream fields, so the JSON metadata only needs the flags (and only when non-default).
#[derive(Serialize)]
struct BroadcastWireRef<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    flags: Option<&'a BroadcastFlags>,
}

/// Stable FNV-1a hash used to route a namespace to a shard stream. Must stay identical
/// across nodes so every node consumes and publishes to the same stream for a namespace.
fn stream_index(nsp: &str, stream_count: usize) -> usize {
    if stream_count <= 1 {
        return 0;
    }
    let mut hash = 0x811c_9dc5u32;
    for byte in nsp.as_bytes() {
        hash ^= u32::from(*byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    (hash as usize) % stream_count
}

fn stream_names(base: &str, stream_count: usize) -> Vec<String> {
    let count = stream_count.max(1);
    if count == 1 {
        vec![base.to_owned()]
    } else {
        (0..count).map(|index| format!("{base}-{index}")).collect()
    }
}

#[derive(Clone, Serialize, Deserialize)]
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

/// One in-flight request/response operation. Replies are accepted once per expected node
/// and reply kind; duplicates are dropped before they can consume bounded queue capacity,
/// and the wait finishes only after every expected node has produced a valid reply.
struct PendingRequest {
    req: String,
    tx: mpsc::Sender<ReplyMessage>,
    expected_nodes: FastHashSet<String>,
    expected_kinds: Vec<&'static str>,
    answered: FastHashSet<String>,
}

impl PendingRequest {
    fn accept(&mut self, reply: &ReplyMessage) {
        if reply.req != self.req
            || !self.expected_nodes.contains(&reply.from)
            || !self.expected_kinds.iter().any(|kind| *kind == reply.kind)
        {
            return;
        }
        if !self.answered.insert(reply.from.clone()) {
            return;
        }
        let _ = self.tx.try_send(reply.clone());
    }
}

/// Removes a cluster request entry from the reply routing table when dropped, including
/// when the waiting future is cancelled by a caller timeout or `select!`.
struct PendingRequestGuard<'a> {
    inner: &'a Inner,
    req: &'a str,
    shard: usize,
}

impl Drop for PendingRequestGuard<'_> {
    fn drop(&mut self) {
        let removed = self
            .inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .remove(self.req)
            .is_some();
        if removed && let Some(server) = self.inner.server() {
            server.metrics.sub_pending_cluster_requests(self.shard);
        }
    }
}

/// Short-lived shared cache of parsed recovery first pages. Reconnect bursts usually target
/// the same stream offset from many sockets at once; keeping the parsed page briefly (and
/// coalescing in-flight fetches per key) avoids repeated `XRANGE` payload transfers and frame
/// decoding while each caller still reads and claims its own session independently.
const XRANGE_CACHE_TTL: Duration = Duration::from_millis(750);
const XRANGE_CACHE_MAX_ENTRIES: usize = 128;
const XRANGE_CACHE_MAX_BYTES: usize = 8 * 1024 * 1024;
/// Recovery cache locks are sharded so concurrent reconnects touching different pages do
/// not serialize on one global cache mutex. Per-shard limits keep the aggregate bounds at
/// `XRANGE_CACHE_MAX_ENTRIES` / `XRANGE_CACHE_MAX_BYTES`.
const XRANGE_CACHE_SHARD_COUNT: usize = 16;
const XRANGE_CACHE_SHARD_ENTRIES: usize = XRANGE_CACHE_MAX_ENTRIES / XRANGE_CACHE_SHARD_COUNT;
const XRANGE_CACHE_SHARD_BYTES: usize = XRANGE_CACHE_MAX_BYTES / XRANGE_CACHE_SHARD_COUNT;
const XRANGE_FETCH_LOCK_COUNT: usize = 64;

fn xrange_key_hash(stream: &str, nsp: &str, offset: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for part in [stream.as_bytes(), nsp.as_bytes(), offset.as_bytes()] {
        for byte in part {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        hash ^= 0x1e;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn xrange_fetch_shard(stream: &str, nsp: &str, offset: &str) -> usize {
    xrange_key_hash(stream, nsp, offset) as usize & (XRANGE_FETCH_LOCK_COUNT - 1)
}

#[derive(Clone, PartialEq, Eq)]
struct XRangeCacheKey {
    stream: String,
    nsp: String,
    offset: String,
}

impl XRangeCacheKey {
    fn new(stream: &str, nsp: &str, offset: &str) -> Self {
        Self {
            stream: stream.to_owned(),
            nsp: nsp.to_owned(),
            offset: offset.to_owned(),
        }
    }

    fn matches(&self, stream: &str, nsp: &str, offset: &str) -> bool {
        self.stream == stream && self.nsp == nsp && self.offset == offset
    }

    fn hash(&self) -> u64 {
        xrange_key_hash(&self.stream, &self.nsp, &self.offset)
    }
}

#[derive(Clone)]
struct CachedRecoveryEntry {
    flags: BroadcastFlags,
    encoded: EncodedPacket,
}

struct XRangePage {
    created: Instant,
    entries: Vec<CachedRecoveryEntry>,
    /// Cursor for fetching entries after the last raw entry of this page (or after the
    /// anchor when the page contains only the anchor).
    cursor: String,
    /// Number of raw stream entries after the skipped anchor in this page.
    raw_entries: usize,
    /// Approximate payload bytes held by cached frames, used to bound cache memory.
    bytes: usize,
}

struct XRangeCache {
    /// Buckets keyed by the 64-bit hash of `(stream, nsp, offset)`. Lookups compare the
    /// borrowed fields directly, so cache hits allocate nothing for the composite key.
    buckets: FastHashMap<u64, Vec<(XRangeCacheKey, Arc<XRangePage>)>>,
    len: usize,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl XRangeCache {
    #[cfg(test)]
    fn new() -> Self {
        Self::new_with_limits(XRANGE_CACHE_MAX_ENTRIES, XRANGE_CACHE_MAX_BYTES)
    }

    fn new_with_limits(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            buckets: FastHashMap::default(),
            len: 0,
            bytes: 0,
            max_entries,
            max_bytes,
        }
    }

    fn remove_expired(&mut self, now: Instant) {
        let mut removed_bytes = 0usize;
        let mut removed_count = 0usize;
        for bucket in self.buckets.values_mut() {
            bucket.retain(|(_, page)| {
                if now.saturating_duration_since(page.created) <= XRANGE_CACHE_TTL {
                    true
                } else {
                    removed_bytes = removed_bytes.saturating_add(page.bytes);
                    removed_count += 1;
                    false
                }
            });
        }
        self.buckets.retain(|_, bucket| !bucket.is_empty());
        self.len = self.len.saturating_sub(removed_count);
        self.bytes = self.bytes.saturating_sub(removed_bytes);
    }

    #[cfg(test)]
    fn get(&mut self, key: &XRangeCacheKey, now: Instant) -> Option<Arc<XRangePage>> {
        self.get_parts(&key.stream, &key.nsp, &key.offset, now)
    }

    #[cfg(test)]
    fn get_parts(
        &mut self,
        stream: &str,
        nsp: &str,
        offset: &str,
        now: Instant,
    ) -> Option<Arc<XRangePage>> {
        let hash = xrange_key_hash(stream, nsp, offset);
        self.get_parts_hashed(hash, stream, nsp, offset, now)
    }

    fn get_parts_hashed(
        &mut self,
        hash: u64,
        stream: &str,
        nsp: &str,
        offset: &str,
        now: Instant,
    ) -> Option<Arc<XRangePage>> {
        let (hit, expired) = match self.buckets.get(&hash) {
            Some(bucket) => match bucket
                .iter()
                .find(|(key, _)| key.matches(stream, nsp, offset))
            {
                Some((_, page))
                    if now.saturating_duration_since(page.created) <= XRANGE_CACHE_TTL =>
                {
                    (Some(Arc::clone(page)), false)
                }
                Some(_) => (None, true),
                None => (None, false),
            },
            None => (None, false),
        };
        if hit.is_some() {
            return hit;
        }
        if expired {
            let mut empty = false;
            if let Some(bucket) = self.buckets.get_mut(&hash) {
                if let Some(index) = bucket
                    .iter()
                    .position(|(key, _)| key.matches(stream, nsp, offset))
                {
                    let (_, page) = bucket.remove(index);
                    self.len = self.len.saturating_sub(1);
                    self.bytes = self.bytes.saturating_sub(page.bytes);
                }
                empty = bucket.is_empty();
            }
            if empty {
                self.buckets.remove(&hash);
            }
            return None;
        }
        if self.len >= self.max_entries {
            self.remove_expired(now);
        }
        None
    }

    fn remove_oldest(&mut self) -> bool {
        let mut oldest: Option<(u64, usize, Instant)> = None;
        for (hash, bucket) in &self.buckets {
            for (index, (_, page)) in bucket.iter().enumerate() {
                if oldest.is_none_or(|(_, _, created)| page.created < created) {
                    oldest = Some((*hash, index, page.created));
                }
            }
        }
        let Some((hash, index, _)) = oldest else {
            return false;
        };
        let mut empty = false;
        if let Some(bucket) = self.buckets.get_mut(&hash) {
            let (_, page) = bucket.remove(index);
            self.len = self.len.saturating_sub(1);
            self.bytes = self.bytes.saturating_sub(page.bytes);
            empty = bucket.is_empty();
        }
        if empty {
            self.buckets.remove(&hash);
        }
        true
    }

    #[cfg(test)]
    fn insert(&mut self, key: XRangeCacheKey, page: Arc<XRangePage>, now: Instant) {
        let hash = key.hash();
        self.insert_hashed(hash, key, page, now);
    }

    fn insert_hashed(
        &mut self,
        hash: u64,
        key: XRangeCacheKey,
        page: Arc<XRangePage>,
        now: Instant,
    ) {
        if page.bytes > self.max_bytes {
            return;
        }
        self.remove_expired(now);
        while self.len >= self.max_entries || self.bytes.saturating_add(page.bytes) > self.max_bytes
        {
            if !self.remove_oldest() {
                break;
            }
        }
        let page_bytes = page.bytes;
        let bucket = self.buckets.entry(hash).or_default();
        if let Some((_, existing)) = bucket
            .iter_mut()
            .find(|(existing, _)| existing.matches(&key.stream, &key.nsp, &key.offset))
        {
            let previous = std::mem::replace(existing, page);
            self.bytes = self.bytes.saturating_sub(previous.bytes);
        } else {
            bucket.push((key, page));
            self.len += 1;
        }
        self.bytes = self.bytes.saturating_add(page_bytes);
    }
}

struct Inner {
    node_id: String,
    nodes_key: String,
    reply_key: String,
    /// Actual stream keys (`[stream_name]` or `[stream_name-0, ...]` when sharded).
    streams: Vec<String>,
    redis: redis::Client,
    /// Shared connection manager for ordinary commands (XADD, GET/SET, EVAL, ZREM):
    /// 2 second response timeout.
    manager: ConnectionManager,
    /// Separate shared manager for XRANGE recovery scans with a 5 second timeout.
    range_manager: ConnectionManager,
    options: RedisStreamOptions,
    /// Expiry refreshed on every reply written to this node's reply stream.
    reply_stream_ttl: Duration,
    server: OnceLock<Weak<ServerInner>>,
    pending: Mutex<FastHashMap<String, PendingRequest>>,
    /// Round-robin shard index assigned to each pending cluster request gauge.
    pending_shard_counter: AtomicUsize,
    /// Short-window parsed first-page cache for connection state recovery bursts, split into
    /// independently locked shards.
    xrange_cache: Vec<Mutex<XRangeCache>>,
    /// Per-key-hash async locks coalescing simultaneous recovery page fetches.
    xrange_fetch_locks: Vec<tokio::sync::Mutex<()>>,
    handles: Mutex<Vec<JoinHandle<()>>>,
    closed: AtomicBool,
}

impl Inner {
    fn stream_for_nsp(&self, nsp: &str) -> &str {
        &self.streams[stream_index(nsp, self.streams.len())]
    }

    fn nodes_key(&self) -> &str {
        &self.nodes_key
    }

    fn reply_key_for(&self, node_id: &str) -> String {
        format!("{}:replies:{node_id}", self.options.stream_name)
    }

    fn session_key(&self, pid: &str) -> String {
        format!("{}{}", self.options.session_key_prefix, pid)
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.get().and_then(Weak::upgrade)
    }

    /// Count a failed Redis operation (or background connection attempt) on the bound server.
    fn record_redis_error(&self) {
        if let Some(server) = self.server() {
            crate::metrics::Metrics::inc(&server.metrics.redis_errors);
        }
    }

    fn xrange_cache_get_parts(
        &self,
        stream: &str,
        nsp: &str,
        offset: &str,
    ) -> Option<Arc<XRangePage>> {
        let hash = xrange_key_hash(stream, nsp, offset);
        let shard = hash as usize & (XRANGE_CACHE_SHARD_COUNT - 1);
        self.xrange_cache[shard]
            .lock()
            .expect("xrange cache mutex poisoned")
            .get_parts_hashed(hash, stream, nsp, offset, Instant::now())
    }

    fn xrange_cache_insert(&self, key: XRangeCacheKey, page: Arc<XRangePage>) {
        let hash = key.hash();
        let shard = hash as usize & (XRANGE_CACHE_SHARD_COUNT - 1);
        self.xrange_cache[shard]
            .lock()
            .expect("xrange cache mutex poisoned")
            .insert_hashed(hash, key, page, Instant::now());
    }

    /// Count a background loop recovering after one or more connection/operation failures.
    fn record_redis_reconnect(&self) {
        if let Some(server) = self.server() {
            crate::metrics::Metrics::inc(&server.metrics.redis_reconnects);
        }
    }

    /// `XADD` one cluster entry. Routing fields (`op`, `u`, `nsp`, `f`, attachments) come
    /// before the JSON metadata (`m`) so consumers can filter entries before converting or
    /// parsing the payload. Broadcast frames travel pre-encoded in the raw `f` field; `m`
    /// only carries small metadata (`op/uid/flags/...`) and binary attachments travel in
    /// `a0`, `a1`, ... as raw bytes instead of base64.
    async fn add_entry_raw<T: Serialize>(
        &self,
        uid: &str,
        op: &str,
        nsp: &str,
        message: &T,
        frame: Option<&EncodedFrame>,
        attachments: &[Bytes],
    ) -> Result<String, Error> {
        let payload =
            serde_json::to_string(message).map_err(|error| Error::Adapter(error.to_string()))?;
        self.add_entry_raw_json(uid, op, nsp, &payload, frame, attachments)
            .await
    }

    /// `XADD` one cluster entry with an already-serialized JSON metadata payload. Callers on
    /// the default broadcast path pass the static `"{}"` string without serializing or
    /// allocating metadata.
    async fn add_entry_raw_json(
        &self,
        uid: &str,
        op: &str,
        nsp: &str,
        payload: &str,
        frame: Option<&EncodedFrame>,
        attachments: &[Bytes],
    ) -> Result<String, Error> {
        let (text_frame, binary_frame, attachments) = match frame {
            Some(EncodedFrame::Text {
                frame,
                attachments: frame_attachments,
            }) => (Some(frame.as_str()), None, &frame_attachments[..]),
            Some(EncodedFrame::Binary(bytes)) => (None, Some(bytes.as_ref()), &[][..]),
            None => (None, None, attachments),
        };
        if self.options.only_plaintext && !attachments.is_empty() {
            return Err(Error::Adapter(
                "only_plaintext is enabled but the cluster message carries binary attachments"
                    .into(),
            ));
        }
        let mut conn = self.manager.clone();
        let mut cmd = redis::cmd("XADD");
        cmd.arg(self.stream_for_nsp(nsp))
            .arg("MAXLEN")
            .arg("~")
            .arg(self.options.max_len)
            .arg("*")
            .arg("op")
            .arg(op)
            .arg("u")
            .arg(uid);
        if !nsp.is_empty() {
            cmd.arg("nsp").arg(nsp);
        }
        if let Some(frame) = text_frame {
            cmd.arg("f").arg(frame);
        } else if let Some(bytes) = binary_frame {
            // MessagePack frames are arbitrary bytes and live in their own raw field (`fb`)
            // so text frames (`f`) stay valid UTF-8 for older consumers.
            cmd.arg("fb").arg(bytes);
        }
        if !self.options.only_plaintext {
            for (index, bytes) in attachments.iter().enumerate() {
                match index {
                    0 => {
                        cmd.arg("a0").arg(bytes.as_ref());
                    }
                    1 => {
                        cmd.arg("a1").arg(bytes.as_ref());
                    }
                    2 => {
                        cmd.arg("a2").arg(bytes.as_ref());
                    }
                    3 => {
                        cmd.arg("a3").arg(bytes.as_ref());
                    }
                    4 => {
                        cmd.arg("a4").arg(bytes.as_ref());
                    }
                    5 => {
                        cmd.arg("a5").arg(bytes.as_ref());
                    }
                    6 => {
                        cmd.arg("a6").arg(bytes.as_ref());
                    }
                    7 => {
                        cmd.arg("a7").arg(bytes.as_ref());
                    }
                    _ => {
                        cmd.arg(format!("a{index}")).arg(bytes.as_ref());
                    }
                }
            }
        }
        cmd.arg("m").arg(payload);
        let id: String = cmd.query_async(&mut conn).await.map_err(|error| {
            self.record_redis_error();
            redis_error(error)
        })?;
        if let Some(server) = self.server() {
            server.metrics.inc_cluster_published();
        }
        Ok(id)
    }

    async fn add_entry(
        &self,
        message: &ClusterMessage,
        attachments: &[Bytes],
    ) -> Result<String, Error> {
        self.add_entry_raw(
            &message.uid,
            &message.op,
            &message.nsp,
            message,
            None,
            attachments,
        )
        .await
    }

    async fn send_reply(&self, requester: &str, reply: &ReplyMessage) {
        let Ok(payload) = serde_json::to_string(reply) else {
            return;
        };
        let key = self.reply_key_for(requester);
        let mut conn = self.manager.clone();
        let result: Result<String, _> = if self.reply_stream_ttl.is_zero() {
            redis::cmd("XADD")
                .arg(&key)
                .arg("MAXLEN")
                .arg("~")
                .arg(1_000)
                .arg("*")
                .arg("m")
                .arg(&payload)
                .query_async(&mut conn)
                .await
        } else {
            let ttl_ms = self.reply_stream_ttl.as_millis().clamp(1, i64::MAX as u128) as i64;
            REPLY_STREAM_SCRIPT_HANDLE
                .key(&key)
                .arg(&payload)
                .arg(ttl_ms)
                .invoke_async::<String>(&mut conn)
                .await
        };
        if let Err(error) = result {
            self.record_redis_error();
            tracing::warn!(%error, "failed to publish cluster reply");
        }
    }

    /// Publish a request and wait until every expected node has produced one of the valid
    /// reply kinds or `timeout` elapsed. Replies are deduplicated by `(node, reply kind)`
    /// before entering the bounded per-request channel, so duplicate replies from one node
    /// can neither finish the wait early nor crowd out a missing node's reply.
    #[allow(clippy::too_many_arguments)]
    async fn request<T: Serialize>(
        &self,
        req: &str,
        uid: &str,
        op: &str,
        nsp: &str,
        message: &T,
        expected_nodes: &[String],
        reply_kinds: &[&'static str],
        timeout: Duration,
        attachments: &[Bytes],
    ) -> Result<Vec<ReplyMessage>, Error> {
        // Declared before any `.await`: dropping this future (outer timeout, aborted task,
        // early return) always removes the routing entry.
        let shard = self.pending_shard_counter.fetch_add(1, Ordering::Relaxed)
            & crate::metrics::PENDING_GAUGE_SHARD_MASK;
        let _guard = PendingRequestGuard {
            inner: self,
            req,
            shard,
        };
        let expected: FastHashSet<String> = expected_nodes.iter().cloned().collect();
        let expected_count = expected.len();
        // Replies for one request are bounded by the number of expected nodes; duplicates
        // are filtered before reaching this channel, so capacity can never be exceeded by
        // duplicate replies from a single node.
        let (tx, mut rx) = mpsc::channel(expected_count.max(1));
        let max_pending = self
            .server()
            .map(|server| server.max_pending_cluster_requests.max(1))
            .unwrap_or(crate::server::DEFAULT_MAX_PENDING_CLUSTER_REQUESTS);
        {
            let mut pending = self.pending.lock().expect("pending mutex poisoned");
            if pending.len() >= max_pending {
                return Err(Error::Adapter(format!(
                    "too many pending cluster requests (limit {max_pending})"
                )));
            }
            pending.insert(
                req.to_owned(),
                PendingRequest {
                    req: req.to_owned(),
                    tx,
                    expected_nodes: expected,
                    expected_kinds: reply_kinds.to_vec(),
                    answered: FastHashSet::default(),
                },
            );
        }
        if let Some(server) = self.server() {
            server.metrics.add_pending_cluster_requests(shard);
        }
        self.add_entry_raw(uid, op, nsp, message, None, attachments)
            .await?;
        let deadline = tokio::time::Instant::now() + timeout;
        let mut replies = Vec::with_capacity(expected_count);
        while replies.len() < expected_count {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(reply)) => replies.push(reply),
                _ => break,
            }
        }
        Ok(replies)
    }

    /// Node ids with a fresh heartbeat, always including this node.
    ///
    /// One `EVAL` round trip: `TIME`, cutoff computation and `ZRANGEBYSCORE` run atomically
    /// on the Redis server (scores were written with Redis time, so clocks never mismatch).
    async fn alive_nodes(&self) -> Result<Vec<String>, Error> {
        let mut conn = self.manager.clone();
        let ttl_ms = self.options.node_ttl.as_millis().max(1) as i64;
        let mut nodes: Vec<String> = ALIVE_NODES_SCRIPT_HANDLE
            .key(self.nodes_key())
            .arg(ttl_ms)
            .invoke_async(&mut conn)
            .await
            .map_err(|error| {
                self.record_redis_error();
                redis_error(error)
            })?;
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

/// `KEYS[1]` = session key, `ARGV[1]` = exact session payload read before the replay scan.
/// Deletes and returns 1 only if the stored value is unchanged, preserving single-use
/// recovery without consuming the session before the replay is validated.
const CLAIM_SESSION_SCRIPT: &str = r#"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"#;

/// `KEYS[1]` = reply stream, `ARGV[1]` = reply JSON, `ARGV[2]` = TTL in ms. Appends the
/// reply with the approximate cap and refreshes the stream expiry in one round trip, so an
/// orphaned reply stream from a crashed/deployed node expires automatically.
const REPLY_STREAM_SCRIPT: &str = r#"
local id = redis.call('XADD', KEYS[1], 'MAXLEN', '~', 1000, '*', 'm', ARGV[1])
redis.call('PEXPIRE', KEYS[1], ARGV[2])
return id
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
    /// Create the Redis Streams adapter.
    ///
    /// No network I/O happens here: the Redis connection is established lazily by the
    /// background heartbeat and stream consumers started when the adapter is bound to a
    /// server ([`Adapter::bind`]). If Redis is unreachable at startup, those loops keep
    /// retrying with capped exponential backoff and jitter while the server continues to
    /// accept local traffic; cluster operations return an error until Redis comes back.
    /// `Err` is only returned for an invalid URL or client configuration.
    pub async fn connect(redis_url: &str, options: RedisStreamOptions) -> Result<Arc<Self>, Error> {
        Self::connect_with_reply_stream_ttl(redis_url, options, DEFAULT_REPLY_STREAM_TTL).await
    }

    /// Create the Redis Streams adapter with a custom reply-stream TTL.
    ///
    /// Every reply written to `{stream}:replies:{node_id}` refreshes the stream's expiry
    /// with this TTL (default 60 s in [`RedisStreamAdapter::connect`]). Orphaned reply
    /// streams from crashed nodes are reclaimed by the TTL; [`Adapter::close`] deletes the
    /// stream eagerly. `Duration::ZERO` disables expiry.
    pub async fn connect_with_reply_stream_ttl(
        redis_url: &str,
        options: RedisStreamOptions,
        reply_stream_ttl: Duration,
    ) -> Result<Arc<Self>, Error> {
        let redis = redis::Client::open(redis_url).map_err(redis_error)?;
        let manager = ConnectionManager::new_lazy_with_config(redis.clone(), manager_config())
            .map_err(redis_error)?;
        let range_manager =
            ConnectionManager::new_lazy_with_config(redis.clone(), range_manager_config())
                .map_err(redis_error)?;
        let node_id = crate::util::random_id(12);
        let nodes_key = format!("{}:nodes", options.stream_name);
        let reply_key = format!("{}:replies:{node_id}", options.stream_name);
        let streams = stream_names(&options.stream_name, options.stream_count);
        let inner = Arc::new(Inner {
            node_id,
            nodes_key,
            reply_key,
            streams,
            redis,
            manager,
            range_manager,
            options,
            reply_stream_ttl,
            server: OnceLock::new(),
            pending: Mutex::new(FastHashMap::default()),
            pending_shard_counter: AtomicUsize::new(0),
            xrange_cache: (0..XRANGE_CACHE_SHARD_COUNT)
                .map(|_| {
                    Mutex::new(XRangeCache::new_with_limits(
                        XRANGE_CACHE_SHARD_ENTRIES,
                        XRANGE_CACHE_SHARD_BYTES,
                    ))
                })
                .collect(),
            xrange_fetch_locks: (0..XRANGE_FETCH_LOCK_COUNT)
                .map(|_| tokio::sync::Mutex::new(()))
                .collect(),
            handles: Mutex::new(Vec::new()),
            closed: AtomicBool::new(false),
        });
        Ok(Arc::new(Self { inner }))
    }

    fn local(&self) -> Option<Arc<ServerInner>> {
        self.inner.server()
    }

    /// Publish an already encoded EVENT frame to the stream and deliver it locally.
    ///
    /// The frame travels in the raw stream field `f`; remote consumers hand it straight to
    /// their local fan-out without parsing JSON or rebuilding a `Packet`. When connection
    /// state recovery is enabled, the stream id is spliced into the frame before delivery
    /// (locally and on consumers) so every node stamps the same recovery offset.
    async fn publish_broadcast(
        &self,
        nsp: &str,
        frame: EncodedFrame,
        flags: &BroadcastFlags,
    ) -> Result<(), Error> {
        let server = self.local();
        let recovery = server
            .as_ref()
            .is_some_and(|server| server.opts.connection_state_recovery.is_some());
        // Local-first fast path without recovery: fan out locally before awaiting XADD so
        // local clients do not pay the Redis round-trip and local writer work overlaps it.
        // The stream id is only needed as a recovery offset, so with recovery disabled the
        // encoded frame can be sent to Redis as-is after local delivery.
        if !recovery && let Some(server) = server.as_ref() {
            let encoded = EncodedPacket::new(frame);
            server.local_broadcast_encoded(nsp, &encoded, flags);
            self.add_broadcast_entry(nsp, flags, Some(&encoded.frame))
                .await?;
            return Ok(());
        }
        let id = self.add_broadcast_entry(nsp, flags, Some(&frame)).await?;
        // When recovery is enabled the stream id is spliced into the frame before delivery
        // (locally and on consumers) so every node stamps the same recovery offset.
        if recovery && let Some(server) = server {
            let frame = append_offset_to_frame(&frame, &id);
            let encoded = EncodedPacket::with_offset_shared(frame, Some(Arc::new(id)));
            server.local_broadcast_encoded(nsp, &encoded, flags);
        }
        Ok(())
    }

    /// Append one raw broadcast entry to the cluster stream and return its stream id.
    async fn add_broadcast_entry(
        &self,
        nsp: &str,
        flags: &BroadcastFlags,
        frame: Option<&EncodedFrame>,
    ) -> Result<String, Error> {
        let node_id = self.inner.node_id.as_str();
        // Raw stream fields already carry uid/op/nsp/frame; default broadcasts write the
        // static `"{}"` metadata without touching serde_json.
        if flags.is_default() {
            self.inner
                .add_entry_raw_json(
                    node_id,
                    OP_BROADCAST,
                    nsp,
                    DEFAULT_BROADCAST_METADATA,
                    frame,
                    &[],
                )
                .await
        } else {
            let message = BroadcastWireRef { flags: Some(flags) };
            self.inner
                .add_entry_raw(node_id, OP_BROADCAST, nsp, &message, frame, &[])
                .await
        }
    }

    async fn broadcast_shared_inner(
        &self,
        nsp: &str,
        packet: Packet,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        if flags.local {
            if let Some(server) = self.local() {
                // Local broadcasts never enter the cluster stream and have no replayable
                // history: deliver without replacing the client's last valid cluster cursor.
                // String-trailing events get that cursor appended as a trailing argument.
                server.local_broadcast_packet(nsp, &packet, &flags);
            }
            return Ok(());
        }
        let frame = packet.encode_frame_with(None, None)?;
        self.publish_broadcast(nsp, frame, &flags).await
    }

    async fn broadcast_event_shared_inner(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        if flags.local {
            let Some(server) = self.local() else {
                return Ok(());
            };
            // Keep the client's last valid cluster recovery offset: local events are not
            // stored in Redis, so appending a fake offset would make recovery impossible.
            return server.local_broadcast_event(nsp, event, args, &flags, None);
        }
        let frame = encode_event_frame(nsp, event, args, None, None)?;
        self.publish_broadcast(nsp, frame, &flags).await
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
        // Cluster log consumers: one independent blocking reader per shard stream so a
        // busy namespace never stalls another shard. With the default `stream_count = 1`
        // this is exactly one consumer, as before.
        for (shard, stream) in self.inner.streams.iter().enumerate() {
            handles.push(tokio::spawn(consume_stream(
                Arc::clone(&self.inner),
                stream.clone(),
                shard,
            )));
        }
        // Replies addressed to this node.
        handles.push(tokio::spawn(consume_replies(Arc::clone(&self.inner))));
    }

    async fn broadcast(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        self.broadcast_shared_inner(nsp, packet, Arc::new(flags))
            .await
    }

    async fn broadcast_shared(
        &self,
        nsp: &str,
        packet: Packet,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast_shared_inner(nsp, packet, flags).await
    }

    async fn broadcast_event(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        self.broadcast_event_shared_inner(nsp, event, args, Arc::new(flags))
            .await
    }

    async fn broadcast_event_shared(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast_event_shared_inner(nsp, event, args, flags)
            .await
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
                &nodes,
                &[REPLY_ACK],
                timeout + Duration::from_secs(2),
                &packet.attachments,
            )
            .await?;
        let mut combined = AckResponses::default();
        let mut answered = FastHashSet::default();
        for reply in replies {
            if reply.kind == REPLY_ACK
                && let Some(ack) = reply.ack
            {
                answered.insert(reply.from);
                combined.merge(ack);
            }
        }
        let mut missing: Vec<String> = nodes
            .into_iter()
            .filter(|node| !answered.contains(node))
            .collect();
        if missing.is_empty() {
            combined.into_result()
        } else {
            combined.timed_out.append(&mut missing);
            combined.into_result()
        }
    }

    async fn fetch_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
    ) -> Result<Vec<RemoteSocket>, Error> {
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
                &nodes,
                &[REPLY_FETCH],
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

    async fn sockets_join(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error> {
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

    async fn sockets_leave(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error> {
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

    async fn disconnect_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        close: bool,
    ) -> Result<(), Error> {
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
                &nodes,
                &[REPLY_SERVER_ACK, REPLY_SERVER_TIMEOUT],
                timeout + Duration::from_secs(2),
                &[],
            )
            .await?;
        let mut responses = Vec::new();
        let mut answered = FastHashSet::default();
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
            if let Some(server) = self.local() {
                crate::metrics::Metrics::inc(&server.metrics.ack_timeouts);
            }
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
        let payload =
            serde_json::to_vec(&session).map_err(|error| Error::Adapter(error.to_string()))?;
        let mut conn = self.inner.manager.clone();
        let _: String = redis::cmd("SET")
            .arg(self.inner.session_key(pid))
            .arg(payload)
            .arg("PX")
            .arg(ttl_ms)
            .query_async(&mut conn)
            .await
            .map_err(|error| {
                self.inner.record_redis_error();
                redis_error(error)
            })?;
        Ok(())
    }

    async fn restore_session(
        &self,
        pid: &str,
        offset: &str,
        nsp: &str,
    ) -> Result<Option<RestoredSession>, Error> {
        let Some(server) = self.local() else {
            return Ok(None);
        };
        let key = self.inner.session_key(pid);
        let stream = self.inner.stream_for_nsp(nsp);
        let page_count = self.inner.options.read_count.clamp(500, 2_000);
        let parse_attachments = !self.inner.options.only_plaintext;

        let mut cached_page = self.inner.xrange_cache_get_parts(stream, nsp, offset);
        let raw_session: Option<Vec<u8>>;
        let anchor_ok: bool;
        let mut prefetched_delta: Option<redis::Value> = None;
        match cached_page.take() {
            Some(page) => {
                let (fetched_session, cache_anchor_ok, delta) = fetch_cached_recovery_page(
                    &self.inner,
                    &key,
                    stream,
                    offset,
                    page_count,
                    &page,
                )
                .await?;
                anchor_ok = cache_anchor_ok;
                raw_session = fetched_session;
                prefetched_delta = Some(delta);
                cached_page = Some(page);
            }
            None => {
                // Coalesce simultaneous reconnect bursts that miss the same first page: one
                // leader queries Redis and publishes the parsed page; waiters re-check the cache.
                let shard = xrange_fetch_shard(stream, nsp, offset);
                let fetch_guard = self.inner.xrange_fetch_locks[shard].lock().await;
                if let Some(page) = self.inner.xrange_cache_get_parts(stream, nsp, offset) {
                    drop(fetch_guard);
                    let (fetched_session, cache_anchor_ok, delta) = fetch_cached_recovery_page(
                        &self.inner,
                        &key,
                        stream,
                        offset,
                        page_count,
                        &page,
                    )
                    .await?;
                    anchor_ok = cache_anchor_ok;
                    raw_session = fetched_session;
                    prefetched_delta = Some(delta);
                    cached_page = Some(page);
                } else {
                    let mut range_conn = self.inner.range_manager.clone();
                    let (fresh_session, first_page): (Option<Vec<u8>>, redis::Value) =
                        redis::pipe()
                            .cmd("GET")
                            .arg(&key)
                            .cmd("XRANGE")
                            .arg(stream)
                            .arg(offset)
                            .arg("+")
                            .arg("COUNT")
                            .arg(page_count + 1)
                            .query_async(&mut range_conn)
                            .await
                            .map_err(|error| {
                                self.inner.record_redis_error();
                                redis_error(error)
                            })?;
                    anchor_ok = first_stream_entry_id(&first_page) == Some(offset);
                    if anchor_ok {
                        let page = Arc::new(build_recovery_page(
                            first_page,
                            offset,
                            nsp,
                            parse_attachments,
                        ));
                        self.inner.xrange_cache_insert(
                            XRangeCacheKey::new(stream, nsp, offset),
                            Arc::clone(&page),
                        );
                        cached_page = Some(page);
                    }
                    drop(fetch_guard);
                    raw_session = fresh_session;
                }
            }
        }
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
        let mut conn = self.inner.manager.clone();
        if !anchor_ok {
            // The offset is genuinely gone (trimmed/expired): clean up the stale session with
            // the same compare-and-delete claim so a concurrent update/restore cannot be
            // deleted out from under another reconnect.
            cleanup_stale_session(&self.inner, &mut conn, &key, &raw_session, pid, offset).await;
            return Ok(None);
        }
        let page = cached_page.expect("anchor-valid recovery page is available");

        let replay_limit = server.max_recovery_replay_bytes.max(1);
        // Derive the page scan bound from the configured stream retention instead of a fixed
        // 200-round / read_count-sized limit: MAXLEN ~ trimming keeps whole listpack nodes,
        // so allow generous headroom beyond `max_len`.
        let max_entries = self.inner.options.max_len.max(1).saturating_add(256);
        let max_rounds = max_entries.div_ceil(page_count).saturating_add(2).max(2);
        let mut missed = Vec::new();
        let mut missed_bytes = 0usize;
        if !apply_cached_entries(
            &page.entries,
            &session.rooms,
            &session.sid,
            replay_limit,
            &mut missed,
            &mut missed_bytes,
        ) {
            tracing::debug!(
                pid,
                "session recovery rejected: missed replay exceeds byte budget"
            );
            return Ok(None);
        }
        let accept = |meta: &EntryMeta<'_>| meta.op == Some(OP_BROADCAST) && meta.nsp == Some(nsp);
        let mut complete = prefetched_delta.is_none() && page.raw_entries < page_count;
        let mut cursor = page.cursor.clone();
        let mut pending_value = prefetched_delta.take();
        let mut range_conn = self.inner.range_manager.clone();
        for _ in 0..max_rounds {
            if complete {
                break;
            }
            let value = match pending_value.take() {
                Some(value) => value,
                None => {
                    let value: redis::Value = redis::cmd("XRANGE")
                        .arg(stream)
                        .arg(&cursor)
                        .arg("+")
                        .arg("COUNT")
                        .arg(page_count)
                        .query_async(&mut range_conn)
                        .await
                        .map_err(|error| {
                            self.inner.record_redis_error();
                            redis_error(error)
                        })?;
                    value
                }
            };
            let batch = parse_batch_filtered(value, &accept, parse_attachments);
            let Some(raw_last_id) = batch.last_id else {
                complete = true;
                break;
            };
            let raw_entries = batch.raw_entries;
            cursor = next_offset(&raw_last_id);
            if !apply_parsed_entries(
                batch.entries,
                &session.rooms,
                &session.sid,
                replay_limit,
                &mut missed,
                &mut missed_bytes,
            ) {
                tracing::debug!(
                    pid,
                    "session recovery rejected: missed replay exceeds byte budget"
                );
                return Ok(None);
            }
            if raw_entries < page_count {
                complete = true;
                break;
            }
        }
        if !complete {
            // The scan hit the retention-derived round limit: confirm there is no further
            // entry before reporting a successful recovery (never return a truncated replay).
            let extra: redis::Value = redis::cmd("XRANGE")
                .arg(stream)
                .arg(&cursor)
                .arg("+")
                .arg("COUNT")
                .arg(1)
                .query_async(&mut range_conn)
                .await
                .map_err(|error| {
                    self.inner.record_redis_error();
                    redis_error(error)
                })?;
            complete = empty_stream_reply(&extra);
        }
        if !complete {
            tracing::debug!(
                pid,
                "session recovery rejected: missed history exceeds replay scan limit"
            );
            return Ok(None);
        }

        // Claim the session (single use) only after the full replay was validated.
        let claimed: i64 = CLAIM_SESSION_SCRIPT_HANDLE
            .key(&key)
            .arg(&raw_session)
            .invoke_async(&mut conn)
            .await
            .map_err(|error| {
                self.inner.record_redis_error();
                redis_error(error)
            })?;
        if claimed == 0 {
            tracing::debug!(pid, "session recovery rejected: session already consumed");
            return Ok(None);
        }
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
        self.inner
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .clear();
        // Never let shutdown hang on a dead Redis: ConnectionManager retries internally for
        // several seconds, so cap the best-effort reply-stream DEL + node ZREM at one second.
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            let mut conn = self.inner.manager.clone();
            let _: Result<i64, _> = redis::cmd("DEL")
                .arg(&self.inner.reply_key)
                .query_async(&mut conn)
                .await;
            let _: Result<i64, _> = redis::cmd("ZREM")
                .arg(self.inner.nodes_key())
                .arg(&self.inner.node_id)
                .query_async(&mut conn)
                .await;
        })
        .await;
    }
}

async fn heartbeat(inner: Arc<Inner>) {
    let ttl_ms = inner.options.node_ttl.as_millis() as i64;
    let mut consecutive_failures = 0u32;
    loop {
        if inner.closed.load(Ordering::Acquire) {
            break;
        }
        match heartbeat_once(&inner, ttl_ms).await {
            Ok(()) => {
                if consecutive_failures > 0 {
                    consecutive_failures = 0;
                    inner.record_redis_reconnect();
                    tracing::info!("redis heartbeat recovered");
                }
                tokio::time::sleep(inner.options.heartbeat_interval).await;
            }
            Err(error) => {
                inner.record_redis_error();
                // Retry with short capped backoff instead of waiting a full heartbeat interval:
                // when Redis is still starting (or comes back after an outage), the node must
                // register itself promptly rather than stay invisible for seconds.
                let delay = retry_delay(consecutive_failures).min(inner.options.heartbeat_interval);
                tracing::debug!(%error, delay_ms = delay.as_millis() as u64, "redis heartbeat failed; retrying");
                consecutive_failures = consecutive_failures.saturating_add(1);
                tokio::time::sleep(delay).await;
            }
        }
    }
}

async fn heartbeat_once(inner: &Inner, ttl_ms: i64) -> Result<(), Error> {
    let mut conn = inner.manager.clone();
    let _: i64 = HEARTBEAT_SCRIPT_HANDLE
        .key(inner.nodes_key())
        .arg(&inner.node_id)
        .arg(ttl_ms)
        .invoke_async(&mut conn)
        .await
        .map_err(redis_error)?;
    Ok(())
}

/// Ordinary Redis commands (XADD, GET/SET, heartbeat EVAL, ZREM) fail fast instead of
/// hanging a caller forever; the connection manager has no internal retries so background
/// loops own retry/backoff and metrics. Recovery XRANGE scans use a separate 5 second
/// manager, and blocking XREAD consumers get `block_ms + 5s` (see `blocking_manager_config`).
const REDIS_COMMAND_TIMEOUT: Duration = Duration::from_secs(2);
const REDIS_RANGE_TIMEOUT: Duration = Duration::from_secs(5);
const REDIS_BLOCK_TIMEOUT_SLACK: Duration = Duration::from_secs(5);

fn manager_config_with_timeout(response_timeout: Duration) -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_response_timeout(Some(response_timeout))
        .set_connection_timeout(Some(Duration::from_secs(5)))
        .set_number_of_retries(0)
}

fn manager_config() -> ConnectionManagerConfig {
    manager_config_with_timeout(REDIS_COMMAND_TIMEOUT)
}

fn range_manager_config() -> ConnectionManagerConfig {
    manager_config_with_timeout(REDIS_RANGE_TIMEOUT)
}

fn blocking_manager_config(block_ms: usize) -> ConnectionManagerConfig {
    manager_config_with_timeout(
        Duration::from_millis(block_ms.max(1) as u64).saturating_add(REDIS_BLOCK_TIMEOUT_SLACK),
    )
}

const REDIS_RETRY_INITIAL_MS: u64 = 100;
const REDIS_RETRY_MAX_MS: u64 = 5_000;

/// Capped exponential backoff with light jitter for background Redis (re)connections.
fn retry_delay(attempt: u32) -> Duration {
    let base = REDIS_RETRY_INITIAL_MS
        .saturating_mul(1u64 << attempt.min(6))
        .min(REDIS_RETRY_MAX_MS);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    let jitter = nanos % (base / 4 + 1);
    Duration::from_millis(base + jitter)
}

/// Connect a background consumer, retrying until Redis is reachable or the adapter closes.
async fn connect_manager_with_retry(
    inner: &Arc<Inner>,
    role: &'static str,
) -> Option<ConnectionManager> {
    let mut attempt = 0u32;
    loop {
        if inner.closed.load(Ordering::Acquire) {
            return None;
        }
        match ConnectionManager::new_with_config(
            inner.redis.clone(),
            blocking_manager_config(inner.options.block_ms),
        )
        .await
        {
            Ok(connection) => {
                if attempt > 0 {
                    inner.record_redis_reconnect();
                    tracing::info!(role, attempts = attempt + 1, "redis consumer reconnected");
                }
                return Some(connection);
            }
            Err(error) => {
                inner.record_redis_error();
                let delay = retry_delay(attempt);
                tracing::warn!(
                    %error,
                    role,
                    attempt = attempt + 1,
                    delay_ms = delay.as_millis() as u64,
                    "redis consumer could not connect; retrying"
                );
                tokio::time::sleep(delay).await;
                attempt = attempt.saturating_add(1);
            }
        }
    }
}

/// Parsed batch handed from a stream reader task to its ordered dispatch worker.
struct ConsumedBatch {
    entries: Vec<StreamEntry>,
    /// Consumer lag sampled when the batch arrived from Redis.
    lag: u64,
}

/// Number of parsed batches buffered between the XREAD reader and its dispatch worker.
/// Two queued batches (plus the one being dispatched and one being parsed) let the reader
/// keep XREAD in flight while a large local fan-out runs, without unbounded memory growth.
const STREAM_PREFETCH_BATCHES: usize = 2;

async fn consume_stream(inner: Arc<Inner>, stream: String, shard: usize) {
    let Some(mut connection) = connect_manager_with_retry(&inner, "stream").await else {
        return;
    };
    // Ordered prefetch handoff: this task owns XREAD + parsing and the stream cursor, while
    // one FIFO worker performs local fan-out in exactly the batch order received. The
    // bounded channel applies backpressure when dispatch falls behind.
    let (batch_tx, mut batch_rx) = mpsc::channel::<ConsumedBatch>(STREAM_PREFETCH_BATCHES);
    let worker_inner = Arc::clone(&inner);
    let worker = tokio::spawn(async move {
        while let Some(batch) = batch_rx.recv().await {
            if worker_inner.closed.load(Ordering::Acquire) {
                break;
            }
            let ConsumedBatch { entries, lag } = batch;
            let server = worker_inner.server();
            let recovery = server
                .as_ref()
                .is_some_and(|server| server.opts.connection_state_recovery.is_some());
            if let Some(server) = &server {
                server.metrics.inc_cluster_received(entries.len() as u64);
                server.metrics.set_redis_stream_lag(shard, lag);
            }
            for mut entry in entries {
                let id = std::mem::take(&mut entry.id);
                if recovery {
                    // Recovery-offset stamping shares one `Arc<String>` across the encoded
                    // packet and history; non-recovery broadcasts only need the id for the
                    // warning log and skip this allocation entirely.
                    let entry_id = Arc::new(id);
                    if let Err(error) = handle_stream_entry(&worker_inner, Some(&entry_id), entry) {
                        tracing::warn!(%error, entry = %entry_id, "failed to handle cluster message");
                    }
                } else if let Err(error) = handle_stream_entry(&worker_inner, None, entry) {
                    tracing::warn!(%error, entry = %id, "failed to handle cluster message");
                }
            }
        }
    });

    let mut last_id = "$".to_owned();
    let mut recovering = false;
    while !inner.closed.load(Ordering::Acquire) {
        let result: Result<redis::Value, redis::RedisError> = redis::cmd("XREAD")
            .arg("COUNT")
            .arg(inner.options.read_count.max(1))
            .arg("BLOCK")
            .arg(inner.options.block_ms)
            .arg("STREAMS")
            .arg(&stream)
            .arg(&last_id)
            .query_async(&mut connection)
            .await;
        match result {
            Ok(value) => {
                if recovering {
                    recovering = false;
                    inner.record_redis_reconnect();
                    tracing::info!(%stream, "redis stream consumer recovered");
                }
                // Filter routing fields before materializing payloads/attachments/JSON:
                // own broadcasts and unknown ops are discarded right here, while the raw
                // batch cursor is still returned so filtered entries cannot stall XREAD.
                let batch = parse_batch_filtered(
                    value,
                    &|meta: &EntryMeta<'_>| stream_accepts(meta, &inner.node_id),
                    !inner.options.only_plaintext,
                );
                // Consumer lag = age of the newest raw stream id in this batch. An empty
                // blocking read means this shard's consumer is caught up; store 0.
                // Lags are tracked per shard and aggregated as the maximum on read.
                let lag = batch
                    .last_id
                    .as_deref()
                    .and_then(stream_id_millis)
                    .map(|timestamp| now_millis().saturating_sub(timestamp))
                    .unwrap_or(0);
                // Always advance past every raw entry in the reply (including entries this
                // node filtered out as its own messages or unknown ops) before handing the
                // parsed batch to the dispatcher.
                if let Some(raw_last_id) = batch.last_id {
                    last_id = raw_last_id;
                }
                let message = ConsumedBatch {
                    entries: batch.entries,
                    lag,
                };
                if batch_tx.send(message).await.is_err() {
                    break;
                }
            }
            Err(error) => {
                recovering = true;
                inner.record_redis_error();
                tracing::warn!(%error, %stream, "redis XREAD failed; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
    drop(batch_tx);
    // Once the adapter is closed the worker exits between batches; awaiting it here keeps
    // the parent task alive only until the in-flight synchronous fan-out returns.
    let _ = worker.await;
}

fn handle_stream_entry(
    inner: &Arc<Inner>,
    entry_id: Option<&Arc<String>>,
    entry: StreamEntry,
) -> Result<(), Error> {
    // Cheap routing-field filters before paying for JSON deserialization: drop our own
    // broadcasts (already delivered locally right after `XADD`) and unknown operations.
    let op_field = entry.op_str();
    let uid_field = entry.uid_str();
    if op_field == Some(OP_BROADCAST) && uid_field == Some(inner.node_id.as_str()) {
        return Ok(());
    }
    if let Some(op) = op_field
        && !matches!(
            op,
            OP_BROADCAST
                | OP_BROADCAST_ACK
                | OP_FETCH
                | OP_JOIN
                | OP_LEAVE
                | OP_DISCONNECT
                | OP_SERVER_EMIT
                | OP_SERVER_EMIT_ACK
        )
    {
        tracing::debug!(op, "ignoring unknown cluster op");
        return Ok(());
    }
    let Some(server) = inner.server() else {
        return Ok(());
    };
    // Hot path: remote broadcast with the pre-encoded frame in `f`. Only `flags` is decoded
    // from `m` (no full `ClusterMessage`/`Packet`/arguments reconstruction); routing fields
    // come from the stream entry itself.
    if op_field == Some(OP_BROADCAST) && entry.frame.is_some() {
        let StreamEntry {
            payload,
            nsp: nsp_raw,
            frame,
            attachments,
            ..
        } = entry;
        let Some(nsp) = nsp_raw.as_ref().and_then(value_as_str) else {
            return Ok(());
        };
        let flags = decode_broadcast_flags(payload.as_str())
            .map_err(|error| Error::Adapter(format!("invalid cluster message: {error}")))?;
        let frame = frame.expect("checked above").into_encoded(attachments);
        let offset = entry_id
            .filter(|_| server.opts.connection_state_recovery.is_some())
            .cloned();
        let (frame, recovery_offset) = match offset {
            Some(offset) => (
                append_offset_to_frame(&frame, offset.as_str()),
                Some(offset),
            ),
            None => (frame, None),
        };
        let encoded = EncodedPacket::with_offset_shared(frame, recovery_offset);
        server.local_broadcast_encoded(nsp, &encoded, &flags);
        return Ok(());
    }
    let StreamEntry {
        payload,
        frame: pre_frame,
        attachments,
        ..
    } = entry;
    let message: ClusterMessage = serde_json::from_str(payload.as_str())
        .map_err(|error| Error::Adapter(format!("invalid cluster message: {error}")))?;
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
            // Fallback for entries produced before the `u` stream field existed (they may
            // still reach here if the routing filter could not see their op field).
            if uid == inner.node_id {
                return Ok(());
            }
            let offset = entry_id
                .filter(|_| server.opts.connection_state_recovery.is_some())
                .cloned();
            if let Some(frame) = pre_frame {
                // Rare path: an entry without the `op` stream field but with a pre-encoded
                // frame; still avoids Packet reconstruction.
                let frame = frame.into_encoded(attachments);
                let (frame, recovery_offset) = match offset {
                    Some(offset) => (
                        append_offset_to_frame(&frame, offset.as_str()),
                        Some(offset),
                    ),
                    None => (frame, None),
                };
                let encoded = EncodedPacket::with_offset_shared(frame, recovery_offset);
                server.local_broadcast_encoded(&nsp, &encoded, &flags);
            } else {
                let Some(packet) = packet.and_then(|wire| wire.into_packet(attachments)) else {
                    return Ok(());
                };
                server.local_broadcast(
                    &nsp,
                    &packet,
                    &flags,
                    offset.as_deref().map(String::as_str),
                );
            }
        }
        OP_BROADCAST_ACK => {
            // Waiting for client acknowledgements can take up to `timeout_ms`: run it off the
            // stream consumer so later entries (broadcasts, joins, ...) are not blocked.
            let Some(req) = req else {
                return Ok(());
            };
            let Some(packet) = packet.and_then(|wire| wire.into_packet(attachments)) else {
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
                let ack = server
                    .local_broadcast_with_ack(&nsp, &packet, &flags, timeout)
                    .await;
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
    let Some(mut connection) = connect_manager_with_retry(&inner, "replies").await else {
        return;
    };
    let key = &inner.reply_key;
    // Replaying old replies is harmless: replies whose request is no longer pending are
    // dropped, and the stream is trimmed.
    let mut last_id = "0-0".to_owned();
    let mut recovering = false;
    while !inner.closed.load(Ordering::Acquire) {
        let result: Result<redis::Value, redis::RedisError> = redis::cmd("XREAD")
            .arg("COUNT")
            .arg(100)
            .arg("BLOCK")
            .arg(inner.options.block_ms)
            .arg("STREAMS")
            .arg(key)
            .arg(&last_id)
            .query_async(&mut connection)
            .await;
        match result {
            Ok(value) => {
                if recovering {
                    recovering = false;
                    inner.record_redis_reconnect();
                    tracing::info!(%key, "redis reply consumer recovered");
                }
                for entry in parse_entries(value) {
                    last_id = entry.id;
                    let Ok(reply) = serde_json::from_str::<ReplyMessage>(entry.payload.as_str())
                    else {
                        continue;
                    };
                    let mut pending = inner.pending.lock().expect("pending mutex poisoned");
                    if let Some(request) = pending.get_mut(&reply.req) {
                        // Deduplicate by expected node and reply kind at ingest: duplicates
                        // never consume the bounded per-request channel, and the wait ends
                        // only when every expected node has replied.
                        request.accept(&reply);
                    }
                }
            }
            Err(error) => {
                recovering = true;
                inner.record_redis_error();
                tracing::warn!(%error, "redis reply XREAD failed; retrying");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

fn redis_error(error: redis::RedisError) -> Error {
    Error::Adapter(format!("redis: {error}"))
}

/// Timestamp (milliseconds) encoded in the `<ms>-<seq>` prefix of a Redis stream id.
fn stream_id_millis(id: &str) -> Option<u64> {
    id.split_once('-')?.0.parse().ok()
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(u64::MAX as u128) as u64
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
///
/// `op`/`uid`/`nsp` stay as raw `redis::Value`s so accepted entries do not pay for UTF-8
/// `String` allocations just to inspect routing fields; use the `*_str()` accessors.
/// Pre-encoded Socket.IO frame carried by a broadcast stream entry: default parser frames
/// live in `f` (UTF-8 text), MessagePack frames live in `fb` (raw bytes).
enum WireFrame {
    Text(Utf8Bytes),
    Binary(Bytes),
}

impl WireFrame {
    fn into_encoded(self, attachments: Vec<Bytes>) -> EncodedFrame {
        match self {
            WireFrame::Text(text) => EncodedFrame::text(text, attachments),
            WireFrame::Binary(bytes) => EncodedFrame::binary(bytes),
        }
    }
}

/// Entry metadata payload. Default broadcast metadata (`"{}"`) is represented by a static
/// marker so the hot path does not allocate a `String` per accepted entry.
enum EntryPayload {
    DefaultBroadcast,
    Text(String),
}

impl EntryPayload {
    fn as_str(&self) -> &str {
        match self {
            EntryPayload::DefaultBroadcast => DEFAULT_BROADCAST_METADATA,
            EntryPayload::Text(text) => text,
        }
    }
}

struct StreamEntry {
    id: String,
    payload: EntryPayload,
    op: Option<redis::Value>,
    uid: Option<redis::Value>,
    nsp: Option<redis::Value>,
    /// Pre-encoded Socket.IO frame carried by new broadcast entries (`f` or `fb` field).
    frame: Option<WireFrame>,
    attachments: Vec<Bytes>,
}

impl StreamEntry {
    fn op_str(&self) -> Option<&str> {
        self.op.as_ref().and_then(value_as_str)
    }

    fn uid_str(&self) -> Option<&str> {
        self.uid.as_ref().and_then(value_as_str)
    }
}

/// Routing fields available before the payload and attachments are materialized.
struct EntryMeta<'a> {
    op: Option<&'a str>,
    nsp: Option<&'a str>,
    uid: Option<&'a str>,
}

/// Whether a cluster log entry is relevant to this node: drops our own broadcasts (already
/// delivered locally right after `XADD`), our own server-side emits, and unknown operations.
fn stream_accepts(meta: &EntryMeta<'_>, node_id: &str) -> bool {
    match meta.op {
        // Legacy entries without an `op` field are handled (and validated) by the consumer.
        None => true,
        Some(OP_BROADCAST) => meta.uid != Some(node_id),
        Some(OP_SERVER_EMIT) | Some(OP_SERVER_EMIT_ACK) if meta.uid == Some(node_id) => false,
        Some(
            OP_BROADCAST_ACK | OP_FETCH | OP_JOIN | OP_LEAVE | OP_DISCONNECT | OP_SERVER_EMIT
            | OP_SERVER_EMIT_ACK,
        ) => true,
        Some(op) => {
            tracing::debug!(op, "ignoring unknown cluster op");
            false
        }
    }
}

/// Whether an `XRANGE` reply contains no entries (an empty array, or Nil on some versions).
fn empty_stream_reply(value: &redis::Value) -> bool {
    matches!(value, redis::Value::Nil)
        || matches!(value, redis::Value::Array(items) if items.is_empty())
}

fn value_as_bytes(value: &redis::Value) -> Option<&[u8]> {
    match value {
        redis::Value::BulkString(bytes) => Some(bytes.as_slice()),
        redis::Value::SimpleString(text) => Some(text.as_bytes()),
        redis::Value::VerbatimString { text, .. } => Some(text.as_bytes()),
        _ => None,
    }
}

fn value_as_str(value: &redis::Value) -> Option<&str> {
    value_as_bytes(value).and_then(|bytes| std::str::from_utf8(bytes).ok())
}

fn value_into_bytes(value: redis::Value) -> Option<Vec<u8>> {
    match value {
        redis::Value::BulkString(bytes) => Some(bytes),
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

fn accept_all(_: &EntryMeta<'_>) -> bool {
    true
}

/// Extract stream entries from an `XREAD` or `XRANGE` reply, taking ownership of the bytes
/// (no payload copies).
///
/// `XREAD` wraps the entries of each stream in a `[stream_name, [entry, ...]]` block, while
/// `XRANGE` returns the entries directly as `[[id, [field, value, ...]], ...]`.
fn parse_entries(value: redis::Value) -> Vec<StreamEntry> {
    parse_entries_filtered(value, &accept_all, true)
}

/// Like [`parse_entries`], but applies `accept` to each entry's routing fields as soon as
/// they are read: rejected entries never convert `m`/`f` to `String` (UTF-8 validation) and
/// never copy their binary attachments into `Bytes`. Field order does not matter because
/// the raw `redis::Value`s are kept until the predicate has run.
/// Result of parsing one `XREAD` / `XRANGE` reply: the entries kept by the filter plus the
/// raw last entry id of the batch.
///
/// Consumers must advance their cursor using `last_id`, never the last *filtered* entry:
/// a batch containing only this node's own broadcasts (or other namespaces) has no kept
/// entries, and reusing the old cursor would re-read the same batch forever.
#[derive(Default)]
struct ParsedBatch {
    last_id: Option<String>,
    /// Number of raw stream entries in the reply, including entries rejected by the filter.
    raw_entries: usize,
    entries: Vec<StreamEntry>,
}

#[inline]
fn raw_entry_id(value: &redis::Value) -> Option<&str> {
    match value {
        redis::Value::Array(parts) => parts.first().and_then(value_as_str),
        _ => None,
    }
}

/// First raw entry id of an `XRANGE` reply (used to verify the recovery anchor id).
fn first_stream_entry_id(value: &redis::Value) -> Option<&str> {
    let redis::Value::Array(items) = value else {
        return None;
    };
    items.first().and_then(raw_entry_id)
}

/// Like [`parse_entries_filtered`], and also returns the raw batch cursor even when every
/// entry is rejected by `accept`.
fn parse_batch_filtered<F>(value: redis::Value, accept: &F, parse_attachments: bool) -> ParsedBatch
where
    F: for<'a> Fn(&EntryMeta<'a>) -> bool,
{
    parse_batch_filtered_skip(value, 0, accept, parse_attachments)
}

/// Like [`parse_batch_filtered`], optionally dropping the first `skip_leading` raw top-level
/// entries before parsing (the recovery pipeline includes the anchor entry in page one).
fn parse_batch_filtered_skip<F>(
    value: redis::Value,
    skip_leading: usize,
    accept: &F,
    parse_attachments: bool,
) -> ParsedBatch
where
    F: for<'a> Fn(&EntryMeta<'a>) -> bool,
{
    let mut batch = ParsedBatch::default();
    let redis::Value::Array(items) = value else {
        return batch;
    };
    let mut skip_remaining = skip_leading;
    for item in items {
        if skip_remaining > 0 {
            skip_remaining -= 1;
            continue;
        }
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
                // One clone per batch: the last raw entry id is the next XREAD cursor.
                if let Some(last_id) = entries.last().and_then(raw_entry_id) {
                    batch.last_id = Some(last_id.to_owned());
                }
                batch.raw_entries = batch.raw_entries.saturating_add(entries.len());
                // Filtered batches can reject every entry (other nodes' namespaces); cap the
                // up-front reservation and let accepted entries grow the Vec naturally.
                if batch.entries.is_empty() {
                    batch.entries.reserve(entries.len().min(16));
                }
                for entry in entries {
                    if let redis::Value::Array(entry_parts) = entry {
                        collect_entry(entry_parts, &mut batch.entries, accept, parse_attachments);
                    }
                }
            }
        } else {
            if let Some(last_id) = parts.first().and_then(value_as_str) {
                batch.last_id = Some(last_id.to_owned());
            }
            batch.raw_entries = batch.raw_entries.saturating_add(1);
            collect_entry(parts, &mut batch.entries, accept, parse_attachments);
        }
    }
    batch
}

fn parse_entries_filtered<F>(
    value: redis::Value,
    accept: &F,
    parse_attachments: bool,
) -> Vec<StreamEntry>
where
    F: for<'a> Fn(&EntryMeta<'a>) -> bool,
{
    parse_batch_filtered(value, accept, parse_attachments).entries
}

fn collect_entry<F>(
    parts: Vec<redis::Value>,
    out: &mut Vec<StreamEntry>,
    accept: &F,
    parse_attachments: bool,
) where
    F: for<'a> Fn(&EntryMeta<'a>) -> bool,
{
    let mut parts = parts.into_iter();
    // Keep the raw id until after the routing filter: rejected entries (own broadcasts,
    // unknown ops) must not allocate an id String.
    let Some(id_raw) = parts.next() else {
        return;
    };
    let Some(redis::Value::Array(fields)) = parts.next() else {
        return;
    };
    let mut payload_raw: Option<redis::Value> = None;
    let mut frame_raw: Option<redis::Value> = None;
    let mut frame_binary_raw: Option<redis::Value> = None;
    let mut op: Option<redis::Value> = None;
    let mut nsp: Option<redis::Value> = None;
    let mut uid: Option<redis::Value> = None;
    let mut attachments: Vec<Bytes> = Vec::new();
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
            Some(b"m") => payload_raw = Some(value),
            Some(b"f") => frame_raw = Some(value),
            Some(b"fb") => frame_binary_raw = Some(value),
            Some(b"op") => op = Some(value),
            Some(b"nsp") => nsp = Some(value),
            Some(b"u") => uid = Some(value),
            Some(other) if parse_attachments => {
                if let Some(index) = other
                    .strip_prefix(b"a")
                    .and_then(|digits| std::str::from_utf8(digits).ok())
                    .and_then(|digits| digits.parse::<usize>().ok())
                    && let redis::Value::BulkString(bytes) = value
                {
                    let bytes = Bytes::from(bytes);
                    if index == attachments.len() {
                        attachments.push(bytes);
                    } else {
                        if attachments.len() <= index {
                            attachments.resize(index + 1, Bytes::new());
                        }
                        attachments[index] = bytes;
                    }
                }
            }
            Some(_) => {}
            None => {}
        }
    }
    let meta = EntryMeta {
        op: op.as_ref().and_then(value_as_str),
        nsp: nsp.as_ref().and_then(value_as_str),
        uid: uid.as_ref().and_then(value_as_str),
    };
    if !accept(&meta) {
        return;
    }
    let Some(id) = value_into_string(id_raw) else {
        return;
    };
    let Some(payload_raw) = payload_raw else {
        return;
    };
    let payload = match value_as_bytes(&payload_raw) {
        Some(bytes) if bytes == DEFAULT_BROADCAST_METADATA.as_bytes() => {
            EntryPayload::DefaultBroadcast
        }
        _ => match value_into_string(payload_raw) {
            Some(text) => EntryPayload::Text(text),
            None => return,
        },
    };
    let frame = if let Some(bytes) = frame_binary_raw.and_then(value_into_bytes) {
        Some(WireFrame::Binary(Bytes::from(bytes)))
    } else {
        frame_raw
            .and_then(value_into_string)
            .map(|text| WireFrame::Text(Utf8Bytes::from(text)))
    };
    out.push(StreamEntry {
        id,
        payload,
        op,
        uid,
        nsp,
        frame,
        attachments,
    });
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn check<T: Send + Sync>() {}
    check::<RedisStreamAdapter>();
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(not(feature = "msgpack"))]
    use crate::arg::Handshake;

    fn bulk(text: &str) -> redis::Value {
        redis::Value::BulkString(text.as_bytes().to_vec())
    }

    fn entry(id: &str, fields: &[(&str, redis::Value)]) -> redis::Value {
        let mut flat = Vec::new();
        for (key, value) in fields {
            flat.push(bulk(key));
            flat.push(value.clone());
        }
        redis::Value::Array(vec![bulk(id), redis::Value::Array(flat)])
    }

    fn xread_reply(entries: Vec<redis::Value>) -> redis::Value {
        redis::Value::Array(vec![redis::Value::Array(vec![
            bulk("stream"),
            redis::Value::Array(entries),
        ])])
    }

    fn reply(req: &str, from: &str, kind: &str) -> ReplyMessage {
        ReplyMessage {
            req: req.to_owned(),
            from: from.to_owned(),
            kind: kind.to_owned(),
            ack: None,
            sockets: None,
            args: None,
        }
    }

    #[test]
    fn pending_request_accepts_only_one_valid_reply_per_expected_node() {
        let (tx, mut rx) = mpsc::channel(8);
        let expected_nodes = ["node-a", "node-b", "node-c"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let mut pending = PendingRequest {
            req: "req-1".to_owned(),
            tx,
            expected_nodes,
            expected_kinds: vec![REPLY_ACK],
            answered: FastHashSet::default(),
        };

        pending.accept(&reply("req-1", "node-a", REPLY_ACK));
        // Duplicate from the same node, wrong kind, wrong request and unknown node are all
        // dropped before entering the bounded reply channel.
        pending.accept(&reply("req-1", "node-a", REPLY_ACK));
        pending.accept(&reply("req-1", "node-b", REPLY_FETCH));
        pending.accept(&reply("req-2", "node-b", REPLY_ACK));
        pending.accept(&reply("req-1", "node-x", REPLY_ACK));
        let first = rx.try_recv().expect("node-a reply accepted");
        assert_eq!(first.from, "node-a");
        assert!(rx.try_recv().is_err());

        pending.accept(&reply("req-1", "node-b", REPLY_ACK));
        pending.accept(&reply("req-1", "node-c", REPLY_ACK));
        assert_eq!(rx.try_recv().unwrap().from, "node-b");
        assert_eq!(rx.try_recv().unwrap().from, "node-c");
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn pending_request_accepts_first_reply_kind_per_node() {
        let (tx, mut rx) = mpsc::channel(4);
        let mut pending = PendingRequest {
            req: "req-2".to_owned(),
            tx,
            expected_nodes: ["node-a", "node-b"]
                .into_iter()
                .map(str::to_owned)
                .collect(),
            expected_kinds: vec![REPLY_SERVER_ACK, REPLY_SERVER_TIMEOUT],
            answered: FastHashSet::default(),
        };
        pending.accept(&reply("req-2", "node-a", REPLY_SERVER_TIMEOUT));
        // A late ack from node-a after its timeout reply must not be counted twice.
        pending.accept(&reply("req-2", "node-a", REPLY_SERVER_ACK));
        pending.accept(&reply("req-2", "node-b", REPLY_SERVER_ACK));
        assert_eq!(rx.try_recv().unwrap().kind, REPLY_SERVER_TIMEOUT);
        assert_eq!(rx.try_recv().unwrap().kind, REPLY_SERVER_ACK);
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn reply_stream_ttl_defaults_and_script_refresh_expiry() {
        assert_eq!(DEFAULT_REPLY_STREAM_TTL, Duration::from_secs(60));
        let default_adapter =
            RedisStreamAdapter::connect("redis://127.0.0.1:1/0", RedisStreamOptions::default())
                .await
                .unwrap();
        assert_eq!(
            default_adapter.inner.reply_stream_ttl,
            Duration::from_secs(60)
        );
        let zero_ttl = RedisStreamAdapter::connect_with_reply_stream_ttl(
            "redis://127.0.0.1:1/0",
            RedisStreamOptions::default(),
            Duration::ZERO,
        )
        .await
        .unwrap();
        assert!(zero_ttl.inner.reply_stream_ttl.is_zero());
        assert!(REPLY_STREAM_SCRIPT.contains("XADD"));
        assert!(REPLY_STREAM_SCRIPT.contains("MAXLEN"));
        assert!(REPLY_STREAM_SCRIPT.contains("PEXPIRE"));
        assert!(CLAIM_SESSION_SCRIPT.contains("redis.call('GET'"));
        assert!(CLAIM_SESSION_SCRIPT.contains("redis.call('DEL'"));
    }

    #[test]
    fn stream_filter_drops_local_and_unknown_entries_before_materializing_payloads() {
        let own_broadcast = entry(
            "1-0",
            &[
                ("op", bulk(OP_BROADCAST)),
                ("u", bulk("node-a")),
                ("nsp", bulk("/")),
                ("f", bulk("42[\"ev\",1]")),
                ("m", bulk("{}")),
            ],
        );
        // Remote broadcast with fields deliberately out of the old canonical order; the
        // pre-encoded `f` frame and binary attachments must be parsed regardless.
        let remote_broadcast = entry(
            "2-0",
            &[
                ("m", bulk("{}")),
                ("a0", redis::Value::BulkString(vec![1, 2, 3])),
                ("f", bulk("42[\"ev\",\"hi\"]")),
                ("nsp", bulk("/chat")),
                ("u", bulk("node-b")),
                ("op", bulk(OP_BROADCAST)),
            ],
        );
        let local_server_emit = entry(
            "3-0",
            &[
                ("op", bulk(OP_SERVER_EMIT)),
                ("u", bulk("node-a")),
                ("m", bulk("{}")),
            ],
        );
        let unknown_op = entry(
            "4-0",
            &[("op", bulk("zz")), ("u", bulk("node-b")), ("m", bulk("{}"))],
        );
        // Legacy entry without `op` (structured packet in `m`, no `f`): accepted and routed
        // through the compatibility path.
        let legacy = entry("5-0", &[("nsp", bulk("/")), ("m", bulk("{\"packet\":{}}"))]);

        let parsed = parse_entries_filtered(
            xread_reply(vec![
                own_broadcast,
                remote_broadcast,
                local_server_emit,
                unknown_op,
                legacy,
            ]),
            &|meta| stream_accepts(meta, "node-a"),
            true,
        );
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].id, "2-0");
        assert_eq!(parsed[0].payload.as_str(), "{}");
        assert_eq!(parsed[0].op_str(), Some(OP_BROADCAST));
        assert_eq!(parsed[0].uid_str(), Some("node-b"));
        assert_eq!(parsed[0].nsp.as_ref().and_then(value_as_str), Some("/chat"));
        assert!(matches!(
            &parsed[0].frame,
            Some(WireFrame::Text(text)) if text.as_str() == "42[\"ev\",\"hi\"]"
        ));
        assert_eq!(parsed[0].attachments, vec![Bytes::from_static(&[1, 2, 3])]);
        assert_eq!(parsed[1].id, "5-0");
        assert_eq!(parsed[1].op_str(), None);
        assert!(parsed[1].frame.is_none());

        // Direct XRANGE replies (an array of entries without the stream wrapper) parse the same way.
        let direct = parse_entries(redis::Value::Array(vec![entry(
            "9-0",
            &[("m", bulk("{}"))],
        )]));
        assert_eq!(direct.len(), 1);
        assert_eq!(direct[0].id, "9-0");
    }

    #[test]
    fn filtered_batch_still_returns_the_raw_last_id_cursor() {
        let own = |id: &str| {
            entry(
                id,
                &[
                    ("op", bulk(OP_BROADCAST)),
                    ("u", bulk("node-a")),
                    ("nsp", bulk("/")),
                    ("f", bulk("42[\"ev\",1]")),
                    ("m", bulk("{}")),
                ],
            )
        };
        // Every entry is filtered out (all published by this node). The cursor must still
        // advance to the raw last id, otherwise XREAD re-reads the same batch forever.
        let batch = parse_batch_filtered(
            xread_reply(vec![own("10-0"), own("11-0"), own("12-0")]),
            &|meta| stream_accepts(meta, "node-a"),
            true,
        );
        assert!(batch.entries.is_empty());
        assert_eq!(batch.last_id.as_deref(), Some("12-0"));
        assert_eq!(batch.raw_entries, 3);

        // A kept entry followed by a filtered one still advances to the raw last id.
        let remote = entry(
            "14-0",
            &[
                ("op", bulk(OP_BROADCAST)),
                ("u", bulk("node-b")),
                ("nsp", bulk("/")),
                ("f", bulk("42[\"ev\",2]")),
                ("m", bulk("{}")),
            ],
        );
        let batch = parse_batch_filtered(
            xread_reply(vec![remote, own("15-0")]),
            &|meta| stream_accepts(meta, "node-a"),
            true,
        );
        assert_eq!(batch.entries.len(), 1);
        assert_eq!(batch.entries[0].id, "14-0");
        assert_eq!(batch.last_id.as_deref(), Some("15-0"));

        // Direct XRANGE replies (no stream wrapper) follow the same rule.
        let batch = parse_batch_filtered(
            redis::Value::Array(vec![own("20-0"), own("21-0")]),
            &|meta| stream_accepts(meta, "node-a"),
            true,
        );
        assert!(batch.entries.is_empty());
        assert_eq!(batch.last_id.as_deref(), Some("21-0"));
    }

    #[test]
    fn recovery_first_page_skips_anchor_entry_and_reports_raw_cursor() {
        let broadcast = |id: &str| {
            entry(
                id,
                &[
                    ("op", bulk(OP_BROADCAST)),
                    ("u", bulk("node-b")),
                    ("nsp", bulk("/")),
                    ("f", bulk("42[\"ev\",1]")),
                    ("m", bulk("{}")),
                ],
            )
        };
        let page = redis::Value::Array(vec![broadcast("10-0"), broadcast("11-0")]);
        assert_eq!(first_stream_entry_id(&page), Some("10-0"));
        let batch =
            parse_batch_filtered_skip(page, 1, &|meta| stream_accepts(meta, "node-a"), true);
        assert_eq!(batch.raw_entries, 1);
        assert_eq!(batch.last_id.as_deref(), Some("11-0"));
        assert_eq!(batch.entries.len(), 1);
        assert_eq!(batch.entries[0].id, "11-0");

        // Anchor-only page: nothing is replayed and the cursor stays unset.
        let page = redis::Value::Array(vec![broadcast("10-0")]);
        let batch =
            parse_batch_filtered_skip(page, 1, &|meta| stream_accepts(meta, "node-a"), true);
        assert_eq!(batch.raw_entries, 0);
        assert!(batch.last_id.is_none());
        assert!(batch.entries.is_empty());
        assert_eq!(
            first_stream_entry_id(&redis::Value::Array(Vec::new())),
            None
        );
    }

    #[test]
    fn recovery_flags_default_to_broadcast_all_sockets() {
        let flags = recovery_broadcast_flags("{}").expect("valid default metadata");
        assert!(flags.is_default());
        assert!(decode_broadcast_flags("{}").unwrap().is_default());
        assert!(
            decode_broadcast_flags(" {\"flags\": null} ")
                .unwrap()
                .is_default()
        );
        let rooms = vec!["room-1".to_owned(), "sid-1".to_owned()];
        assert!(recovery_matches(&rooms, "sid-1", &flags));

        // Room-targeted broadcast flags remain selective.
        let flags = recovery_broadcast_flags(r#"{"flags":{"rooms":["other"]}}"#).unwrap();
        assert!(!recovery_matches(&rooms, "sid-1", &flags));
        assert!(recovery_broadcast_flags("not json").is_none());
    }

    #[test]
    fn broadcast_meta_decodes_only_flags_and_ignores_other_cluster_fields() {
        let payload = r#"{"uid":"node-b","op":"b","nsp":"/chat","req":null,"flags":{"rooms":["room"],"except":["quiet"],"except_socket":"sid-1","local":false,"volatile":true,"timeout_ms":1500},"packet":null,"rooms":["ignored"],"close":true,"event":"ev","args":[1,2],"timeout_ms":99}"#;
        let meta: BroadcastMeta = serde_json::from_str(payload).unwrap();
        let flags = meta.flags.unwrap();
        assert_eq!(flags.rooms, vec!["room"]);
        assert_eq!(flags.except, vec!["quiet"]);
        assert_eq!(flags.except_socket.as_deref(), Some("sid-1"));
        assert!(flags.volatile);
        assert_eq!(flags.timeout_ms, Some(1500));
        // Missing flags defaults to no flags.
        let meta: BroadcastMeta = serde_json::from_str(r#"{"uid":"node-b","op":"b"}"#).unwrap();
        assert!(meta.flags.is_none());
    }

    #[test]
    fn empty_stream_reply_detects_nil_and_empty_arrays() {
        assert!(empty_stream_reply(&redis::Value::Nil));
        assert!(empty_stream_reply(&redis::Value::Array(Vec::new())));
        assert!(!empty_stream_reply(&redis::Value::Array(vec![bulk("x")])));
    }

    #[test]
    fn streams_are_sharded_by_namespace_hash_without_changing_single_stream_name() {
        assert_eq!(stream_names("socket.io", 1), vec!["socket.io"]);
        assert_eq!(
            stream_names("socket.io", 3),
            vec!["socket.io-0", "socket.io-1", "socket.io-2"]
        );
        for nsp in ["/", "/chat", "/admin", "/room/42"] {
            let first = stream_index(nsp, 4);
            assert_eq!(first, stream_index(nsp, 4));
            assert!(first < 4);
        }
        assert_eq!(stream_index("/", 1), 0);
        // Known FNV-1a vector: 0x811c9dc5 % 8 = 5.
        assert_eq!(stream_index("", 8), 5);
        let mut all = std::collections::HashSet::new();
        for index in 0..32 {
            all.insert(stream_index(&format!("/n{index}"), 4));
        }
        assert!(
            all.len() > 1,
            "namespaces should spread over multiple shards"
        );
    }

    #[test]
    fn compact_broadcast_metadata_omits_default_flags_and_duplicate_routing_fields() {
        let default_flags = BroadcastFlags::default();
        assert!(default_flags.is_default());
        let message = BroadcastWireRef {
            flags: (!default_flags.is_default()).then_some(&default_flags),
        };
        assert_eq!(serde_json::to_string(&message).unwrap(), "{}");

        let mut flags = BroadcastFlags::default();
        flags.rooms.push("room".into());
        flags.volatile = true;
        let message = BroadcastWireRef {
            flags: Some(&flags),
        };
        let json = serde_json::to_string(&message).unwrap();
        assert!(json.contains("\"rooms\":[\"room\"]"));
        assert!(json.contains("\"volatile\":true"));
        assert!(!json.contains("\"local\""));
        let meta: BroadcastMeta = serde_json::from_str(&json).unwrap();
        assert_eq!(meta.flags.unwrap().rooms, vec!["room"]);
    }

    #[test]
    fn plaintext_mode_ignores_attachment_fields() {
        let value = redis::Value::Array(vec![entry(
            "1-0",
            &[
                ("m", bulk("{}")),
                ("f", bulk("42[\"a\"]")),
                ("a0", redis::Value::BulkString(vec![1, 2])),
            ],
        )]);
        let parsed = parse_entries_filtered(value, &accept_all, false);
        assert_eq!(parsed.len(), 1);
        assert!(parsed[0].attachments.is_empty());
        assert!(matches!(
            &parsed[0].frame,
            Some(WireFrame::Text(text)) if text.as_str() == "42[\"a\"]"
        ));
    }

    #[test]
    fn binary_wire_frames_are_parsed_from_the_fb_field() {
        let payload = vec![0x83, 0xa4, b't', b'y', b'p', b'e', 0x02, 0xff, 0x00];
        let value = redis::Value::Array(vec![entry(
            "7-0",
            &[
                ("m", bulk("{}")),
                ("fb", redis::Value::BulkString(payload.clone())),
                ("a0", redis::Value::BulkString(vec![9])),
            ],
        )]);
        let parsed = parse_entries_filtered(value, &accept_all, false);
        assert_eq!(parsed.len(), 1);
        match &parsed[0].frame {
            Some(WireFrame::Binary(bytes)) => assert_eq!(bytes.as_ref(), payload.as_slice()),
            _ => panic!("expected a binary wire frame"),
        }
        // Binary frames carry their payload inside MessagePack; stray attachment fields are ignored.
        assert!(parsed[0].attachments.is_empty());
        assert!(matches!(
            parsed[0]
                .frame
                .as_ref()
                .map(|frame| matches!(frame, WireFrame::Binary(_))),
            Some(true)
        ));
    }

    #[test]
    fn plaintext_mode_keeps_binary_wire_frames() {
        let payload = vec![0x81, 0xa4, b't', b'y', b'p', b'e', 0x01];
        let value = redis::Value::Array(vec![entry(
            "8-0",
            &[
                ("m", bulk("{}")),
                ("fb", redis::Value::BulkString(payload.clone())),
            ],
        )]);
        let parsed = parse_entries_filtered(value, &accept_all, true);
        assert_eq!(parsed.len(), 1);
        match &parsed[0].frame {
            Some(WireFrame::Binary(bytes)) => assert_eq!(bytes.as_ref(), payload.as_slice()),
            _ => panic!("expected a binary wire frame"),
        }
    }

    #[tokio::test]
    async fn cancelled_cluster_request_removes_pending_entry() {
        // A TCP server that accepts the Redis connection but never replies keeps the request
        // future suspended until the outer timeout cancels it.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = std::thread::spawn(move || {
            if let Ok((stream, _)) = listener.accept() {
                std::thread::sleep(Duration::from_millis(300));
                drop(stream);
            }
        });
        let adapter =
            RedisStreamAdapter::connect(&format!("redis://{addr}"), RedisStreamOptions::default())
                .await
                .unwrap();
        let outcome = tokio::time::timeout(
            Duration::from_millis(50),
            adapter.inner.request(
                "req-cancel",
                "node-a",
                OP_BROADCAST,
                "/",
                &"payload".to_owned(),
                &["node-a".to_owned()],
                &[REPLY_ACK],
                Duration::from_secs(30),
                &[],
            ),
        )
        .await;
        assert!(outcome.is_err(), "outer timeout should cancel the request");
        assert!(
            adapter.inner.pending.lock().unwrap().is_empty(),
            "cancelled cluster request must not stay in the reply routing table"
        );
        let _ = handle.join();
    }

    #[test]
    fn stream_id_millis_parses_timestamp_prefix() {
        assert_eq!(stream_id_millis("1700000000123-0"), Some(1_700_000_000_123));
        assert_eq!(
            stream_id_millis("1700000000123-45"),
            Some(1_700_000_000_123)
        );
        assert_eq!(stream_id_millis("0-1"), Some(0));
        assert_eq!(stream_id_millis("not-a-stream-id"), None);
    }

    #[test]
    fn retry_delay_is_capped_exponential_with_bounded_jitter() {
        let first = retry_delay(0);
        assert!(
            first >= Duration::from_millis(100) && first <= Duration::from_millis(125),
            "{first:?}"
        );
        let capped = retry_delay(30);
        assert!(
            capped >= Duration::from_millis(5_000) && capped <= Duration::from_millis(6_250),
            "{capped:?}"
        );
    }

    #[tokio::test]
    async fn connect_is_lazy_and_does_not_require_a_reachable_redis() {
        // Port 1 is closed; construction must still succeed because no I/O happens until bind.
        let adapter =
            RedisStreamAdapter::connect("redis://127.0.0.1:1/0", RedisStreamOptions::default())
                .await
                .expect("lazy connect");
        assert!(!adapter.node_id().is_empty());
        assert!(
            RedisStreamAdapter::connect("", RedisStreamOptions::default())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn pending_cluster_requests_are_bounded_and_cleaned_on_cancel() {
        // Accept Redis connections but never answer: the first request stays pending.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_task = tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let adapter =
            RedisStreamAdapter::connect(&format!("redis://{addr}"), RedisStreamOptions::default())
                .await
                .unwrap();
        let server = crate::Server::builder()
            .adapter(adapter.clone())
            .max_pending_cluster_requests(1)
            .build()
            .await;
        let first_adapter = adapter.clone();
        let first = tokio::spawn(async move {
            let _ = tokio::time::timeout(
                Duration::from_secs(2),
                first_adapter.inner.request(
                    "req-limit-1",
                    "node-a",
                    OP_BROADCAST,
                    "/",
                    &"payload".to_owned(),
                    &["node-a".to_owned()],
                    &[REPLY_ACK],
                    Duration::from_secs(1),
                    &[],
                ),
            )
            .await;
        });
        for _ in 0..200 {
            if adapter.inner.pending.lock().unwrap().len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(adapter.inner.pending.lock().unwrap().len(), 1);
        let rejected = adapter
            .inner
            .request(
                "req-limit-2",
                "node-a",
                OP_BROADCAST,
                "/",
                &"payload".to_owned(),
                &["node-a".to_owned()],
                &[REPLY_ACK],
                Duration::from_secs(1),
                &[],
            )
            .await;
        assert!(
            matches!(&rejected, Err(Error::Adapter(message)) if message.contains("too many pending cluster requests")),
            "second concurrent request must be rejected"
        );
        assert_eq!(adapter.inner.pending.lock().unwrap().len(), 1);
        // Cancelling the first request (outer timeout/abort) releases its pending slot.
        first.abort();
        let _ = first.await;
        assert!(adapter.inner.pending.lock().unwrap().is_empty());
        server.close().await;
        accept_task.abort();
    }
    #[test]
    fn shared_xrange_page_cache_reuses_parsed_broadcast_entries() {
        let raw = redis::Value::Array(vec![
            entry("100-0", &[("op", bulk("b")), ("nsp", bulk("/"))]),
            entry(
                "101-0",
                &[
                    ("op", bulk("b")),
                    ("nsp", bulk("/")),
                    ("m", bulk("{}")),
                    ("f", bulk("42[\"hi\",1]")),
                ],
            ),
            entry(
                "102-0",
                &[
                    ("op", bulk("b")),
                    ("nsp", bulk("/other")),
                    ("m", bulk("{}")),
                    ("f", bulk("42[\"other\"]")),
                ],
            ),
            entry(
                "103-0",
                &[
                    ("op", bulk("b")),
                    ("nsp", bulk("/")),
                    ("m", bulk("{}")),
                    ("f", bulk("42[\"two\",2]")),
                ],
            ),
        ]);
        let page = Arc::new(build_recovery_page(raw, "100-0", "/", true));
        assert_eq!(page.raw_entries, 3);
        assert_eq!(page.entries.len(), 2);
        assert_eq!(page.cursor, "103-1");
        assert!(page.bytes > 0);

        let key = XRangeCacheKey::new("stream", "/", "100-0");
        let mut cache = XRangeCache::new();
        let now = Instant::now();
        cache.insert(key.clone(), Arc::clone(&page), now);
        let hit = cache.get(&key, now).expect("fresh cache entry");
        assert!(Arc::ptr_eq(&hit, &page));
        assert_eq!(cache.bytes, page.bytes);
        let expired_at = now + XRANGE_CACHE_TTL + Duration::from_millis(1);
        assert!(cache.get(&key, expired_at).is_none());
        assert_eq!(cache.bytes, 0);

        // Every recovering session filters the shared entries by its own rooms/sid and gets
        // cloned EncodedPackets that still carry the stream recovery offset.
        let mut missed = Vec::new();
        let mut missed_bytes = 0usize;
        assert!(apply_cached_entries(
            &page.entries,
            &[],
            "sid-1",
            1_000_000,
            &mut missed,
            &mut missed_bytes,
        ));
        assert_eq!(missed.len(), 2);
        assert_eq!(
            missed[0]
                .recovery_offset_arc()
                .as_deref()
                .map(String::as_str),
            Some("101-0")
        );
        assert_eq!(
            missed[1]
                .recovery_offset_arc()
                .as_deref()
                .map(String::as_str),
            Some("103-0")
        );
        let mut tight = Vec::new();
        let mut tight_bytes = 0usize;
        assert!(
            !apply_cached_entries(&page.entries, &[], "sid-1", 1, &mut tight, &mut tight_bytes,),
            "byte budget must still be enforced over cached entries"
        );
    }

    #[test]
    fn sharded_xrange_cache_enforces_per_shard_limits() {
        let raw = redis::Value::Array(vec![
            entry("100-0", &[("op", bulk("b")), ("nsp", bulk("/"))]),
            entry(
                "101-0",
                &[
                    ("op", bulk("b")),
                    ("nsp", bulk("/")),
                    ("m", bulk("{}")),
                    ("f", bulk("42[\"hi\",1]")),
                ],
            ),
        ]);
        let now = Instant::now();
        let pages: Vec<Arc<XRangePage>> = (0..3)
            .map(|index| {
                let mut page = build_recovery_page(raw.clone(), "100-0", "/", true);
                page.created = now + Duration::from_millis(index);
                Arc::new(page)
            })
            .collect();
        let page_bytes = pages[0].bytes;
        let mut cache = XRangeCache::new_with_limits(2, page_bytes * 2);
        let keys = [
            XRangeCacheKey::new("stream-a", "/", "100-0"),
            XRangeCacheKey::new("stream-b", "/", "100-0"),
            XRangeCacheKey::new("stream-c", "/", "100-0"),
        ];
        for (key, page) in keys.iter().zip(&pages) {
            cache.insert(key.clone(), Arc::clone(page), now);
        }
        assert_eq!(cache.len, 2);
        assert!(cache.get(&keys[0], now).is_none(), "oldest entry evicted");
        assert!(cache.get(&keys[1], now).is_some());
        assert!(cache.get(&keys[2], now).is_some());

        // Pages larger than a shard's byte budget are rejected outright.
        let mut tiny = XRangeCache::new_with_limits(2, page_bytes.saturating_sub(1));
        tiny.insert(keys[0].clone(), Arc::clone(&pages[0]), now);
        assert_eq!(tiny.len, 0);
        assert!(tiny.get(&keys[0], now).is_none());
    }

    #[cfg(not(feature = "msgpack"))]
    fn parsed_entry(id: &str, fields: &[(&str, redis::Value)]) -> StreamEntry {
        parse_entries(xread_reply(vec![entry(id, fields)]))
            .pop()
            .expect("entry")
    }

    #[cfg(not(feature = "msgpack"))]
    fn broadcast_fields<'a>(
        nsp: Option<&'a str>,
        frame: Option<&'a str>,
        metadata: &'a str,
        uid: &'a str,
    ) -> Vec<(&'static str, redis::Value)> {
        let mut fields = vec![
            ("op", bulk(OP_BROADCAST)),
            ("u", bulk(uid)),
            ("m", bulk(metadata)),
        ];
        if let Some(nsp) = nsp {
            fields.push(("nsp", bulk(nsp)));
        }
        if let Some(frame) = frame {
            fields.push(("f", bulk(frame)));
        }
        fields
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn handle_stream_entry_stamps_recovery_offset_only_with_recovery_and_entry_id() {
        let adapter =
            RedisStreamAdapter::connect("redis://127.0.0.1:1/0", RedisStreamOptions::default())
                .await
                .unwrap();
        let server = crate::Server::builder()
            .connection_state_recovery(Duration::from_secs(60), false)
            .build()
            .await;
        // Bind only the weak server handle: no Redis consumer task is needed to unit-test the
        // synchronous entry handler, and port 1 stays untouched.
        adapter
            .inner
            .server
            .set(Arc::downgrade(&server.inner))
            .ok()
            .expect("adapter not bound yet");
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let socket = session.client.socket("/").expect("root socket");
        socket.join("room");
        let _ = session.poll().await.unwrap();

        let peer = "peer-node";
        let offset = Arc::new("100-0".to_owned());
        handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "100-0",
                &broadcast_fields(Some("/"), Some("42[\"stream\",1]"), "{}", peer),
            ),
        )
        .unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert_eq!(payload, "42[\"stream\",1,\"100-0\"]");

        // Without an entry id (XREAD fetch/ack paths), the frame must not gain a fake offset.
        handle_stream_entry(
            &adapter.inner,
            None,
            parsed_entry(
                "101-0",
                &broadcast_fields(Some("/"), Some("42[\"stream\",2]"), "{}", peer),
            ),
        )
        .unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert_eq!(payload, "42[\"stream\",2]");

        // Own broadcasts, unknown ops, missing namespaces, and invalid metadata are all
        // handled without delivering a frame.
        let own = adapter.inner.node_id.clone();
        handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "102-0",
                &broadcast_fields(Some("/"), Some("42[\"own\"]"), "{}", &own),
            ),
        )
        .unwrap();
        handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "103-0",
                &[
                    ("op", bulk("unknown-op")),
                    ("u", bulk(peer)),
                    ("nsp", bulk("/")),
                    ("f", bulk("42[\"unknown\"]")),
                    ("m", bulk("{}")),
                ],
            ),
        )
        .unwrap();
        handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "104-0",
                &broadcast_fields(None, Some("42[\"missing-nsp\"]"), "{}", peer),
            ),
        )
        .unwrap();
        let error = handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "105-0",
                &broadcast_fields(Some("/"), Some("42[\"bad\"]"), "not-json", peer),
            ),
        )
        .unwrap_err();
        assert!(
            matches!(&error, Error::Adapter(message) if message.contains("invalid cluster message")),
            "{error:?}"
        );
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        // The socket still receives later valid broadcasts (nothing above closed it).
        handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "106-0",
                &broadcast_fields(Some("/"), Some("42[\"stream\",3]"), "{}", peer),
            ),
        )
        .unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert_eq!(payload, "42[\"stream\",3,\"100-0\"]");
        server.close().await;
    }

    #[cfg(not(feature = "msgpack"))]
    #[tokio::test]
    async fn handle_stream_entry_without_recovery_or_server_is_a_safe_noop() {
        let adapter =
            RedisStreamAdapter::connect("redis://127.0.0.1:1/0", RedisStreamOptions::default())
                .await
                .unwrap();
        let offset = Arc::new("200-0".to_owned());
        // Unbound adapter: handler returns before decoding metadata or touching state.
        let unbound_result = handle_stream_entry(
            &adapter.inner,
            Some(&offset),
            parsed_entry(
                "200-0",
                &broadcast_fields(Some("/"), Some("42[\"unbound\"]"), "not-json", "peer"),
            ),
        );
        assert!(unbound_result.is_ok());

        let server = crate::Server::builder().build().await;
        adapter
            .inner
            .server
            .set(Arc::downgrade(&server.inner))
            .ok()
            .expect("fresh adapter");
        let session = server.inner.create_engine_session(Handshake::default());
        session.client.on_engine_text("0");
        let _ = session.poll().await.unwrap();
        // Recovery is disabled: even with an entry id, no offset is appended or tracked.
        handle_stream_entry(
            &adapter.inner,
            Some(&Arc::new("200-0".to_owned())),
            parsed_entry(
                "200-0",
                &broadcast_fields(Some("/"), Some("42[\"plain\",1]"), "{}", "peer"),
            ),
        )
        .unwrap();
        let payload = tokio::time::timeout(Duration::from_secs(1), session.poll())
            .await
            .expect("poll timed out")
            .unwrap();
        assert_eq!(payload, "42[\"plain\",1]");
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        server.close().await;
    }
}
