//! Engine.IO protocol v4 packets, payload encoding and session state.
//!
//! Reference: <https://socket.io/docs/v4/engine-io-protocol/>.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use axum::extract::ws::Utf8Bytes;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use tokio::sync::{Notify, mpsc};

use crate::arg::Handshake;
use crate::client::Client;
use crate::error::Error;
use crate::metrics::Metrics;
use crate::server::ServerInner;
use crate::socket::EncodedPacket;
use crate::util::FastHashMap;

/// Record separator between packets in an HTTP long-polling payload.
pub const SEPARATOR: char = '\x1e';

/// An Engine.IO packet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum EnginePacket {
    /// `0` — handshake, with the JSON encoded open data.
    Open(String),
    /// `1` — transport close.
    Close,
    /// `2` — ping (the server sends pings; clients only send `2probe` during an upgrade).
    Ping(Option<String>),
    /// `3` — pong.
    Pong(Option<String>),
    /// `4` — a text message (for Socket.IO, the encoded Socket.IO packet).
    Message(String),
    /// `4` — a binary message (for Socket.IO, one binary attachment). On the wire, binary
    /// messages are raw bytes: no packet-type prefix is added in Engine.IO v4.
    MessageBinary(Bytes),
    /// `4` — an already encoded text packet (the bytes already include the leading `4`).
    /// Broadcasting uses this so one encoded payload can be shared by every recipient
    /// without copying it or re-validating UTF-8.
    EncodedMessage(Utf8Bytes),
    /// An already base64-encoded long-polling binary entry (`b…`), shared across every
    /// polling recipient of a binary broadcast.
    EncodedBinary(Arc<str>),
    /// `5` — upgrade completed.
    Upgrade,
    /// `6` — noop, used to end a pending poll cleanly during an upgrade.
    Noop,
}

/// A frame to write on a WebSocket transport.
#[derive(Clone, Debug)]
pub enum EngineMessage {
    /// A text frame (validated UTF-8 bytes, cheap to clone and share across sockets).
    Text(Utf8Bytes),
    /// A binary frame carrying raw attachment bytes.
    Binary(Bytes),
}

impl EngineMessage {
    /// Create a text frame.
    pub fn text(value: impl Into<String>) -> Self {
        EngineMessage::Text(Utf8Bytes::from(value.into()))
    }
}

impl EnginePacket {
    /// Encode as a WebSocket frame.
    pub fn encode_ws(&self) -> EngineMessage {
        match self {
            EnginePacket::Open(data) => EngineMessage::Text(Utf8Bytes::from(format!("0{data}"))),
            EnginePacket::Close => EngineMessage::Text(Utf8Bytes::from_static("1")),
            EnginePacket::Ping(None) => EngineMessage::Text(Utf8Bytes::from_static("2")),
            EnginePacket::Ping(Some(data)) => {
                EngineMessage::Text(Utf8Bytes::from(format!("2{data}")))
            }
            EnginePacket::Pong(None) => EngineMessage::Text(Utf8Bytes::from_static("3")),
            EnginePacket::Pong(Some(data)) => {
                EngineMessage::Text(Utf8Bytes::from(format!("3{data}")))
            }
            EnginePacket::Message(text) => EngineMessage::Text(Utf8Bytes::from(format!("4{text}"))),
            EnginePacket::MessageBinary(bytes) => EngineMessage::Binary(bytes.clone()),
            EnginePacket::EncodedMessage(wire) => EngineMessage::Text(wire.clone()),
            EnginePacket::EncodedBinary(text) => {
                // Share the immutable UTF-8 payload with `Bytes` instead of copying it into a
                // fresh string; `Utf8Bytes::try_from` only validates and wraps the same buffer.
                let bytes = Bytes::from_owner(SharedUtf8(Arc::clone(text)));
                EngineMessage::Text(
                    Utf8Bytes::try_from(bytes).expect("EncodedBinary is always valid UTF-8"),
                )
            }
            EnginePacket::Upgrade => EngineMessage::Text(Utf8Bytes::from_static("5")),
            EnginePacket::Noop => EngineMessage::Text(Utf8Bytes::from_static("6")),
        }
    }

    /// Encode as one entry of an HTTP long-polling payload.
    ///
    /// Binary packets are base64-encoded and prefixed with `b`.
    pub fn encode_polling(&self) -> String {
        match self {
            EnginePacket::MessageBinary(bytes) => encode_polling_binary(bytes).to_string(),
            EnginePacket::EncodedBinary(text) => text.to_string(),
            EnginePacket::EncodedMessage(frame) => frame.as_str().to_owned(),
            other => match other.encode_ws() {
                EngineMessage::Text(text) => text.as_str().to_owned(),
                EngineMessage::Binary(_) => unreachable!("binary packets are handled above"),
            },
        }
    }
}

/// Base64-encode one attachment as a complete `b…` long-polling entry.
pub(crate) fn encode_polling_binary(bytes: &[u8]) -> Arc<str> {
    let mut out = String::with_capacity(1 + bytes.len().div_ceil(3) * 4);
    out.push('b');
    STANDARD.encode_string(bytes, &mut out);
    Arc::from(out)
}

/// Length of one Engine.IO packet in an HTTP long-polling payload.
fn packet_wire_len(packet: &EnginePacket) -> usize {
    match packet {
        EnginePacket::Open(data) => 1 + data.len(),
        EnginePacket::Close | EnginePacket::Upgrade | EnginePacket::Noop => 1,
        EnginePacket::Ping(data) | EnginePacket::Pong(data) => {
            1 + data.as_deref().map_or(0, str::len)
        }
        EnginePacket::Message(text) => 1 + text.len(),
        EnginePacket::MessageBinary(bytes) => 1 + bytes.len().div_ceil(3) * 4,
        EnginePacket::EncodedMessage(frame) => frame.len(),
        EnginePacket::EncodedBinary(text) => text.len(),
    }
}

/// Append one Engine.IO packet in polling wire form directly into `out` without building an
/// intermediate [`EngineMessage`] or temporary `String`.
fn write_packet_wire(packet: &EnginePacket, out: &mut String) {
    match packet {
        EnginePacket::Open(data) => {
            out.push('0');
            out.push_str(data);
        }
        EnginePacket::Close => out.push('1'),
        EnginePacket::Ping(None) => out.push('2'),
        EnginePacket::Ping(Some(data)) => {
            out.push('2');
            out.push_str(data);
        }
        EnginePacket::Pong(None) => out.push('3'),
        EnginePacket::Pong(Some(data)) => {
            out.push('3');
            out.push_str(data);
        }
        EnginePacket::Message(text) => {
            out.push('4');
            out.push_str(text);
        }
        EnginePacket::MessageBinary(bytes) => {
            out.push('b');
            STANDARD.encode_string(bytes, out);
        }
        EnginePacket::EncodedMessage(frame) => out.push_str(frame.as_str()),
        EnginePacket::EncodedBinary(text) => out.push_str(text),
        EnginePacket::Upgrade => out.push('5'),
        EnginePacket::Noop => out.push('6'),
    }
}

/// Encode packets into one HTTP long-polling payload, writing directly into the output
/// string instead of allocating one temporary string per packet.
pub fn encode_payload(packets: &[EnginePacket]) -> String {
    // Reserve the final size up front (base64 expands to 4/3 plus padding) so multi-packet
    // payloads grow the buffer at most once.
    let mut capacity = packets.len().saturating_sub(1);
    for packet in packets {
        capacity += packet_wire_len(packet);
    }
    let mut out = String::with_capacity(capacity);
    for (index, packet) in packets.iter().enumerate() {
        if index > 0 {
            out.push(SEPARATOR);
        }
        write_packet_wire(packet, &mut out);
    }
    out
}

/// Zero-copy `Bytes` owner wrapper for an `Arc<str>` (bytes 1.12 requires `AsRef<[u8]>`).
struct SharedUtf8(Arc<str>);

impl AsRef<[u8]> for SharedUtf8 {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// Smallest multi-packet polling payload streamed as shared chunks instead of copied into a
/// compact `String`. Below this threshold copying into one body keeps a single HTTP frame.
const POLL_CHUNK_THRESHOLD: usize = 16 * 1024;

/// Target size of an aggregated owned chunk for large multi-packet polling payloads. Small
/// protocol prefixes, separators and frames are compacted into chunks of this size, while
/// large encoded frames/Binary payloads stay as shared zero-copy chunks.
const POLL_AGGREGATE_LIMIT: usize = POLL_CHUNK_THRESHOLD;

/// Encoded body of one long-polling `GET`.
///
/// Small payloads stay as a compact `String`; a single already-encoded frame is handed to
/// HTTP as shared [`Bytes`] (zero copy); large multi-packet payloads are streamed as a list
/// of `Bytes` chunks where encoded frames and cached base64 attachments are shared instead of
/// being copied into a contiguous buffer.
#[derive(Debug)]
pub(crate) enum PollPayload {
    Inline(String),
    Single(Bytes),
    Chunks(Vec<Bytes>),
}

impl PollPayload {
    /// Exact body length, used to set `Content-Length` even for streamed chunk lists.
    pub(crate) fn content_length(&self) -> usize {
        match self {
            PollPayload::Inline(body) => body.len(),
            PollPayload::Single(bytes) => bytes.len(),
            PollPayload::Chunks(chunks) => chunks.iter().map(Bytes::len).sum(),
        }
    }

    /// Copy the payload back into one string (used by the test-facing [`EngineSession::poll`]
    /// compatibility helper).
    #[cfg(test)]
    pub(crate) fn into_string(self) -> String {
        match self {
            PollPayload::Inline(body) => body,
            PollPayload::Single(bytes) => {
                String::from_utf8(bytes.to_vec()).expect("polling payload is valid UTF-8")
            }
            PollPayload::Chunks(chunks) => {
                let capacity = chunks.iter().map(Bytes::len).sum();
                let mut out = String::with_capacity(capacity);
                for chunk in chunks {
                    out.push_str(
                        std::str::from_utf8(&chunk).expect("polling payload chunk is valid UTF-8"),
                    );
                }
                out
            }
        }
    }
}

fn drain_queue_payload(queue: &mut VecDeque<EnginePacket>, noop: bool, close: bool) -> PollPayload {
    let total = queue.len() + usize::from(noop) + usize::from(close);
    if total == 0 {
        return PollPayload::Inline(String::new());
    }
    let mut capacity = total - 1;
    for packet in queue.iter() {
        capacity += packet_wire_len(packet);
    }
    if noop {
        capacity += 1;
    }
    if close {
        capacity += 1;
    }
    // Single already-encoded packet (the common direct-emit/ack case): no copy into a String.
    if total == 1 && !noop && !close {
        match queue.front() {
            Some(EnginePacket::EncodedMessage(frame)) => {
                let frame = frame.clone();
                queue.clear();
                return PollPayload::Single(frame.into());
            }
            Some(EnginePacket::EncodedBinary(text)) if text.len() >= POLL_CHUNK_THRESHOLD => {
                let text = Arc::clone(text);
                queue.clear();
                return PollPayload::Single(Bytes::from_owner(SharedUtf8(text)));
            }
            _ => {}
        }
    }
    if capacity >= POLL_CHUNK_THRESHOLD {
        fn flush_aggregate(agg: &mut String, chunks: &mut Vec<Bytes>) {
            if !agg.is_empty() {
                let full = std::mem::replace(agg, String::with_capacity(POLL_AGGREGATE_LIMIT));
                chunks.push(Bytes::from(full.into_bytes()));
            }
        }
        fn push_prefixed_text(
            prefix: char,
            text: String,
            agg: &mut String,
            chunks: &mut Vec<Bytes>,
        ) {
            if text.len().saturating_add(1) >= POLL_AGGREGATE_LIMIT {
                agg.push(prefix);
                flush_aggregate(agg, chunks);
                chunks.push(Bytes::from(text.into_bytes()));
            } else {
                agg.push(prefix);
                agg.push_str(&text);
                if agg.len() >= POLL_AGGREGATE_LIMIT {
                    flush_aggregate(agg, chunks);
                }
            }
        }
        let mut chunks =
            Vec::with_capacity(capacity.div_ceil(POLL_AGGREGATE_LIMIT).saturating_add(2));
        let mut agg = String::with_capacity(POLL_AGGREGATE_LIMIT.min(capacity));
        let mut first = true;
        let separator = |agg: &mut String, first: &mut bool| {
            if !*first {
                agg.push(SEPARATOR);
            }
            *first = false;
        };
        while let Some(packet) = queue.pop_front() {
            separator(&mut agg, &mut first);
            match packet {
                EnginePacket::Open(data) => {
                    push_prefixed_text('0', data, &mut agg, &mut chunks);
                }
                EnginePacket::Close => {
                    agg.push('1');
                }
                EnginePacket::Ping(None) => agg.push('2'),
                EnginePacket::Ping(Some(data)) => {
                    push_prefixed_text('2', data, &mut agg, &mut chunks);
                }
                EnginePacket::Pong(None) => agg.push('3'),
                EnginePacket::Pong(Some(data)) => {
                    push_prefixed_text('3', data, &mut agg, &mut chunks);
                }
                EnginePacket::Message(text) => {
                    push_prefixed_text('4', text, &mut agg, &mut chunks);
                }
                EnginePacket::MessageBinary(bytes) => {
                    let encoded_len = bytes.len().div_ceil(3).saturating_mul(4);
                    if encoded_len.saturating_add(1) >= POLL_AGGREGATE_LIMIT {
                        agg.push('b');
                        flush_aggregate(&mut agg, &mut chunks);
                        let mut encoded = String::with_capacity(encoded_len);
                        STANDARD.encode_string(&bytes, &mut encoded);
                        chunks.push(Bytes::from(encoded));
                    } else {
                        agg.push('b');
                        STANDARD.encode_string(&bytes, &mut agg);
                        if agg.len() >= POLL_AGGREGATE_LIMIT {
                            flush_aggregate(&mut agg, &mut chunks);
                        }
                    }
                }
                EnginePacket::EncodedMessage(frame) => {
                    let len = frame.as_str().len();
                    if len >= POLL_AGGREGATE_LIMIT {
                        flush_aggregate(&mut agg, &mut chunks);
                        chunks.push(frame.into());
                    } else {
                        agg.push_str(frame.as_str());
                        if agg.len() >= POLL_AGGREGATE_LIMIT {
                            flush_aggregate(&mut agg, &mut chunks);
                        }
                    }
                }
                EnginePacket::EncodedBinary(text) => {
                    if text.len() >= POLL_AGGREGATE_LIMIT {
                        flush_aggregate(&mut agg, &mut chunks);
                        chunks.push(Bytes::from_owner(SharedUtf8(text)));
                    } else {
                        agg.push_str(&text);
                        if agg.len() >= POLL_AGGREGATE_LIMIT {
                            flush_aggregate(&mut agg, &mut chunks);
                        }
                    }
                }
                EnginePacket::Upgrade => agg.push('5'),
                EnginePacket::Noop => agg.push('6'),
            }
            if agg.len() >= POLL_AGGREGATE_LIMIT {
                flush_aggregate(&mut agg, &mut chunks);
            }
        }
        if noop {
            separator(&mut agg, &mut first);
            agg.push('6');
        }
        if close {
            separator(&mut agg, &mut first);
            agg.push('1');
        }
        flush_aggregate(&mut agg, &mut chunks);
        return PollPayload::Chunks(chunks);
    }
    let mut out = String::with_capacity(capacity);
    let mut first = true;
    while let Some(packet) = queue.pop_front() {
        if !first {
            out.push(SEPARATOR);
        }
        first = false;
        write_packet_wire(&packet, &mut out);
    }
    if noop {
        if !first {
            out.push(SEPARATOR);
        }
        first = false;
        out.push('6');
    }
    if close {
        if !first {
            out.push(SEPARATOR);
        }
        out.push('1');
    }
    PollPayload::Inline(out)
}

/// Decode an HTTP long-polling payload and dispatch it without copying Socket.IO message
/// strings: `4…` packets are passed as borrowed `&str` to `on_message`, every other packet is
/// parsed into an [`EnginePacket`] and passed to `on_packet`.
pub(crate) fn for_each_polling_message(
    input: &str,
    max_payload: usize,
    mut on_message: impl FnMut(&str),
    mut on_packet: impl FnMut(EnginePacket),
) -> Result<(), Error> {
    if input.len() > max_payload {
        return Err(Error::PayloadTooLarge);
    }
    if input.is_empty() {
        return Ok(());
    }
    for piece in input.split(SEPARATOR) {
        if let Some(message) = piece.strip_prefix('4') {
            on_message(message);
        } else {
            on_packet(parse_polling_packet(piece)?);
        }
    }
    Ok(())
}

/// Decode an HTTP long-polling payload (or a single WebSocket text frame when it contains
/// exactly one packet).
pub fn decode_payload(input: &str, max_payload: usize) -> Result<Vec<EnginePacket>, Error> {
    if input.len() > max_payload {
        return Err(Error::PayloadTooLarge);
    }
    if input.is_empty() {
        return Ok(Vec::new());
    }
    input.split(SEPARATOR).map(parse_polling_packet).collect()
}

fn parse_polling_packet(input: &str) -> Result<EnginePacket, Error> {
    if let Some(encoded) = input.strip_prefix('b') {
        let raw = STANDARD
            .decode(encoded)
            .map_err(|error| Error::Protocol(format!("invalid base64 payload: {error}")))?;
        if raw.is_empty() {
            return Err(Error::Protocol("empty binary packet".into()));
        }
        return Ok(EnginePacket::MessageBinary(Bytes::from(raw)));
    }
    parse_text_packet(input)
}

/// Parse one Engine.IO text packet (`<type>[<data>]`).
pub fn parse_text_packet(input: &str) -> Result<EnginePacket, Error> {
    let mut chars = input.chars();
    let Some(kind) = chars.next() else {
        return Err(Error::Protocol("empty Engine.IO packet".into()));
    };
    let Some(kind) = kind.to_digit(10) else {
        return Err(Error::Protocol(format!(
            "invalid Engine.IO packet type `{kind}`"
        )));
    };
    let rest = chars.as_str();
    let non_empty = || {
        if rest.is_empty() {
            None
        } else {
            Some(rest.to_owned())
        }
    };
    match kind {
        0 => Ok(EnginePacket::Open(rest.to_owned())),
        1 => Ok(EnginePacket::Close),
        2 => Ok(EnginePacket::Ping(non_empty())),
        3 => Ok(EnginePacket::Pong(non_empty())),
        4 => Ok(EnginePacket::Message(rest.to_owned())),
        5 => Ok(EnginePacket::Upgrade),
        6 => Ok(EnginePacket::Noop),
        other => Err(Error::Protocol(format!(
            "unknown Engine.IO packet type `{other}`"
        ))),
    }
}

/// Parse one WebSocket text frame into an Engine.IO packet.
pub fn parse_ws_text(input: &str) -> Result<EnginePacket, Error> {
    if input.starts_with('b') {
        return parse_polling_packet(input);
    }
    parse_text_packet(input)
}

/// Parse one WebSocket binary frame: in Engine.IO v4 binary frames carry raw attachment
/// bytes, without a leading packet type.
pub fn parse_ws_binary(frame: &[u8]) -> Result<EnginePacket, Error> {
    if frame.is_empty() {
        return Err(Error::Protocol("empty binary frame".into()));
    }
    Ok(EnginePacket::MessageBinary(Bytes::copy_from_slice(frame)))
}

/// Zero-copy variant of [`parse_ws_binary`] for callers that already own the frame bytes
/// (for example an axum `Message::Binary`).
pub(crate) fn parse_ws_binary_owned(bytes: Bytes) -> Result<EnginePacket, Error> {
    if bytes.is_empty() {
        return Err(Error::Protocol("empty binary frame".into()));
    }
    Ok(EnginePacket::MessageBinary(bytes))
}

/// Why a long-polling `GET` did not return a regular payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PollError {
    /// Another `GET` request is already pending for this session.
    Overlap,
    /// The session was closed while the poll was waiting.
    Closed,
}

/// Backlog (queued WebSocket frames) above which the transport is no longer considered
/// writable: `volatile` packets are dropped instead of piling up for a slow client.
const WS_WRITABLE_BACKLOG: usize = 128;

/// State guarded by the WebSocket queue mutex. `waiting` lives in the same critical
/// section as the queue: every pusher and the writer itself already hold this lock when
/// checking/changing it, so no extra atomic operation is needed per frame.
struct WsQueueState {
    frames: VecDeque<EngineMessage>,
    /// Logical bytes of all queued frames (shared broadcast `Bytes` count once per queued
    /// recipient frame, not once per physical allocation).
    bytes: usize,
    /// True while the writer is parked waiting for frames (or about to park).
    waiting: bool,
}

/// Logical byte size of one outgoing WebSocket frame.
fn message_bytes(message: &EngineMessage) -> usize {
    match message {
        EngineMessage::Text(text) => text.len(),
        EngineMessage::Binary(bytes) => bytes.len(),
    }
}

/// Number of writer-queue frames and logical bytes a packet occupies on WebSocket.
fn encoded_ws_requirements(encoded: &EncodedPacket) -> (usize, usize) {
    match &encoded.frame {
        crate::packet::EncodedFrame::Text { frame, attachments } => {
            let bytes = attachments.iter().fold(frame.len(), |total, attachment| {
                total.saturating_add(attachment.len())
            });
            (1 + attachments.len(), bytes)
        }
        crate::packet::EncodedFrame::Binary(bytes) => (1, bytes.len()),
    }
}

/// Number of polling frames and wire bytes (text frame plus Base64 attachments) a packet
/// occupies in the long-polling queue.
fn encoded_polling_requirements(encoded: &EncodedPacket) -> (usize, usize) {
    match &encoded.frame {
        crate::packet::EncodedFrame::Text { frame, attachments } => {
            let attachments_bytes: usize = if attachments.is_empty() {
                0
            } else {
                encoded
                    .polling_attachments()
                    .iter()
                    .map(|text| text.len())
                    .sum()
            };
            (
                1 + attachments.len(),
                frame.len().saturating_add(attachments_bytes),
            )
        }
        crate::packet::EncodedFrame::Binary(_) => {
            (1, encoded.polling_binary().map_or(0, |text| text.len()))
        }
    }
}

/// Sender half of a WebSocket writer queue together with the shared writer state.
///
/// A mutex-protected `VecDeque` is used instead of an unbounded channel: pushing a frame
/// allocates no linked-list node and the writer can take a whole batch in one lock.
struct WsInner {
    queue: Mutex<WsQueueState>,
    notify: Notify,
    closed: AtomicBool,
    /// Number of queued frames (read lock-free by the volatile writability check).
    backlog: AtomicUsize,
    /// Maximum number of queued frames before pushes are rejected and the session closes.
    max_queue: usize,
    /// Maximum logical queued bytes before pushes are rejected and the session closes.
    max_bytes: usize,
    /// Maximum logical bytes the writer drains from the queue in one batch.
    max_batch_bytes: usize,
    /// Server metrics used to keep the global `outbound_queue_bytes` gauge in sync.
    metrics: Arc<Metrics>,
    /// Connection-owned shard of the sharded outbound queue byte gauge.
    metric_shard: usize,
}

impl Drop for WsInner {
    fn drop(&mut self) {
        // The writer task may be aborted before draining a backed-up queue; release the
        // global logical byte gauge for anything still buffered.
        if let Ok(queue) = self.queue.get_mut()
            && queue.bytes > 0
        {
            self.metrics
                .sub_outbound_queue_bytes(self.metric_shard, queue.bytes);
            queue.bytes = 0;
        }
    }
}

#[derive(Clone)]
struct WsSender {
    inner: Arc<WsInner>,
}

/// Reader half of a WebSocket writer queue; takes frames in batches.
pub(crate) struct WsWriter {
    inner: Arc<WsInner>,
}

impl WsSender {
    #[cfg(test)]
    fn new(max_queue: usize, max_bytes: usize, metrics: Arc<Metrics>) -> (Self, WsWriter) {
        Self::new_with_shard(
            max_queue,
            max_bytes,
            metrics,
            0,
            crate::server::DEFAULT_WS_WRITE_BATCH_BYTES,
        )
    }

    fn new_with_shard(
        max_queue: usize,
        max_bytes: usize,
        metrics: Arc<Metrics>,
        metric_shard: usize,
        max_batch_bytes: usize,
    ) -> (Self, WsWriter) {
        let inner = Arc::new(WsInner {
            queue: Mutex::new(WsQueueState {
                frames: VecDeque::new(),
                bytes: 0,
                waiting: false,
            }),
            notify: Notify::new(),
            closed: AtomicBool::new(false),
            backlog: AtomicUsize::new(0),
            max_queue: max_queue.max(1),
            max_bytes: max_bytes.max(1),
            max_batch_bytes: max_batch_bytes.max(1),
            metrics,
            metric_shard,
        });
        (
            WsSender {
                inner: Arc::clone(&inner),
            },
            WsWriter { inner },
        )
    }

    fn push(&self, message: EngineMessage) -> bool {
        self.push_with_limit(message, true)
    }

    /// Enqueue a control frame (such as the final Close frame) even when the data queue is
    /// at its limit, so closing a backed-up connection still tells the client to stop.
    fn push_force(&self, message: EngineMessage) -> bool {
        self.push_with_limit(message, false)
    }

    fn push_with_limit(&self, message: EngineMessage, enforce_limit: bool) -> bool {
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        let bytes = message_bytes(&message);
        let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        if enforce_limit
            && (queue.frames.len() >= self.inner.max_queue
                || queue.bytes.saturating_add(bytes) > self.inner.max_bytes)
        {
            return false;
        }
        queue.frames.push_back(message);
        queue.bytes = queue.bytes.saturating_add(bytes);
        self.inner.backlog.fetch_add(1, Ordering::AcqRel);
        self.inner
            .metrics
            .add_outbound_queue_bytes(self.inner.metric_shard, bytes);
        let wake = std::mem::replace(&mut queue.waiting, false);
        drop(queue);
        if wake {
            self.inner.notify.notify_one();
        }
        true
    }

    /// Push a raw binary frame (MessagePack packet or attachment) under the queue limit.
    fn push_binary(&self, bytes: Bytes) -> bool {
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        let len = bytes.len();
        let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        if queue.frames.len() >= self.inner.max_queue
            || queue.bytes.saturating_add(len) > self.inner.max_bytes
        {
            return false;
        }
        queue.frames.push_back(EngineMessage::Binary(bytes));
        queue.bytes = queue.bytes.saturating_add(len);
        self.inner.backlog.fetch_add(1, Ordering::AcqRel);
        self.inner
            .metrics
            .add_outbound_queue_bytes(self.inner.metric_shard, len);
        let wake = std::mem::replace(&mut queue.waiting, false);
        drop(queue);
        if wake {
            self.inner.notify.notify_one();
        }
        true
    }

    /// Atomically queue a recovered CONNECT frame followed by all missed replay packets
    /// on WebSocket. Returns `false` without enqueueing anything when the writer queue
    /// cannot hold the whole replay (all-or-nothing, no partial replay).
    fn push_recovery_bundle(&self, connect: &EncodedPacket, missed: &[EncodedPacket]) -> bool {
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        let mut frames = 0usize;
        let mut bytes = 0usize;
        for packet in std::iter::once(connect).chain(missed) {
            let (packet_frames, packet_bytes) = encoded_ws_requirements(packet);
            frames = frames.saturating_add(packet_frames);
            bytes = bytes.saturating_add(packet_bytes);
        }
        let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        if queue.frames.len().saturating_add(frames) > self.inner.max_queue
            || queue.bytes.saturating_add(bytes) > self.inner.max_bytes
        {
            return false;
        }
        for packet in std::iter::once(connect).chain(missed) {
            match &packet.frame {
                crate::packet::EncodedFrame::Text { frame, attachments } => {
                    queue.frames.push_back(EngineMessage::Text(frame.clone()));
                    for attachment in attachments.iter() {
                        queue
                            .frames
                            .push_back(EngineMessage::Binary(attachment.clone()));
                    }
                }
                crate::packet::EncodedFrame::Binary(bytes) => {
                    queue.frames.push_back(EngineMessage::Binary(bytes.clone()));
                }
            }
        }
        queue.bytes = queue.bytes.saturating_add(bytes);
        self.inner.backlog.fetch_add(frames, Ordering::AcqRel);
        self.inner
            .metrics
            .add_outbound_queue_bytes(self.inner.metric_shard, bytes);
        let wake = std::mem::replace(&mut queue.waiting, false);
        drop(queue);
        if wake {
            self.inner.notify.notify_one();
        }
        true
    }

    /// Push an encoded Socket.IO frame and all of its binary attachments under one queue
    /// lock and with one wakeup (binary broadcasts would otherwise lock/notify per frame).
    fn push_encoded(&self, frame: Utf8Bytes, attachments: &[Bytes]) -> bool {
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        let frame_len = frame.len();
        let bytes = attachments.iter().fold(frame_len, |total, attachment| {
            total.saturating_add(attachment.len())
        });
        let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        if queue.frames.len().saturating_add(1 + attachments.len()) > self.inner.max_queue
            || queue.bytes.saturating_add(bytes) > self.inner.max_bytes
        {
            return false;
        }
        queue.frames.push_back(EngineMessage::Text(frame));
        for attachment in attachments.iter() {
            queue
                .frames
                .push_back(EngineMessage::Binary(attachment.clone()));
        }
        queue.bytes = queue.bytes.saturating_add(bytes);
        self.inner
            .backlog
            .fetch_add(1 + attachments.len(), Ordering::AcqRel);
        self.inner
            .metrics
            .add_outbound_queue_bytes(self.inner.metric_shard, bytes);
        let wake = std::mem::replace(&mut queue.waiting, false);
        drop(queue);
        if wake {
            self.inner.notify.notify_one();
        }
        true
    }

    /// Encode and enqueue a batch of packets under one queue lock and one wakeup.
    fn push_packets<I>(&self, packets: I) -> bool
    where
        I: IntoIterator<Item = EnginePacket>,
    {
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        // Encode before acquiring the queue mutex so a slow/large batch does not hold up the
        // writer task; the queue lock then only moves already-built frames.
        let iter = packets.into_iter();
        let (lower, _) = iter.size_hint();
        let mut frames: Vec<EngineMessage> = Vec::with_capacity(lower);
        let mut bytes = 0usize;
        for packet in iter {
            let message = packet.encode_ws();
            bytes = bytes.saturating_add(message_bytes(&message));
            frames.push(message);
        }
        if frames.is_empty() {
            return true;
        }
        let pushed = frames.len();
        let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
        if self.inner.closed.load(Ordering::Acquire) {
            return false;
        }
        queue.frames.reserve(pushed);
        for message in frames {
            queue.frames.push_back(message);
        }
        queue.bytes = queue.bytes.saturating_add(bytes);
        self.inner.backlog.fetch_add(pushed, Ordering::AcqRel);
        self.inner
            .metrics
            .add_outbound_queue_bytes(self.inner.metric_shard, bytes);
        let wake = std::mem::replace(&mut queue.waiting, false);
        drop(queue);
        if wake {
            self.inner.notify.notify_one();
        }
        true
    }

    fn close(&self) {
        if !self.inner.closed.swap(true, Ordering::AcqRel) {
            // Wake unconditionally: the writer may be parked or may park right after this.
            self.inner.notify.notify_one();
        }
    }

    fn same_channel(&self, other: &WsSender) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    fn is_writable(&self) -> bool {
        !self.inner.closed.load(Ordering::Acquire)
            && self.inner.backlog.load(Ordering::Acquire)
                < WS_WRITABLE_BACKLOG.min(self.inner.max_queue)
    }
}

impl WsWriter {
    /// Wait for queued frames and move up to 64 frames or the configured batch byte budget
    /// into `batch` (cleared first). A single frame larger than the budget is sent alone.
    ///
    /// Returns the number of frames moved, or `None` once the sender side is closed and the
    /// queue is drained. Reusing the caller's buffer avoids allocating a fresh `Vec` for
    /// every writer batch.
    pub(crate) async fn next_batch(&self, batch: &mut Vec<EngineMessage>) -> Option<usize> {
        loop {
            {
                let mut queue = self.inner.queue.lock().expect("ws queue poisoned");
                if !queue.frames.is_empty() {
                    queue.waiting = false;
                    batch.clear();
                    let mut drained_bytes = 0usize;
                    while batch.len() < 64 {
                        let Some(front) = queue.frames.front() else {
                            break;
                        };
                        let bytes = message_bytes(front);
                        if !batch.is_empty()
                            && drained_bytes.saturating_add(bytes) > self.inner.max_batch_bytes
                        {
                            break;
                        }
                        let message = queue.frames.pop_front().expect("front checked");
                        drained_bytes = drained_bytes.saturating_add(bytes);
                        batch.push(message);
                    }
                    let count = batch.len();
                    queue.bytes = queue.bytes.saturating_sub(drained_bytes);
                    self.inner.backlog.fetch_sub(count, Ordering::AcqRel);
                    if drained_bytes > 0 {
                        self.inner
                            .metrics
                            .sub_outbound_queue_bytes(self.inner.metric_shard, drained_bytes);
                    }
                    return Some(count);
                }
                if self.inner.closed.load(Ordering::Acquire) {
                    queue.waiting = false;
                    return None;
                }
                queue.waiting = true;
            }
            self.inner.notify.notified().await;
        }
    }
}

/// The writer half of a WebSocket connection.
#[derive(Clone)]
pub(crate) struct WsConn {
    sender: WsSender,
}

impl WsConn {
    fn send(&self, message: EngineMessage) -> bool {
        self.sender.push(message)
    }
}

/// The pending long-polling `GET`, lazily registering its waker when it is first polled.
/// No channel / heap allocation is needed per `GET`; queued packets stay on the session
/// queue and wake the poll future directly.
struct PollWaiter {
    seq: u64,
    waker: Option<Waker>,
}

struct SessionState {
    queue: VecDeque<EnginePacket>,
    /// Logical wire bytes of all packets currently in `queue` (accounted in the global
    /// `outbound_queue_bytes` gauge).
    queue_bytes: usize,
    poll_waiter: Option<PollWaiter>,
    /// Monotonic id of the currently installed poll waiter, so a cancelled poll only clears
    /// its own waiter and never a newer one installed in the meantime.
    poll_seq: u64,
    /// Set when an upgrade probe should answer the pending poll with a noop.
    poll_noop: bool,
    upgrade_tx: Option<WsSender>,
    ws_tx: Option<WsSender>,
    /// Set by [`EngineSession::close_gracefully`] while queued packets (for example a
    /// `CONNECT_ERROR`) still have to be picked up by the next polling `GET`.
    graceful: Option<&'static str>,
}

impl SessionState {
    fn wake_poll(&mut self) -> Option<Waker> {
        self.poll_waiter
            .as_mut()
            .and_then(|waiter| waiter.waker.take())
    }

    /// Whether `volatile` packets can be written right now: a WebSocket is attached with
    /// room in its write queue, or a polling `GET` is waiting.
    fn is_writable(&self) -> bool {
        self.ws_tx.as_ref().is_some_and(WsSender::is_writable)
            || (self.upgrade_tx.is_none() && self.poll_waiter.is_some())
    }
}

/// One Engine.IO connection (an HTTP long-polling session that may upgrade to WebSocket, or
/// a WebSocket-only session).
pub(crate) struct EngineSession {
    pub sid: String,
    server: Weak<ServerInner>,
    /// Shared server counters.
    metrics: Arc<Metrics>,
    /// Connection-owned shard of the sharded outbound queue byte gauge.
    outbound_metric_shard: usize,
    state: Mutex<SessionState>,
    closed: AtomicBool,
    pong_seq: AtomicU64,
    post_active: AtomicBool,
    /// Slot id assigned by the server when the session is registered with the shared ping
    /// driver (avoids cloning the session id into every heap entry).
    pub(crate) ping_slot: AtomicU64,
    /// The Socket.IO multiplexer living on this Engine.IO connection.
    pub client: Arc<Client>,
    /// Active WebSocket sender once the transport is attached/upgraded. The outbound hot
    /// path reads this lock-free (`OnceLock`) and pushes straight into the writer queue
    /// without taking the session state mutex; it is populated only after any polling queue
    /// backlog has been drained into the same sender so ordering is preserved.
    ws_active: OnceLock<WsSender>,
    /// Immutable handshake information captured from the opening HTTP request. Kept in an
    /// `Arc` so session/socket handshake snapshots share the base headers/query without a
    /// mutex lock or re-cloning them per namespace.
    pub handshake: Arc<Handshake>,
    /// `ping_interval + ping_timeout`, the maximum wait for one long-polling `GET`.
    poll_timeout: Duration,
    /// Maximum number of packets buffered in the polling queue or WebSocket writer queue.
    max_outbound_queue: usize,
    /// Maximum logical bytes buffered in the polling queue or WebSocket writer queue.
    max_outbound_bytes: usize,
    /// Maximum logical bytes a WebSocket writer takes from the queue in one batch.
    ws_write_batch_bytes: usize,
}

impl Drop for EngineSession {
    fn drop(&mut self) {
        if let Ok(state) = self.state.get_mut()
            && state.queue_bytes > 0
        {
            self.metrics
                .sub_outbound_queue_bytes(self.outbound_metric_shard, state.queue_bytes);
            state.queue_bytes = 0;
        }
    }
}

/// Removes this poll's waiter if the polling `GET` future is dropped (for example because
/// the client disconnected while the long-poll was pending). Without it, a cancelled `poll`
/// leaves a stale waiter behind, which later makes the next `GET` fail with `Overlap` and
/// close the session.
struct PollWaiterGuard {
    session: Arc<EngineSession>,
    seq: u64,
}

impl Drop for PollWaiterGuard {
    fn drop(&mut self) {
        let mut state = self.session.state.lock().expect("engine session poisoned");
        if state
            .poll_waiter
            .as_ref()
            .is_some_and(|waiter| waiter.seq == self.seq)
        {
            state.poll_waiter = None;
            state.poll_noop = false;
        }
    }
}

/// Result of a poll future waking: an encoded payload to send, optionally followed by tearing
/// down the session with the given reason.
enum PollReady {
    Payload(PollPayload, Option<&'static str>),
}

impl EngineSession {
    /// Create a session in polling mode. The server's shared ping driver is notified once the
    /// session has been inserted into the session table.
    pub(crate) fn new(server: &Arc<ServerInner>, handshake: Handshake) -> Arc<Self> {
        let sid = crate::util::random_id(16);
        let poll_timeout = server.opts.ping_interval + server.opts.ping_timeout;
        let max_outbound_queue = server.opts.max_outbound_queue.max(1);
        let max_outbound_bytes = server.max_outbound_bytes.max(1);
        let ws_write_batch_bytes = server.ws_write_batch_bytes.max(1);
        let outbound_metric_shard = server.metrics.next_outbound_shard();
        Arc::new_cyclic(|weak| EngineSession {
            sid: sid.clone(),
            server: Arc::downgrade(server),
            metrics: Arc::clone(&server.metrics),
            outbound_metric_shard,
            state: Mutex::new(SessionState {
                queue: VecDeque::new(),
                queue_bytes: 0,
                poll_waiter: None,
                poll_seq: 0,
                poll_noop: false,
                upgrade_tx: None,
                ws_tx: None,
                graceful: None,
            }),
            closed: AtomicBool::new(false),
            pong_seq: AtomicU64::new(0),
            post_active: AtomicBool::new(false),
            ping_slot: AtomicU64::new(0),
            client: Arc::new(Client::new(
                weak.clone(),
                Arc::clone(&server.metrics),
                outbound_metric_shard,
            )),
            ws_active: OnceLock::new(),
            handshake: Arc::new(handshake),
            poll_timeout,
            max_outbound_queue,
            max_outbound_bytes,
            ws_write_batch_bytes,
        })
    }

    pub(crate) fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.upgrade()
    }

    /// A shared handle to the opening handshake (headers/query/address...). Namespace sockets
    /// reuse this `Arc` when their CONNECT auth matches the base handshake.
    pub(crate) fn handshake_arc(&self) -> Arc<Handshake> {
        Arc::clone(&self.handshake)
    }

    /// Whether the session has been closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// The complete Engine.IO `open` packet payload (`0` + JSON open data), built with a
    /// single allocation (the `0` prefix is written before the JSON instead of inserting it
    /// into an already allocated string and shifting the whole payload).
    pub(crate) fn open_payload(&self) -> String {
        let Some(server) = self.server() else {
            return "0".to_owned();
        };
        let suffix = server.open_payload_suffix.as_ref();
        let mut out = String::with_capacity(10 + self.sid.len() + suffix.len());
        out.push_str("0{\"sid\":\"");
        out.push_str(&self.sid);
        out.push_str(suffix);
        out
    }

    /// Queue a packet for the client.
    ///
    /// On WebSocket it is written immediately; on long-polling it completes a waiting `GET`
    /// or is buffered until the next one.
    pub fn send(self: &Arc<Self>, packet: EnginePacket) {
        if self.is_closed() {
            return;
        }
        if let Some(ws_tx) = self.ws_active.get() {
            // WebSocket hot path: encode only on the transport that will use the frame and
            // push straight into the writer queue without touching the session state mutex.
            // `close`/`close_gracefully` mark the sender closed after queueing the close
            // frame, so a racing send observes `false` and cannot enqueue anything after it.
            let message = packet.encode_ws();
            if !ws_tx.push(message) {
                Metrics::inc(&self.metrics.dropped_outbound);
                self.close("transport close");
            }
            return;
        }
        let bytes = packet_wire_len(&packet);
        let mut failed = false;
        let mut wake = None;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if let Some(ws_tx) = state.ws_tx.as_ref() {
                // Rare upgrade race: encode while holding the session lock so frame order is
                // preserved; the WebSocket fast path above handles all steady-state sends.
                if !ws_tx.push(packet.encode_ws()) {
                    failed = true;
                }
            } else if state.queue.len() >= self.max_outbound_queue
                || state.queue_bytes.saturating_add(bytes) > self.max_outbound_bytes
            {
                // Slow polling client: do not buffer without bound (count or logical bytes).
                failed = true;
            } else {
                // Keep packets on the session queue and wake a waiting poll: a cancelled GET
                // can no longer lose packets, and waking costs no per-poll channel.
                state.queue.push_back(packet);
                state.queue_bytes = state.queue_bytes.saturating_add(bytes);
                self.metrics
                    .add_outbound_queue_bytes(self.outbound_metric_shard, bytes);
                wake = state.wake_poll();
            }
        }
        if let Some(waker) = wake {
            waker.wake();
        }
        if failed {
            Metrics::inc(&self.metrics.dropped_outbound);
            self.close("transport close");
        }
    }

    /// Deliver an already encoded Socket.IO packet (text frame plus binary attachments) in a
    /// single session lock acquisition. On long-polling the whole packet — text and
    /// attachments — is handed to a waiting `GET` as one payload, instead of splitting the
    /// attachments into the next poll. Binary attachments use a base64 representation cached
    /// on the shared [`EncodedPacket`], so a broadcast encodes each attachment once for all
    /// polling recipients.
    pub(crate) fn send_encoded(self: &Arc<Self>, encoded: &EncodedPacket) -> bool {
        self.send_encoded_with(encoded, false)
    }

    /// Deliver an already encoded packet only if the transport is currently writable,
    /// checking writability and enqueueing under the same session lock acquisition.
    pub(crate) fn send_encoded_volatile(self: &Arc<Self>, encoded: &EncodedPacket) -> bool {
        self.send_encoded_with(encoded, true)
    }

    /// Atomically enqueue a recovered session's CONNECT frame plus every missed replay
    /// packet, or leave the transport queue untouched and return `false`.
    ///
    /// The frame budget counts the CONNECT frame and every binary attachment frame. Queue
    /// headroom is checked against the actual current transport: WebSocket frames/raw bytes,
    /// or long-polling frames/Base64-expanded bytes. No connection-close side effects or
    /// outbound-drop metrics happen on rejection, so the caller can fall back to a normal
    /// connection cleanly.
    pub(crate) fn enqueue_recovery_replay(
        &self,
        connect: &EncodedPacket,
        missed: &[EncodedPacket],
        max_replay_frames: usize,
    ) -> bool {
        if self.is_closed() {
            return false;
        }
        // Frame count is identical on WebSocket and long-polling: one text frame plus one
        // frame per attachment, or one frame per binary packet. Check the configured replay
        // packet budget before touching any queue.
        let mut replay_frames = 0usize;
        for packet in std::iter::once(connect).chain(missed) {
            replay_frames = replay_frames.saturating_add(encoded_ws_requirements(packet).0);
        }
        if replay_frames > max_replay_frames.max(1) {
            return false;
        }
        if let Some(ws_tx) = self.ws_active.get() {
            return ws_tx.push_recovery_bundle(connect, missed);
        }
        let mut wake = None;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if self.is_closed() {
                return false;
            }
            if let Some(ws_tx) = state.ws_tx.as_ref() {
                if !ws_tx.push_recovery_bundle(connect, missed) {
                    return false;
                }
            } else {
                let mut total_frames = 0usize;
                let mut total_bytes = 0usize;
                for packet in std::iter::once(connect).chain(missed) {
                    let (frames, bytes) = encoded_polling_requirements(packet);
                    total_frames = total_frames.saturating_add(frames);
                    total_bytes = total_bytes.saturating_add(bytes);
                }
                if state.queue.len().saturating_add(total_frames) > self.max_outbound_queue
                    || state.queue_bytes.saturating_add(total_bytes) > self.max_outbound_bytes
                {
                    return false;
                }
                for packet in std::iter::once(connect).chain(missed) {
                    match &packet.frame {
                        crate::packet::EncodedFrame::Text { frame, attachments } => {
                            state
                                .queue
                                .push_back(EnginePacket::EncodedMessage(frame.clone()));
                            if !attachments.is_empty() {
                                for text in packet.polling_attachments() {
                                    state
                                        .queue
                                        .push_back(EnginePacket::EncodedBinary(Arc::clone(text)));
                                }
                            }
                        }
                        crate::packet::EncodedFrame::Binary(_) => {
                            if let Some(text) = packet.polling_binary() {
                                state
                                    .queue
                                    .push_back(EnginePacket::EncodedBinary(Arc::clone(text)));
                            }
                        }
                    }
                }
                state.queue_bytes = state.queue_bytes.saturating_add(total_bytes);
                self.metrics
                    .add_outbound_queue_bytes(self.outbound_metric_shard, total_bytes);
                wake = state.wake_poll();
            }
        }
        if let Some(waker) = wake {
            waker.wake();
        }
        true
    }

    fn send_encoded_with(self: &Arc<Self>, encoded: &EncodedPacket, volatile: bool) -> bool {
        if self.is_closed() {
            return false;
        }
        if let Some(ws_tx) = self.ws_active.get() {
            // WebSocket hot path: one queue lock only (no session state mutex). Volatile
            // packets check writability before cloning the shared frame.
            if volatile && !ws_tx.is_writable() {
                return false;
            }
            let pushed = match &encoded.frame {
                crate::packet::EncodedFrame::Text { frame, attachments } => {
                    ws_tx.push_encoded(frame.clone(), attachments)
                }
                crate::packet::EncodedFrame::Binary(bytes) => ws_tx.push_binary(bytes.clone()),
            };
            if !pushed {
                Metrics::inc(&self.metrics.dropped_outbound);
                self.close("transport close");
                return false;
            }
            return true;
        }
        let mut failed = false;
        let mut wake = None;
        // Precompute the polling attachment view and lazy base64 cache before taking the
        // session lock: first-use base64 encoding of a large binary broadcast can be
        // expensive and must not block concurrent sends or an in-flight GET draining.
        let empty_attachments: &[Arc<str>] = &[];
        let (needed, polling_bytes, text_attachments, binary_text) = match &encoded.frame {
            crate::packet::EncodedFrame::Text { frame, attachments } => {
                let texts = if attachments.is_empty() {
                    empty_attachments
                } else {
                    encoded.polling_attachments()
                };
                let attachments_bytes: usize = texts.iter().map(|text| text.len()).sum();
                (
                    1 + attachments.len(),
                    frame.len().saturating_add(attachments_bytes),
                    texts,
                    None,
                )
            }
            crate::packet::EncodedFrame::Binary(_) => {
                let text = encoded.polling_binary();
                (
                    1,
                    text.map_or(0, |text| text.len()),
                    empty_attachments,
                    text,
                )
            }
        };
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if volatile && !state.is_writable() {
                return false;
            }
            if let Some(ws_tx) = state.ws_tx.as_ref() {
                let pushed = match &encoded.frame {
                    crate::packet::EncodedFrame::Text { frame, attachments } => {
                        ws_tx.push_encoded(frame.clone(), attachments)
                    }
                    crate::packet::EncodedFrame::Binary(bytes) => ws_tx.push_binary(bytes.clone()),
                };
                if !pushed {
                    failed = true;
                }
            } else if state.queue.len().saturating_add(needed) > self.max_outbound_queue
                || state.queue_bytes.saturating_add(polling_bytes) > self.max_outbound_bytes
            {
                // Slow polling client: close instead of growing the queue without bound.
                failed = true;
            } else {
                match &encoded.frame {
                    crate::packet::EncodedFrame::Text { frame, .. } => {
                        state
                            .queue
                            .push_back(EnginePacket::EncodedMessage(frame.clone()));
                        for text in text_attachments {
                            state
                                .queue
                                .push_back(EnginePacket::EncodedBinary(Arc::clone(text)));
                        }
                    }
                    crate::packet::EncodedFrame::Binary(_) => {
                        if let Some(text) = binary_text {
                            state
                                .queue
                                .push_back(EnginePacket::EncodedBinary(Arc::clone(text)));
                        }
                    }
                }
                state.queue_bytes = state.queue_bytes.saturating_add(polling_bytes);
                self.metrics
                    .add_outbound_queue_bytes(self.outbound_metric_shard, polling_bytes);
                wake = state.wake_poll();
            }
        }
        if let Some(waker) = wake {
            waker.wake();
        }
        if failed {
            Metrics::inc(&self.metrics.dropped_outbound);
            self.close("transport close");
            return false;
        }
        true
    }

    /// Poll the waiting GET: drain queued packets/graceful close, or register `cx.waker()`
    /// on the session's single waiter slot (no per-GET future/channel allocation).
    fn poll_waiter_ready(
        &self,
        seq: u64,
        cx: &mut Context<'_>,
    ) -> Poll<Result<PollReady, PollError>> {
        let mut state = self.state.lock().expect("engine session poisoned");
        if let Some(reason) = state.graceful.take() {
            // Detach the queue and aggregate/encode it after releasing the session lock so
            // concurrent sends and GET/DISCONNECT teardown never wait on payload encoding.
            let mut queued = std::mem::take(&mut state.queue);
            let bytes = std::mem::take(&mut state.queue_bytes);
            drop(state);
            if bytes > 0 {
                self.metrics
                    .sub_outbound_queue_bytes(self.outbound_metric_shard, bytes);
            }
            let body = drain_queue_payload(&mut queued, false, true);
            return Poll::Ready(Ok(PollReady::Payload(body, Some(reason))));
        }
        let noop = std::mem::take(&mut state.poll_noop);
        if !state.queue.is_empty() || noop {
            let mut queued = std::mem::take(&mut state.queue);
            let bytes = std::mem::take(&mut state.queue_bytes);
            drop(state);
            if bytes > 0 {
                self.metrics
                    .sub_outbound_queue_bytes(self.outbound_metric_shard, bytes);
            }
            let body = drain_queue_payload(&mut queued, noop, false);
            return Poll::Ready(Ok(PollReady::Payload(body, None)));
        }
        if self.is_closed() || state.ws_tx.is_some() {
            return Poll::Ready(Err(PollError::Closed));
        }
        match state.poll_waiter.as_mut() {
            Some(waiter) if waiter.seq == seq => {
                waiter.waker = Some(cx.waker().clone());
                Poll::Pending
            }
            // The waiter was replaced meanwhile (should not happen while the guard is alive).
            _ => Poll::Ready(Err(PollError::Overlap)),
        }
    }

    /// Wait for the next long-polling payload as a compact string. Used by tests as the
    /// compatibility oracle for the zero-copy/chunked HTTP payload path.
    #[cfg(test)]
    pub async fn poll(self: &Arc<Self>) -> Result<String, PollError> {
        self.poll_payload().await.map(PollPayload::into_string)
    }

    /// Wait for the next long-polling payload as shared/chunked bytes without copying already
    /// encoded frames into a contiguous `String` (used by the HTTP handler).
    pub(crate) async fn poll_payload(self: &Arc<Self>) -> Result<PollPayload, PollError> {
        let seq = {
            let mut state = self.state.lock().expect("engine session poisoned");
            if let Some(reason) = state.graceful.take() {
                // The session was closed gracefully with packets still queued: hand them
                // over (followed by the close packet) and finish the teardown. The queue is
                // detached while locked and encoded after releasing the session mutex.
                let mut queued = std::mem::take(&mut state.queue);
                let bytes = std::mem::take(&mut state.queue_bytes);
                drop(state);
                if bytes > 0 {
                    self.metrics
                        .sub_outbound_queue_bytes(self.outbound_metric_shard, bytes);
                }
                let body = drain_queue_payload(&mut queued, false, true);
                self.teardown(reason);
                return Ok(body);
            }
            if self.is_closed() {
                return Err(PollError::Closed);
            }
            if !state.queue.is_empty() {
                let noop = std::mem::take(&mut state.poll_noop);
                let mut queued = std::mem::take(&mut state.queue);
                let bytes = std::mem::take(&mut state.queue_bytes);
                drop(state);
                if bytes > 0 {
                    self.metrics
                        .sub_outbound_queue_bytes(self.outbound_metric_shard, bytes);
                }
                let body = drain_queue_payload(&mut queued, noop, false);
                return Ok(body);
            }
            if state.ws_tx.is_some() {
                return Err(PollError::Closed);
            }
            if state.poll_waiter.is_some() {
                return Err(PollError::Overlap);
            }
            state.poll_seq = state.poll_seq.wrapping_add(1);
            let seq = state.poll_seq;
            state.poll_noop = false;
            state.poll_waiter = Some(PollWaiter { seq, waker: None });
            seq
        };
        let _waiter_guard = PollWaiterGuard {
            session: Arc::clone(self),
            seq,
        };

        let waited = std::future::poll_fn(|cx| self.poll_waiter_ready(seq, cx));
        match tokio::time::timeout(self.poll_timeout, waited).await {
            Ok(Ok(PollReady::Payload(body, reason))) => {
                if let Some(reason) = reason {
                    self.teardown(reason);
                }
                Ok(body)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => {
                // Nothing arrived within pingInterval + pingTimeout (this should be rare,
                // since the ping loop writes every pingInterval). The guard clears our
                // waiter and we answer with a noop so the client polls again.
                Ok(PollPayload::Inline("6".to_owned()))
            }
        }
    }

    /// Mark the start of a polling `POST`. Returns `false` when another `POST` is in flight.
    pub fn begin_post(&self) -> bool {
        !self.post_active.swap(true, Ordering::AcqRel)
    }

    /// Mark the end of a polling `POST`.
    pub fn end_post(&self) {
        self.post_active.store(false, Ordering::Release);
    }

    /// Attach a WebSocket as the session transport (WebSocket-only connections).
    pub(crate) fn attach_ws(&self) -> (WsConn, WsWriter) {
        let (sender, writer) = WsSender::new_with_shard(
            self.max_outbound_queue,
            self.max_outbound_bytes,
            Arc::clone(&self.metrics),
            self.outbound_metric_shard,
            self.ws_write_batch_bytes,
        );
        let mut state = self.state.lock().expect("engine session poisoned");
        // Flush anything queued before the socket was attached (one queue lock + wakeup).
        // Transfer the logical byte accounting from the polling queue to the writer queue.
        let old_bytes = std::mem::take(&mut state.queue_bytes);
        self.metrics
            .sub_outbound_queue_bytes(self.outbound_metric_shard, old_bytes);
        let _ = sender.push_packets(state.queue.drain(..));
        state.ws_tx = Some(sender.clone());
        // Publish the lock-free fast-path sender only after the backlog was drained into it.
        let _ = self.ws_active.set(sender.clone());
        drop(state);
        Metrics::inc(&self.metrics.ws_upgrades);
        (WsConn { sender }, writer)
    }

    /// Attach a WebSocket that is probing an upgrade from long-polling.
    ///
    /// Returns `None` when the session already uses a WebSocket (the protocol allows one).
    pub(crate) fn attach_upgrade_ws(&self) -> Option<(WsConn, WsWriter)> {
        let mut state = self.state.lock().expect("engine session poisoned");
        if state.ws_tx.is_some() || state.upgrade_tx.is_some() || self.is_closed() {
            return None;
        }
        let (sender, writer) = WsSender::new_with_shard(
            self.max_outbound_queue,
            self.max_outbound_bytes,
            Arc::clone(&self.metrics),
            self.outbound_metric_shard,
            self.ws_write_batch_bytes,
        );
        state.upgrade_tx = Some(sender.clone());
        Some((WsConn { sender }, writer))
    }

    fn upgrade_tx_matches(&self, conn: &WsConn) -> bool {
        let state = self.state.lock().expect("engine session poisoned");
        state
            .upgrade_tx
            .as_ref()
            .is_some_and(|sender| sender.same_channel(&conn.sender))
    }

    /// Handle an Engine.IO text frame received on a WebSocket.
    ///
    /// The common case — a Socket.IO message (`4…`) — is dispatched directly from the borrowed
    /// frame without copying it into an `EnginePacket::Message(String)`.
    pub(crate) fn on_ws_text(self: &Arc<Self>, conn: &WsConn, text: &str) -> Result<(), Error> {
        if let Some(message) = text.strip_prefix('4') {
            self.client.on_engine_text(message);
            return Ok(());
        }
        let packet = parse_ws_text(text)?;
        self.on_ws_packet(conn, packet);
        Ok(())
    }

    /// Handle a packet received on a WebSocket (either the active transport or an upgrade
    /// probe).
    pub(crate) fn on_ws_packet(self: &Arc<Self>, conn: &WsConn, packet: EnginePacket) {
        match packet {
            EnginePacket::Ping(Some(data)) if data == "probe" => {
                // The client probes the WebSocket before upgrading: answer 3probe and end a
                // pending polling GET with a noop so the polling transport pauses cleanly.
                if self.upgrade_tx_matches(conn) {
                    // Static probe response: no String allocation or frame encoding per upgrade.
                    conn.send(EngineMessage::Text(Utf8Bytes::from_static("3probe")));
                    let wake = {
                        let mut state = self.state.lock().expect("engine session poisoned");
                        if state.poll_waiter.is_some() {
                            state.poll_noop = true;
                            state.wake_poll()
                        } else {
                            None
                        }
                    };
                    if let Some(waker) = wake {
                        waker.wake();
                    }
                }
            }
            EnginePacket::Upgrade => {
                let wake = {
                    let mut state = self.state.lock().expect("engine session poisoned");
                    if state
                        .upgrade_tx
                        .as_ref()
                        .is_some_and(|sender| sender.same_channel(&conn.sender))
                    {
                        state.ws_tx = state.upgrade_tx.take();
                        if let Some(ws_tx) = state.ws_tx.clone() {
                            let old_bytes = std::mem::take(&mut state.queue_bytes);
                            self.metrics
                                .sub_outbound_queue_bytes(self.outbound_metric_shard, old_bytes);
                            let _ = ws_tx.push_packets(state.queue.drain(..));
                            // Publish after draining the polling backlog into this sender.
                            let _ = self.ws_active.set(ws_tx);
                            Metrics::inc(&self.metrics.ws_upgrades);
                        }
                        state.wake_poll()
                    } else {
                        None
                    }
                };
                if let Some(waker) = wake {
                    waker.wake();
                }
            }
            EnginePacket::Pong(_) => self.on_pong(),
            EnginePacket::Ping(data) => {
                conn.send(EnginePacket::Pong(data).encode_ws());
            }
            EnginePacket::Close => self.close("transport close"),
            other => {
                if let Some(server) = self.server() {
                    server.on_engine_packet(self, other);
                }
            }
        }
    }

    /// Called when a WebSocket task ends.
    pub(crate) fn on_ws_closed(self: &Arc<Self>, conn: &WsConn) {
        let (active, closed_sender) = {
            let mut state = self.state.lock().expect("engine session poisoned");
            if state
                .upgrade_tx
                .as_ref()
                .is_some_and(|sender| sender.same_channel(&conn.sender))
            {
                (false, state.upgrade_tx.take())
            } else if state
                .ws_tx
                .as_ref()
                .is_some_and(|sender| sender.same_channel(&conn.sender))
            {
                (true, state.ws_tx.take())
            } else {
                (false, None)
            }
        };
        if let Some(sender) = closed_sender {
            sender.close();
        }
        if active {
            self.close("transport close");
        }
    }

    pub(crate) fn on_pong(&self) {
        self.pong_seq.fetch_add(1, Ordering::AcqRel);
    }

    /// Close the session after delivering the packets already queued for the client
    /// (followed by the Engine.IO close packet).
    ///
    /// When a polling `GET` is pending, or when the transport is a WebSocket, the queued
    /// packets are flushed immediately. Otherwise (no pending poll) the session stays
    /// reachable until the client's next `GET` picks the queued packets up.
    pub(crate) fn close_gracefully(self: &Arc<Self>, reason: &'static str) {
        let mut finish_now = false;
        let mut wake = None;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if self.closed.swap(true, Ordering::AcqRel) {
                return;
            }
            state.upgrade_tx = None;
            if let Some(ws_tx) = state.ws_tx.take() {
                let old_bytes = std::mem::take(&mut state.queue_bytes);
                self.metrics
                    .sub_outbound_queue_bytes(self.outbound_metric_shard, old_bytes);
                let _ = ws_tx.push_packets(
                    state
                        .queue
                        .drain(..)
                        .chain(std::iter::once(EnginePacket::Close)),
                );
                // Reject any racing fast-path send that already passed the `is_closed` check.
                ws_tx.close();
                finish_now = true;
            } else if state.poll_waiter.is_some() {
                // Wake the waiting poll; it drains the queued packets followed by Close.
                state.queue.push_back(EnginePacket::Close);
                state.queue_bytes = 1;
                self.metrics
                    .add_outbound_queue_bytes(self.outbound_metric_shard, 1);
                wake = state.wake_poll();
                finish_now = true;
            } else {
                // Keep the session (and its queue) around until the next polling GET.
                state.graceful = Some(reason);
            }
        }
        if let Some(waker) = wake {
            waker.wake();
        }
        if finish_now {
            self.teardown(reason);
        }
    }

    /// Remove the session from the server and notify the Socket.IO layer.
    fn teardown(self: &Arc<Self>, reason: &'static str) {
        if let Some(server) = self.server() {
            server.remove_engine_session(&self.sid, self.ping_slot.load(Ordering::Relaxed));
            server.on_engine_close(self, reason);
        }
    }

    /// Close the session and tear down everything attached to it.
    pub(crate) fn close(self: &Arc<Self>, reason: &'static str) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut wake = None;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            state.queue.clear();
            let old_bytes = std::mem::take(&mut state.queue_bytes);
            self.metrics
                .sub_outbound_queue_bytes(self.outbound_metric_shard, old_bytes);
            if state.poll_waiter.is_some() {
                state.queue.push_back(EnginePacket::Close);
                state.queue_bytes = 1;
                self.metrics
                    .add_outbound_queue_bytes(self.outbound_metric_shard, 1);
                wake = state.wake_poll();
            }
            if let Some(ws_tx) = state.ws_tx.take() {
                let _ = ws_tx.push_force(EnginePacket::Close.encode_ws());
                // Reject any racing fast-path send that already passed the `is_closed` check.
                ws_tx.close();
            }
            state.upgrade_tx = None;
            state.poll_noop = false;
        }
        if let Some(waker) = wake {
            waker.wake();
        }
        self.teardown(reason);
    }
}

/// Command sent to the server-wide ping driver.
pub(crate) enum PingCommand {
    /// Start tracking a newly created session (keyed by a compact integer slot instead of
    /// cloning the session id into every heap entry).
    Register {
        slot: u64,
        session: Weak<EngineSession>,
    },
    /// Stop tracking a closed session.
    Remove { slot: u64 },
}

struct PingEntry {
    session: Weak<EngineSession>,
    /// When the next ping should be sent (only meaningful while `awaiting` is `None`).
    next_ping: Instant,
    /// `(ping_sent_at, pong_seq_at_ping)` while waiting for a pong.
    awaiting: Option<(Instant, u64)>,
    /// Bumped on every reschedule so stale heap entries are ignored.
    generation: u64,
}

type PingHeap = BinaryHeap<Reverse<(Instant, u64, u64)>>;

fn schedule_ping(
    entries: &mut FastHashMap<u64, PingEntry>,
    heap: &mut PingHeap,
    slot: u64,
    timeout: Duration,
) {
    if let Some(entry) = entries.get_mut(&slot) {
        entry.generation = entry.generation.wrapping_add(1);
        let deadline = match entry.awaiting {
            Some((sent_at, _)) => sent_at + timeout,
            None => entry.next_ping,
        };
        heap.push(Reverse((deadline, slot, entry.generation)));
    }
}

/// Rebuild the ping heap when stale entries from closed sessions dominate it, bounding memory
/// after long connection churn while keeping one live deadline per tracked session.
fn compact_ping_heap_if_needed(
    entries: &FastHashMap<u64, PingEntry>,
    heap: &mut PingHeap,
    timeout: Duration,
) {
    if heap.len() <= entries.len().saturating_mul(2).saturating_add(1024) {
        return;
    }
    let mut compacted = BinaryHeap::with_capacity(entries.len());
    for (&slot, entry) in entries {
        let deadline = match entry.awaiting {
            Some((sent_at, _)) => sent_at + timeout,
            None => entry.next_ping,
        };
        compacted.push(Reverse((deadline, slot, entry.generation)));
    }
    *heap = compacted;
}

fn handle_ping_command(
    command: PingCommand,
    entries: &mut FastHashMap<u64, PingEntry>,
    heap: &mut PingHeap,
    interval: Duration,
    timeout: Duration,
) {
    match command {
        PingCommand::Register { slot, session } => {
            entries.insert(
                slot,
                PingEntry {
                    session,
                    next_ping: Instant::now() + interval,
                    awaiting: None,
                    generation: 0,
                },
            );
            schedule_ping(entries, heap, slot, timeout);
        }
        PingCommand::Remove { slot } => {
            entries.remove(&slot);
            compact_ping_heap_if_needed(entries, heap, timeout);
        }
    }
}

/// One shared task per server that sends Engine.IO pings and detects ping timeouts for every
/// session (instead of one tokio task and timer per connection). Deadlines live in a binary
/// heap keyed by integer slots, so register/remove/ping are O(log N), scheduling performs no
/// allocation, and idle sessions cost no task or wakeup.
pub(crate) async fn run_ping_driver(
    mut rx: mpsc::UnboundedReceiver<PingCommand>,
    interval: Duration,
    timeout: Duration,
) {
    let mut entries: FastHashMap<u64, PingEntry> = FastHashMap::default();
    let mut heap: PingHeap = BinaryHeap::new();
    loop {
        let now = Instant::now();
        // Process every due event before waiting again.
        if let Some(&Reverse((deadline, _, _))) = heap.peek()
            && deadline <= now
        {
            let Reverse((_, slot, generation)) = heap.pop().expect("peeked heap is non-empty");
            let Some(entry) = entries.get_mut(&slot) else {
                continue;
            };
            if entry.generation != generation {
                continue;
            }
            let Some(session) = entry.session.upgrade() else {
                entries.remove(&slot);
                continue;
            };
            if session.is_closed() {
                entries.remove(&slot);
                continue;
            }
            if let Some((sent_at, seq)) = entry.awaiting {
                let current_now = Instant::now();
                if session.pong_seq.load(Ordering::Acquire) != seq {
                    // Pong arrived: schedule the next ping relative to the original ping time
                    // so the ping period stays stable.
                    entry.awaiting = None;
                    entry.next_ping = sent_at + interval;
                } else if current_now.duration_since(sent_at) >= timeout {
                    tracing::debug!(sid = %session.sid, "ping timeout");
                    session.close("ping timeout");
                    entries.remove(&slot);
                    continue;
                }
            } else if !session.is_closed() {
                let seq = session.pong_seq.load(Ordering::Acquire);
                session.send(EnginePacket::Ping(None));
                entry.awaiting = Some((Instant::now(), seq));
            }
            schedule_ping(&mut entries, &mut heap, slot, timeout);
            continue;
        }

        let next_deadline = heap.peek().map(|Reverse((deadline, ..))| *deadline);
        let mut received = None;
        if let Some(deadline) = next_deadline {
            tokio::select! {
                biased;
                command = rx.recv() => received = command,
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => {}
            }
        } else {
            received = rx.recv().await;
        }
        if let Some(command) = received {
            handle_ping_command(command, &mut entries, &mut heap, interval, timeout);
        } else if rx.is_closed() {
            break;
        }
        // Batch any additional queued commands non-blocking.
        while let Ok(command) = rx.try_recv() {
            handle_ping_command(command, &mut entries, &mut heap, interval, timeout);
        }
        compact_ping_heap_if_needed(&entries, &mut heap, timeout);
    }
}

/// Current Unix time in milliseconds.
pub(crate) fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_and_decodes_polling_payloads() {
        let packets = vec![
            EnginePacket::Message("2[\"hello\"]".into()),
            EnginePacket::Ping(None),
            EnginePacket::MessageBinary(Bytes::from_static(&[1, 2, 3, 4])),
            EnginePacket::Noop,
        ];
        let payload = encode_payload(&packets);
        assert_eq!(payload, "42[\"hello\"]\x1e2\x1ebAQIDBA==\x1e6");
        let decoded = decode_payload(&payload, 1_000_000).unwrap();
        assert_eq!(decoded, packets);
    }

    #[test]
    fn encodes_and_decodes_ws_frames() {
        let packet = EnginePacket::Message("2[\"foo\"]".into());
        match packet.encode_ws() {
            EngineMessage::Text(text) => {
                assert_eq!(text.as_str(), "42[\"foo\"]");
                assert_eq!(parse_ws_text(text.as_str()).unwrap(), packet);
            }
            _ => panic!("expected text frame"),
        }

        let binary = EnginePacket::MessageBinary(Bytes::from_static(&[1, 2, 3]));
        match binary.encode_ws() {
            EngineMessage::Binary(frame) => {
                assert_eq!(frame.as_ref(), &[1, 2, 3]);
                assert_eq!(parse_ws_binary(&frame).unwrap(), binary);
            }
            _ => panic!("expected binary frame"),
        }
    }

    #[test]
    fn rejects_invalid_payloads() {
        assert!(decode_payload("4ok", 1).is_err());
        assert!(decode_payload("9", 100).is_err());
        assert!(decode_payload("b!!!", 100).is_err());
        assert!(decode_payload("b", 100).is_err());
        assert_eq!(decode_payload("", 100).unwrap(), vec![]);
    }

    #[test]
    fn handles_probe_and_misc_packets() {
        assert_eq!(
            parse_text_packet("2probe").unwrap(),
            EnginePacket::Ping(Some("probe".into()))
        );
        assert_eq!(parse_text_packet("3").unwrap(), EnginePacket::Pong(None));
        assert_eq!(parse_text_packet("5").unwrap(), EnginePacket::Upgrade);
        assert_eq!(parse_text_packet("1").unwrap(), EnginePacket::Close);
    }

    #[test]
    fn ws_writer_drains_in_batches_and_stops_when_closed() {
        let (sender, writer) = WsSender::new(usize::MAX, usize::MAX, Arc::new(Metrics::default()));
        for index in 0..100u8 {
            assert!(sender.push(EngineMessage::Binary(Bytes::from(vec![index]))));
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut batch = Vec::with_capacity(64);
        let first = runtime.block_on(writer.next_batch(&mut batch)).unwrap();
        assert_eq!(first, 64);
        assert_eq!(batch.len(), 64);
        let second = runtime.block_on(writer.next_batch(&mut batch)).unwrap();
        assert_eq!(second, 36);
        // The same buffer was reused for the second batch.
        assert_eq!(batch.len(), 36);
        assert!(sender.is_writable());
        sender.close();
        // Remaining queue was drained; a closed sender refuses new frames.
        assert!(!sender.push(EngineMessage::Binary(Bytes::from_static(&[1]))));
        assert_eq!(runtime.block_on(writer.next_batch(&mut batch)), None);
    }

    #[test]
    fn ws_queue_limit_rejects_data_but_allows_forced_close() {
        let (sender, writer) = WsSender::new(2, usize::MAX, Arc::new(Metrics::default()));
        assert!(sender.push(EngineMessage::Text(Utf8Bytes::from_static("41"))));
        assert!(sender.push(EngineMessage::Text(Utf8Bytes::from_static("42"))));
        assert!(!sender.push(EngineMessage::Text(Utf8Bytes::from_static("43"))));
        assert!(sender.push_force(EngineMessage::Text(Utf8Bytes::from_static("1"))));
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let mut batch = Vec::new();
        assert_eq!(runtime.block_on(writer.next_batch(&mut batch)), Some(3));
    }

    #[tokio::test]
    async fn polling_session_closes_when_outbound_queue_limit_is_reached() {
        let server = crate::server::Server::builder()
            .max_outbound_queue(2)
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        session.send(EnginePacket::Message("one".into()));
        session.send(EnginePacket::Message("two".into()));
        assert!(!session.is_closed());
        session.send(EnginePacket::Message("three".into()));
        assert!(session.is_closed());
    }

    #[tokio::test]
    async fn polling_session_closes_when_outbound_byte_limit_is_reached() {
        let server = crate::server::Server::builder()
            .max_outbound_bytes(16)
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        session.send(EnginePacket::Message("0123456789".into()));
        assert!(!session.is_closed());
        assert_eq!(server.inner.metrics.snapshot().outbound_queue_bytes, 11);
        session.send(EnginePacket::Message("abcdefghij".into()));
        assert!(session.is_closed());
        assert_eq!(server.inner.metrics.snapshot().outbound_queue_bytes, 0);
    }

    #[tokio::test]
    async fn ws_sender_enforces_logical_byte_limit() {
        let metrics = Arc::new(Metrics::default());
        let (sender, _writer) = WsSender::new(10, 8, Arc::clone(&metrics));
        assert!(sender.push(EngineMessage::Text(Utf8Bytes::from_static("12345"))));
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 5);
        assert!(!sender.push(EngineMessage::Text(Utf8Bytes::from_static("1234"))));
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 5);
        assert!(sender.push(EngineMessage::Text(Utf8Bytes::from_static("123"))));
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 8);
    }

    #[tokio::test]
    async fn ws_writer_batches_encoded_frame_with_attachments() {
        let (sender, writer) = WsSender::new(usize::MAX, usize::MAX, Arc::new(Metrics::default()));
        let frame = Utf8Bytes::from("451-[\"bin\",{\"_placeholder\":true,\"num\":0}]");
        let attachments = [Bytes::from_static(&[1, 2]), Bytes::from_static(&[3, 4, 5])];
        assert!(sender.push_encoded(frame.clone(), &attachments));
        let mut batch = Vec::new();
        let count = writer.next_batch(&mut batch).await.unwrap();
        assert_eq!(count, 3);
        match &batch[0] {
            EngineMessage::Text(text) => assert_eq!(text.as_str(), frame.as_str()),
            other => panic!("expected text frame, got {other:?}"),
        }
        assert!(matches!(&batch[1], EngineMessage::Binary(bytes) if bytes.as_ref() == [1, 2]));
        assert!(matches!(&batch[2], EngineMessage::Binary(bytes) if bytes.as_ref() == [3, 4, 5]));
    }

    #[tokio::test]
    async fn ws_writer_is_woken_by_gated_notify_and_batched_push() {
        let (sender, writer) = WsSender::new(usize::MAX, usize::MAX, Arc::new(Metrics::default()));
        let (first_tx, first_rx) = tokio::sync::oneshot::channel();
        let (second_tx, second_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let mut batch = Vec::new();
            let first = writer.next_batch(&mut batch).await.unwrap();
            let _ = first_tx.send((first, batch.len()));
            let second = writer.next_batch(&mut batch).await.unwrap();
            let _ = second_tx.send((second, batch.len()));
        });

        // The writer parks on an empty queue, then `push` must wake it.
        for _ in 0..1000 {
            if sender.inner.queue.lock().unwrap().waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            sender.inner.queue.lock().unwrap().waiting,
            "writer should be parked"
        );
        assert!(sender.push(EngineMessage::Binary(Bytes::from_static(&[1]))));
        let first = tokio::time::timeout(Duration::from_secs(2), first_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first, (1, 1));

        // After draining, the writer parks again; a batched text+attachment push wakes it once
        // for the complete packet.
        for _ in 0..1000 {
            if sender.inner.queue.lock().unwrap().waiting {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(
            sender.inner.queue.lock().unwrap().waiting,
            "writer should park between batches"
        );
        let frame = Utf8Bytes::from("451-[\"bin\",{\"_placeholder\":true,\"num\":0}]");
        assert!(sender.push_encoded(frame, &[Bytes::from_static(&[9, 8])]));
        let second = tokio::time::timeout(Duration::from_secs(2), second_rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second, (2, 2));
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn ws_push_packets_encodes_batch_outside_lock_and_preserves_order() {
        let metrics = Arc::new(Metrics::default());
        let (sender, writer) = WsSender::new(usize::MAX, usize::MAX, Arc::clone(&metrics));
        assert!(sender.push_packets(vec![
            EnginePacket::Message("one".into()),
            EnginePacket::Ping(Some("hi".into())),
            EnginePacket::Noop,
        ]));
        // "4one" (4) + "2hi" (3) + "6" (1)
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 8);
        let mut batch = Vec::new();
        assert_eq!(writer.next_batch(&mut batch).await, Some(3));
        let texts: Vec<&str> = batch
            .iter()
            .map(|message| match message {
                EngineMessage::Text(text) => text.as_str(),
                other => panic!("expected text frame, got {other:?}"),
            })
            .collect();
        assert_eq!(texts, ["4one", "2hi", "6"]);
        sender.close();
        assert!(!sender.push_packets(vec![EnginePacket::Noop]));
    }

    #[tokio::test]
    async fn polling_send_queues_polling_wire_messages() {
        let server = crate::server::Server::builder().build().await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        session.send(EnginePacket::Message("one".into()));
        session.send(EnginePacket::Noop);
        let payload = tokio::time::timeout(Duration::from_secs(2), session.poll())
            .await
            .expect("poll ready")
            .expect("poll payload");
        assert_eq!(payload, "4one\x1e6");
    }

    #[tokio::test]
    async fn ws_fast_path_delivers_through_active_sender_and_close_stops_it() {
        let server = crate::server::Server::builder().build().await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        let (conn, writer) = session.attach_ws();
        let active = session
            .ws_active
            .get()
            .expect("attach_ws publishes active sender");
        assert!(active.same_channel(&conn.sender));
        let encoded = EncodedPacket::new(crate::packet::EncodedFrame::text(
            Utf8Bytes::from("42[\"fast\"]"),
            Vec::new(),
        ));
        session.send_encoded(&encoded);
        let mut batch = Vec::new();
        let count = writer.next_batch(&mut batch).await.unwrap();
        assert_eq!(count, 1);
        assert!(matches!(&batch[0], EngineMessage::Text(text) if text.as_str() == "42[\"fast\"]"));

        session.close("transport close");
        let count = writer.next_batch(&mut batch).await.unwrap();
        assert_eq!(count, 1);
        assert!(matches!(&batch[0], EngineMessage::Text(text) if text.as_str() == "1"));
        assert!(writer.next_batch(&mut batch).await.is_none());
        assert!(
            !active.push_encoded(Utf8Bytes::from("42[\"late\"]"), &[]),
            "closed sender must reject racing fast-path sends"
        );
        session.send(EnginePacket::Message("42[\"ignored\"]".into()));
        assert!(writer.next_batch(&mut batch).await.is_none());
    }

    #[tokio::test]
    async fn shared_ping_driver_pings_and_times_out_sessions() {
        let server = crate::server::Server::builder()
            .ping_interval(Duration::from_millis(50))
            .ping_timeout(Duration::from_millis(120))
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        // Answer the first ping (sent at 50ms): the session must stay open.
        tokio::time::sleep(Duration::from_millis(30)).await;
        session.on_pong();
        tokio::time::sleep(Duration::from_millis(80)).await;
        session.on_pong();
        assert!(
            !session.is_closed(),
            "session answering pongs must stay open"
        );
        // Stop answering: the shared driver must close the session on ping timeout
        // (next ping ~170ms, deadline 120ms later).
        tokio::time::sleep(Duration::from_millis(320)).await;
        assert!(
            session.is_closed(),
            "unresponsive session must be closed by the ping driver"
        );
        assert_eq!(server.engine_session_count(), 0);
    }

    #[tokio::test]
    async fn dropping_a_poll_waiter_frees_the_session_for_the_next_poll() {
        let server = crate::server::Server::builder()
            .ping_interval(Duration::from_secs(30))
            .ping_timeout(Duration::from_secs(30))
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());

        let waiter_task = {
            let session = Arc::clone(&session);
            tokio::spawn(async move { session.poll().await })
        };
        // Wait until the GET has installed its waiter on the session.
        for _ in 0..100 {
            if session.state.lock().unwrap().poll_waiter.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(session.state.lock().unwrap().poll_waiter.is_some());
        // Dropping the GET future (client disconnected mid-poll) must release the waiter.
        waiter_task.abort();
        let _ = waiter_task.await;
        assert!(
            session.state.lock().unwrap().poll_waiter.is_none(),
            "cancelled poll must clear its waiter"
        );

        // The packet sent while no GET is waiting stays queued for the next poll.
        session.send(EnginePacket::Message("2[\"queued\"]".into()));
        let payload = session.poll().await.unwrap();
        assert!(
            payload.contains("42[\"queued\"]"),
            "unexpected payload: {payload}"
        );

        // And a fresh poll can still wait (not stuck reporting an overlapping poll).
        let timed_out = tokio::time::timeout(Duration::from_millis(40), session.poll()).await;
        assert!(timed_out.is_err(), "second poll should wait, not fail");
        session.close("test finished");
    }

    #[tokio::test]
    async fn pending_poll_is_woken_by_queued_sends_and_close() {
        let server = crate::server::Server::builder()
            .ping_interval(Duration::from_secs(30))
            .ping_timeout(Duration::from_secs(30))
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());

        // Queue before polling: all packets are returned in one payload.
        session.send(EnginePacket::Message("2[\"one\"]".into()));
        session.send(EnginePacket::Message("2[\"two\"]".into()));
        let payload = session.poll().await.unwrap();
        assert!(
            payload.contains("42[\"one\"]"),
            "unexpected payload: {payload}"
        );
        assert!(
            payload.contains("42[\"two\"]"),
            "unexpected payload: {payload}"
        );

        // A pending GET is woken directly by `send` without any per-poll channel.
        let waiter = {
            let session = Arc::clone(&session);
            tokio::spawn(async move { session.poll().await })
        };
        for _ in 0..100 {
            if session.state.lock().unwrap().poll_waiter.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(session.state.lock().unwrap().poll_waiter.is_some());
        session.send(EnginePacket::Message("2[\"wake\"]".into()));
        let payload = tokio::time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("poll should wake")
            .unwrap()
            .unwrap();
        assert!(
            payload.contains("42[\"wake\"]"),
            "unexpected payload: {payload}"
        );

        // Closing while a GET is pending wakes it with the close packet.
        let waiter = {
            let session = Arc::clone(&session);
            tokio::spawn(async move { session.poll().await })
        };
        for _ in 0..100 {
            if session.state.lock().unwrap().poll_waiter.is_some() {
                break;
            }
            tokio::task::yield_now().await;
        }
        session.close("test close");
        let payload = tokio::time::timeout(Duration::from_millis(500), waiter)
            .await
            .expect("poll should wake on close")
            .unwrap()
            .unwrap();
        assert_eq!(payload, "1");
        assert!(session.is_closed());
    }

    #[tokio::test]
    async fn graceful_close_without_a_poll_flushes_on_the_next_poll() {
        let server = crate::server::Server::builder()
            .ping_interval(Duration::from_secs(30))
            .ping_timeout(Duration::from_secs(30))
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        session.send(EnginePacket::Message("2[\"bye\"]".into()));
        session.close_gracefully("test graceful");
        assert!(session.is_closed());
        let payload = session.poll().await.unwrap();
        assert!(
            payload.contains("42[\"bye\"]"),
            "unexpected payload: {payload}"
        );
        assert_eq!(payload.rsplit('\x1e').next(), Some("1"));
        assert_eq!(server.engine_session_count(), 0);
    }

    fn text_recovery_packet(frame: &'static str) -> EncodedPacket {
        EncodedPacket::new(crate::packet::EncodedFrame::text(
            Utf8Bytes::from_static(frame),
            Vec::new(),
        ))
    }

    #[tokio::test]
    async fn recovery_replay_polling_budget_is_atomic_and_counts_connect_frames() {
        let server = crate::server::Server::builder()
            .max_outbound_queue(3)
            .max_outbound_bytes(1024)
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        let connect = text_recovery_packet("40{\"sid\":\"restored\"}");
        let missed = vec![
            text_recovery_packet("42[\"ev\",1]"),
            text_recovery_packet("42[\"ev\",2]"),
        ];

        // Existing queued frame leaves room for 2 replay frames but not connect + 2 missed.
        session.send(EnginePacket::Message("2[\"queued\"]".into()));
        assert!(!session.enqueue_recovery_replay(&connect, &missed, 4));
        assert_eq!(server.inner.metrics.snapshot().dropped_outbound, 0);
        assert!(!session.is_closed());
        let payload = session.poll().await.unwrap();
        assert!(
            payload.contains("42[\"queued\"]"),
            "unexpected payload: {payload}"
        );
        assert!(
            !payload.contains("restored"),
            "partial replay leaked: {payload}"
        );

        // Replay packet budget includes the CONNECT frame plus every missed packet.
        assert!(!session.enqueue_recovery_replay(&connect, &missed, 2));
        assert!(!session.is_closed());
        assert_eq!(server.inner.metrics.snapshot().outbound_queue_bytes, 0);

        // Exactly enough packet budget and queue room accepts the whole bundle.
        assert!(session.enqueue_recovery_replay(&connect, &missed, 3));
        let payload = session.poll().await.unwrap();
        let frames: Vec<_> = payload.split('\x1e').collect();
        assert_eq!(frames.len(), 3, "unexpected payload: {payload}");
        assert!(frames[0].contains("restored"));
        assert!(frames[1].contains("42[\"ev\",1]"));
        assert!(frames[2].contains("42[\"ev\",2]"));
        assert_eq!(server.inner.metrics.snapshot().outbound_queue_bytes, 0);

        session.close("test finished");
        server.close().await;
    }

    #[tokio::test]
    async fn recovery_replay_polling_bytes_use_base64_expanded_attachment_size() {
        let connect = text_recovery_packet("40{\"sid\":\"restored\"}");
        let missed = vec![EncodedPacket::new(crate::packet::EncodedFrame::text(
            Utf8Bytes::from_static("451-[\"bin\",{\"_placeholder\":true,\"num\":0}]"),
            vec![Bytes::from(vec![0u8; 16])],
        ))];
        // Polling wire bytes are larger than the raw WebSocket bytes because the attachment
        // is serialized as a Base64 `b...` packet.
        let polling_bytes =
            encoded_polling_requirements(&connect).1 + encoded_polling_requirements(&missed[0]).1;
        let ws_bytes = encoded_ws_requirements(&connect).1 + encoded_ws_requirements(&missed[0]).1;
        assert!(
            polling_bytes > ws_bytes,
            "polling {polling_bytes} must exceed websocket {ws_bytes}"
        );

        // One byte below the Base64-expanded total must be rejected without closing.
        let tight = crate::server::Server::builder()
            .max_outbound_queue(4)
            .max_outbound_bytes(polling_bytes - 1)
            .build()
            .await;
        let tight_session = tight
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        assert!(!tight_session.enqueue_recovery_replay(&connect, &missed, 4));
        assert!(!tight_session.is_closed());
        assert_eq!(tight.inner.metrics.snapshot().outbound_queue_bytes, 0);
        assert_eq!(tight.inner.metrics.snapshot().dropped_outbound, 0);

        let roomy = crate::server::Server::builder()
            .max_outbound_queue(4)
            .max_outbound_bytes(polling_bytes)
            .build()
            .await;
        let roomy_session = roomy
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        assert!(roomy_session.enqueue_recovery_replay(&connect, &missed, 4));
        assert_eq!(
            roomy.inner.metrics.snapshot().outbound_queue_bytes,
            polling_bytes as u64
        );
        let payload = roomy_session.poll().await.unwrap();
        assert_eq!(
            payload.split('\x1e').count(),
            3,
            "unexpected payload: {payload}"
        );
        roomy_session.close("test finished");
        tight.close().await;
        roomy.close().await;
    }

    #[tokio::test]
    async fn recovery_replay_ws_bundle_is_all_or_nothing() {
        let server = crate::server::Server::builder()
            .max_outbound_queue(2)
            .max_outbound_bytes(1024)
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        let (_conn, writer) = session.attach_ws();
        let active = session.ws_active.get().expect("active ws sender");
        let connect = text_recovery_packet("40{\"sid\":\"restored\"}");
        let missed = vec![
            text_recovery_packet("42[\"ev\",1]"),
            text_recovery_packet("42[\"ev\",2]"),
        ];

        // CONNECT + 2 missed = 3 frames, larger than the 2-frame WebSocket queue.
        assert!(!session.enqueue_recovery_replay(&connect, &missed, 8));
        assert_eq!(active.inner.queue.lock().unwrap().frames.len(), 0);
        assert!(!session.is_closed());
        assert_eq!(server.inner.metrics.snapshot().dropped_outbound, 0);

        // The replay packet budget also counts the recovered CONNECT frame.
        assert!(!session.enqueue_recovery_replay(&connect, &missed[..1], 1));
        assert_eq!(active.inner.queue.lock().unwrap().frames.len(), 0);

        assert!(session.enqueue_recovery_replay(&connect, &missed[..1], 2));
        assert_eq!(active.inner.queue.lock().unwrap().frames.len(), 2);
        let mut batch = Vec::new();
        let count = writer.next_batch(&mut batch).await.unwrap();
        assert_eq!(count, 2);
        assert!(
            matches!(&batch[0], EngineMessage::Text(text) if text.as_str().contains("restored"))
        );
        assert!(
            matches!(&batch[1], EngineMessage::Text(text) if text.as_str().contains("42[\"ev\",1]"))
        );
        session.close("test finished");
        server.close().await;
    }

    #[test]
    fn dispatches_polling_messages_without_copying() {
        let payload = "42[\"a\",1]\x1e2\x1ebAQID";
        let mut messages = Vec::new();
        let mut others = 0;
        for_each_polling_message(
            payload,
            1_000,
            |message| messages.push(message.to_owned()),
            |_| others += 1,
        )
        .unwrap();
        assert_eq!(messages, vec!["2[\"a\",1]"]);
        assert_eq!(others, 2);
    }

    #[test]
    fn polling_single_encoded_frames_share_bytes_without_copy() {
        let frame = Utf8Bytes::from("42[\"ev\",\"payload\"]");
        let frame_ptr = frame.as_str().as_ptr();
        let mut queue = VecDeque::from([EnginePacket::EncodedMessage(frame)]);
        let payload = drain_queue_payload(&mut queue, false, false);
        match payload {
            PollPayload::Single(bytes) => {
                assert_eq!(bytes.as_ref(), b"42[\"ev\",\"payload\"]");
                assert_eq!(bytes.as_ptr(), frame_ptr, "frame bytes must not be copied");
            }
            other => panic!("expected shared single body, got {other:?}"),
        }
        assert!(queue.is_empty());

        // Below the threshold a cached binary packet still uses the compact inline path.
        let small: Arc<str> = Arc::from("bAQID");
        let mut queue = VecDeque::from([EnginePacket::EncodedBinary(small)]);
        match drain_queue_payload(&mut queue, false, false) {
            PollPayload::Inline(text) => assert_eq!(text, "bAQID"),
            other => panic!("expected inline small binary body, got {other:?}"),
        }

        // A large cached binary packet is returned without copying its UTF-8 buffer.
        let large_text = format!("b{}", "A".repeat(POLL_CHUNK_THRESHOLD));
        let binary: Arc<str> = Arc::from(large_text.as_str());
        let binary_ptr = binary.as_ptr();
        let mut queue = VecDeque::from([EnginePacket::EncodedBinary(binary)]);
        match drain_queue_payload(&mut queue, false, false) {
            PollPayload::Single(bytes) => {
                assert_eq!(bytes.as_ref(), large_text.as_bytes());
                assert_eq!(
                    bytes.as_ptr(),
                    binary_ptr,
                    "cached base64 text must not be copied"
                );
            }
            other => panic!("expected shared binary body, got {other:?}"),
        }
    }

    #[test]
    fn polling_large_multi_packet_payload_streams_shared_chunks_exactly() {
        let long = "x".repeat(POLL_CHUNK_THRESHOLD);
        let large_frame = Utf8Bytes::from(format!("42[\"a\",\"{long}\"]"));
        let large_ptr = large_frame.as_str().as_ptr();
        let packets = vec![
            EnginePacket::EncodedMessage(large_frame),
            EnginePacket::EncodedMessage(Utf8Bytes::from("42[\"b\",1]")),
            EnginePacket::EncodedBinary(Arc::from("bAQID")),
            EnginePacket::Message("tail".to_owned()),
            EnginePacket::MessageBinary(Bytes::from_static(&[0, 1, 2, 255])),
        ];
        let expected = encode_payload(&packets);
        let mut queue: VecDeque<EnginePacket> = packets.into_iter().collect();
        let payload = drain_queue_payload(&mut queue, true, true);
        let expected_length = format!("{expected}\x1e6\x1e1").len();
        assert_eq!(payload.content_length(), expected_length);
        match payload {
            PollPayload::Chunks(chunks) => {
                // Large frames stay zero-copy shared chunks; all small prefixes/separators and
                // small frames are aggregated into a compact owned tail chunk.
                assert!(
                    chunks.len() <= 3,
                    "expected aggregated chunks, got {}",
                    chunks.len()
                );
                assert_eq!(chunks[0].as_ptr(), large_ptr);
                let joined: String = chunks
                    .iter()
                    .map(|chunk| std::str::from_utf8(chunk).unwrap())
                    .collect();
                assert_eq!(joined, format!("{expected}\x1e6\x1e1"));
            }
            other => panic!("expected chunked body, got {other:?}"),
        }

        // Many small frames aggregate into bounded ~16 KiB owned chunks instead of 2-3
        // allocations per packet.
        let small = vec![
            EnginePacket::EncodedMessage(Utf8Bytes::from(
                "42[\"stream\",\"0123456789abcdefghijklmnopqrstuvwxyz\"]",
            ));
            2_000
        ];
        let expected = encode_payload(&small);
        let mut queue: VecDeque<EnginePacket> = small.into_iter().collect();
        let payload = drain_queue_payload(&mut queue, false, false);
        match payload {
            PollPayload::Chunks(chunks) => {
                assert!(
                    chunks.len() < 40,
                    "small frames should aggregate: {}",
                    chunks.len()
                );
                assert!(
                    chunks
                        .iter()
                        .all(|chunk| chunk.len() <= POLL_AGGREGATE_LIMIT + 64),
                    "aggregated chunks should stay near the target size"
                );
                let joined: String = chunks
                    .iter()
                    .map(|chunk| std::str::from_utf8(chunk).unwrap())
                    .collect();
                assert_eq!(joined, expected);
            }
            other => panic!("expected chunked body, got {other:?}"),
        }
    }

    #[test]
    fn ws_encoded_binary_conversion_shares_the_utf8_buffer() {
        let text: Arc<str> = Arc::from("bAQIDBAUGBwg=");
        let ptr = text.as_ptr();
        let packet = EnginePacket::EncodedBinary(Arc::clone(&text));
        match packet.encode_ws() {
            EngineMessage::Text(utf8) => {
                assert_eq!(utf8.as_str(), text.as_ref());
                assert_eq!(
                    utf8.as_str().as_ptr(),
                    ptr,
                    "EncodedBinary must not copy into a new string"
                );
            }
            other => panic!("expected text WS message, got {other:?}"),
        }
    }

    #[test]
    fn ping_heap_compaction_bounds_stale_entries_and_keeps_live_deadlines() {
        use crate::util::FastHashMap;
        let timeout = Duration::from_secs(5);
        let now = Instant::now();

        // Stale heap entries from many removed sessions are dropped when rebuilding.
        let mut entries: FastHashMap<u64, PingEntry> = crate::util::FastHashMap::default();
        let mut heap: PingHeap = BinaryHeap::new();
        for slot in 0..5_000u64 {
            heap.push(Reverse((now + Duration::from_secs(60), slot, 7)));
        }
        for slot in 100..105u64 {
            entries.insert(
                slot,
                PingEntry {
                    session: Weak::new(),
                    next_ping: now + Duration::from_secs(30),
                    awaiting: None,
                    generation: 42,
                },
            );
            heap.push(Reverse((now + Duration::from_secs(30), slot, 42)));
        }
        compact_ping_heap_if_needed(&entries, &mut heap, timeout);
        assert_eq!(heap.len(), entries.len());
        let compacted: Vec<_> = heap.iter().copied().collect();
        for slot in 100..105u64 {
            assert!(
                compacted
                    .iter()
                    .any(|Reverse((_, entry_slot, generation))| *entry_slot == slot
                        && *generation == 42),
                "live heap entry for slot {slot} should survive compaction"
            );
        }

        // Repeated churn via the Remove path keeps the heap at or below the slack bound.
        let mut entries: FastHashMap<u64, PingEntry> = crate::util::FastHashMap::default();
        let mut heap: PingHeap = BinaryHeap::new();
        for slot in 0..5_000u64 {
            handle_ping_command(
                PingCommand::Register {
                    slot,
                    session: Weak::new(),
                },
                &mut entries,
                &mut heap,
                Duration::from_secs(30),
                timeout,
            );
        }
        for slot in 0..4_800u64 {
            handle_ping_command(
                PingCommand::Remove { slot },
                &mut entries,
                &mut heap,
                Duration::from_secs(30),
                timeout,
            );
        }
        assert!(entries.len() == 200);
        assert!(
            heap.len() <= entries.len() * 2 + 1024,
            "heap must stay bounded after churn: heap={}, live={}",
            heap.len(),
            entries.len()
        );
        assert!(heap.len() < 1500, "stale heap entries were not compacted");
    }

    #[tokio::test]
    async fn poll_payload_returns_shared_body_for_a_single_encoded_packet() {
        let server = crate::server::Server::builder().build().await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        let frame = Utf8Bytes::from("42[\"hello\",1]");
        session.send(EnginePacket::EncodedMessage(frame));
        match session.poll_payload().await.unwrap() {
            PollPayload::Single(bytes) => assert_eq!(bytes.as_ref(), b"42[\"hello\",1]"),
            other => panic!("expected shared single body, got {other:?}"),
        }
        server.close().await;
    }

    #[tokio::test]
    async fn ws_writer_batch_budget_limits_bytes_and_sends_oversized_frame_alone() {
        let (sender, writer) =
            WsSender::new_with_shard(usize::MAX, usize::MAX, Arc::new(Metrics::default()), 0, 8);
        for text in ["aaaa", "bbbb", "cccc"] {
            assert!(sender.push(EngineMessage::Text(Utf8Bytes::from(text))));
        }
        let mut batch = Vec::new();
        assert_eq!(writer.next_batch(&mut batch).await, Some(2));
        assert_eq!(batch.len(), 2);
        assert_eq!(writer.next_batch(&mut batch).await, Some(1));
        assert_eq!(batch.len(), 1);

        // A frame larger than the whole budget is still sent alone (never starves).
        assert!(sender.push(EngineMessage::Text(Utf8Bytes::from("0123456789abcdef"))));
        assert_eq!(writer.next_batch(&mut batch).await, Some(1));
        assert!(
            matches!(&batch[0], EngineMessage::Text(text) if text.as_str() == "0123456789abcdef")
        );
        sender.close();
    }

    #[tokio::test]
    async fn upgrade_transfers_polling_backlog_once_and_rejects_duplicate_upgrades() {
        let server = crate::server::Server::builder().build().await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        session.send(EnginePacket::Message("one".into()));
        session.send(EnginePacket::Noop);

        let (conn, writer) = session
            .attach_upgrade_ws()
            .expect("first upgrade transport attaches");
        assert!(
            session.attach_upgrade_ws().is_none(),
            "a second concurrent upgrade must be rejected"
        );
        session.on_ws_packet(&conn, EnginePacket::Upgrade);

        let mut batch = Vec::new();
        assert_eq!(writer.next_batch(&mut batch).await, Some(2));
        let texts: Vec<String> = batch
            .iter()
            .map(|message| match message {
                EngineMessage::Text(text) => text.as_str().to_owned(),
                other => panic!("unexpected message {other:?}"),
            })
            .collect();
        assert_eq!(texts, ["4one", "6"]);
        assert_eq!(server.metrics().outbound_queue_bytes, 0);

        // After upgrade, sends go directly to the WebSocket writer.
        session.send(EnginePacket::Message("two".into()));
        assert_eq!(writer.next_batch(&mut batch).await, Some(1));
        assert_eq!(batch.len(), 1);
        assert!(
            matches!(&batch[0], EngineMessage::Text(text) if text.as_str() == "4two"),
            "{batch:?}"
        );
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        server.close().await;
    }

    #[tokio::test]
    async fn upgrade_probe_wakes_polling_and_dead_upgrade_transport_can_retry() {
        let server = crate::server::Server::builder().build().await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());

        // A polling GET waits while the upgrade probe is in flight.
        let poll_session = Arc::clone(&session);
        let poll_task = tokio::spawn(async move { poll_session.poll_payload().await });
        tokio::task::yield_now().await;

        let (probe_conn, probe_writer) = session.attach_upgrade_ws().expect("probe attach");
        session.on_ws_packet(&probe_conn, EnginePacket::Ping(Some("probe".into())));
        let mut batch = Vec::new();
        assert_eq!(probe_writer.next_batch(&mut batch).await, Some(1));
        assert!(
            matches!(&batch[0], EngineMessage::Text(text) if text.as_str() == "3probe"),
            "{batch:?}"
        );
        // The pending long-poll resolves with a NOOP so the client can close polling cleanly.
        let polled = tokio::time::timeout(Duration::from_secs(1), poll_task)
            .await
            .expect("poll timed out")
            .unwrap()
            .unwrap()
            .into_string();
        assert_eq!(polled, "6");

        // The probing WebSocket dies before sending UPGRADE: the session stays alive and a
        // fresh upgrade attempt is allowed.
        session.on_ws_closed(&probe_conn);
        assert!(!session.is_closed());
        let (conn, writer) = session
            .attach_upgrade_ws()
            .expect("retry after dead probe transport");
        session.on_ws_packet(&conn, EnginePacket::Upgrade);
        assert!(!session.is_closed());
        assert_eq!(server.metrics().ws_upgrades, 1);

        // Closing the old probe connection again must not tear down the active socket.
        session.on_ws_closed(&probe_conn);
        assert!(!session.is_closed());
        // Closing the active WebSocket closes the session.
        session.on_ws_closed(&conn);
        assert!(session.is_closed());
        assert_eq!(server.engine_session_count(), 0);
        let _ = writer;
        server.close().await;
    }

    #[tokio::test]
    async fn graceful_close_on_websocket_flushes_backlog_and_close_past_queue_limits() {
        let server = crate::server::Server::builder()
            .max_outbound_queue(2)
            .build()
            .await;
        let session = server
            .inner
            .create_engine_session(crate::arg::Handshake::default());
        let (conn, writer) = session.attach_ws();
        session.send(EnginePacket::Message("a".into()));
        session.send(EnginePacket::Message("b".into()));
        // Queue is at capacity: the sender reports no room for further frames.
        assert!(!conn.sender.is_writable());
        assert_eq!(conn.sender.inner.backlog.load(Ordering::Acquire), 2);

        // Graceful close must still flush the two queued frames plus the Close packet.
        session.close_gracefully("server shutdown");
        assert!(session.is_closed());
        let mut batch = Vec::new();
        let mut all = Vec::new();
        while let Some(count) = writer.next_batch(&mut batch).await {
            assert!(count > 0);
            all.append(&mut batch);
        }
        let texts: Vec<String> = all
            .iter()
            .map(|message| match message {
                EngineMessage::Text(text) => text.as_str().to_owned(),
                other => panic!("unexpected message {other:?}"),
            })
            .collect();
        assert_eq!(texts, ["4a", "4b", "1"]);
        assert_eq!(server.metrics().outbound_queue_bytes, 0);
        // The writer terminates after draining the closed sender.
        assert_eq!(writer.next_batch(&mut batch).await, None);
        assert_eq!(server.engine_session_count(), 0);
        server.close().await;
    }
}
