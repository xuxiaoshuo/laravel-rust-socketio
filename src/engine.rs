//! Engine.IO protocol v4 packets, payload encoding and session state.
//!
//! Reference: <https://socket.io/docs/v4/engine-io-protocol/>.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use serde::Serialize;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::arg::Handshake;
use crate::client::Client;
use crate::error::Error;
use crate::server::ServerInner;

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
    /// without copying it.
    EncodedMessage(Bytes),
    /// `5` — upgrade completed.
    Upgrade,
    /// `6` — noop, used to end a pending poll cleanly during an upgrade.
    Noop,
}

/// A frame to write on a WebSocket transport.
#[derive(Clone, Debug)]
pub enum EngineMessage {
    /// A text frame (UTF-8 bytes, cheap to clone and share across sockets).
    Text(Bytes),
    /// A binary frame carrying raw attachment bytes.
    Binary(Bytes),
}

impl EngineMessage {
    /// Create a text frame.
    pub fn text(value: impl Into<String>) -> Self {
        EngineMessage::Text(Bytes::from(value.into()))
    }
}

impl EnginePacket {
    /// Encode as a WebSocket frame.
    pub fn encode_ws(&self) -> EngineMessage {
        match self {
            EnginePacket::Open(data) => EngineMessage::Text(Bytes::from(format!("0{data}"))),
            EnginePacket::Close => EngineMessage::Text(Bytes::from_static(b"1")),
            EnginePacket::Ping(data) => {
                EngineMessage::Text(Bytes::from(format!("2{}", data.as_deref().unwrap_or(""))))
            }
            EnginePacket::Pong(data) => {
                EngineMessage::Text(Bytes::from(format!("3{}", data.as_deref().unwrap_or(""))))
            }
            EnginePacket::Message(text) => EngineMessage::Text(Bytes::from(format!("4{text}"))),
            EnginePacket::MessageBinary(bytes) => EngineMessage::Binary(bytes.clone()),
            EnginePacket::EncodedMessage(wire) => EngineMessage::Text(wire.clone()),
            EnginePacket::Upgrade => EngineMessage::Text(Bytes::from_static(b"5")),
            EnginePacket::Noop => EngineMessage::Text(Bytes::from_static(b"6")),
        }
    }

    /// Encode as one entry of an HTTP long-polling payload.
    ///
    /// Binary packets are base64-encoded and prefixed with `b`.
    pub fn encode_polling(&self) -> String {
        match self {
            EnginePacket::MessageBinary(bytes) => format!("b{}", STANDARD.encode(bytes)),
            other => match other.encode_ws() {
                EngineMessage::Text(bytes) => match String::from_utf8(bytes.to_vec()) {
                    Ok(text) => text,
                    Err(_) => unreachable!("text frames are valid UTF-8"),
                },
                EngineMessage::Binary(_) => unreachable!("binary packets are handled above"),
            },
        }
    }
}

/// Encode packets into one HTTP long-polling payload.
pub fn encode_payload(packets: &[EnginePacket]) -> String {
    packets
        .iter()
        .map(EnginePacket::encode_polling)
        .collect::<Vec<_>>()
        .join(&SEPARATOR.to_string())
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
        return Err(Error::Protocol(format!("invalid Engine.IO packet type `{kind}`")));
    };
    let rest = chars.as_str();
    let non_empty = || if rest.is_empty() { None } else { Some(rest.to_owned()) };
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

#[derive(Serialize)]
struct OpenData<'a> {
    sid: &'a str,
    upgrades: &'a [&'a str],
    #[serde(rename = "pingInterval")]
    ping_interval: u64,
    #[serde(rename = "pingTimeout")]
    ping_timeout: u64,
    #[serde(rename = "maxPayload")]
    max_payload: usize,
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

/// Sender half of a WebSocket writer queue together with its backlog counter.
#[derive(Clone)]
struct WsSender {
    tx: mpsc::UnboundedSender<EngineMessage>,
    /// Number of messages queued but not yet taken by the writer task.
    backlog: Arc<AtomicUsize>,
}

impl WsSender {
    fn new() -> (Self, mpsc::UnboundedReceiver<EngineMessage>) {
        let (tx, rx) = mpsc::unbounded_channel();
        (
            Self {
                tx,
                backlog: Arc::new(AtomicUsize::new(0)),
            },
            rx,
        )
    }

    fn push(&self, message: EngineMessage) -> bool {
        self.backlog.fetch_add(1, Ordering::AcqRel);
        if self.tx.send(message).is_err() {
            self.backlog.fetch_sub(1, Ordering::AcqRel);
            return false;
        }
        true
    }

    fn same_channel(&self, other: &WsSender) -> bool {
        self.tx.same_channel(&other.tx)
    }

    fn is_writable(&self) -> bool {
        self.backlog.load(Ordering::Acquire) < WS_WRITABLE_BACKLOG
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

    /// Shared backlog counter, decremented by the writer task as it drains frames.
    pub(crate) fn backlog(&self) -> Arc<AtomicUsize> {
        Arc::clone(&self.sender.backlog)
    }
}

struct SessionState {
    queue: VecDeque<EnginePacket>,
    poll_waiter: Option<oneshot::Sender<Vec<EnginePacket>>>,
    upgrade_tx: Option<WsSender>,
    ws_tx: Option<WsSender>,
    /// Set by [`EngineSession::close_gracefully`] while queued packets (for example a
    /// `CONNECT_ERROR`) still have to be picked up by the next polling `GET`.
    graceful: Option<&'static str>,
}

/// One Engine.IO connection (an HTTP long-polling session that may upgrade to WebSocket, or
/// a WebSocket-only session).
pub(crate) struct EngineSession {
    pub sid: String,
    server: Weak<ServerInner>,
    state: Mutex<SessionState>,
    closed: AtomicBool,
    pong_notify: Notify,
    pong_seq: AtomicU64,
    post_active: AtomicBool,
    /// The Socket.IO multiplexer living on this Engine.IO connection.
    pub client: Arc<Client>,
    /// Handshake information captured from the opening HTTP request.
    pub handshake: Mutex<Handshake>,
}

impl EngineSession {
    /// Create a session in polling mode. Call [`EngineSession::start_ping`] after inserting
    /// it into the server's session table.
    pub(crate) fn new(server: &Arc<ServerInner>, handshake: Handshake) -> Arc<Self> {
        let sid = crate::util::random_id(16);
        Arc::new_cyclic(|weak| EngineSession {
            sid: sid.clone(),
            server: Arc::downgrade(server),
            state: Mutex::new(SessionState {
                queue: VecDeque::new(),
                poll_waiter: None,
                upgrade_tx: None,
                ws_tx: None,
                graceful: None,
            }),
            closed: AtomicBool::new(false),
            pong_notify: Notify::new(),
            pong_seq: AtomicU64::new(0),
            post_active: AtomicBool::new(false),
            client: Arc::new(Client::new(weak.clone())),
            handshake: Mutex::new(handshake),
        })
    }

    pub(crate) fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.upgrade()
    }

    /// A snapshot of the handshake information (headers, query, address...) of the opening
    /// HTTP request.
    pub fn handshake(&self) -> Handshake {
        self.handshake.lock().expect("handshake poisoned").clone()
    }

    /// Whether the session has been closed.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::SeqCst)
    }

    /// The JSON payload of the Engine.IO `open` packet.
    pub fn open_data(&self) -> String {
        let Some(server) = self.server() else {
            return String::new();
        };
        let options = &server.opts;
        let data = OpenData {
            sid: &self.sid,
            upgrades: &["websocket"],
            ping_interval: options.ping_interval.as_millis() as u64,
            ping_timeout: options.ping_timeout.as_millis() as u64,
            max_payload: options.max_payload,
        };
        serde_json::to_string(&data).unwrap_or_else(|_| "{}".into())
    }

    /// Queue a packet for the client.
    ///
    /// On WebSocket it is written immediately; on long-polling it completes a waiting `GET`
    /// or is buffered until the next one.
    pub fn send(self: &Arc<Self>, packet: EnginePacket) {
        if self.is_closed() {
            return;
        }
        let mut failed = false;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if let Some(ws_tx) = state.ws_tx.as_ref() {
                if !ws_tx.push(packet.encode_ws()) {
                    failed = true;
                }
            } else if let Some(waiter) = state.poll_waiter.take() {
                let _ = waiter.send(vec![packet]);
            } else {
                state.queue.push_back(packet);
            }
        }
        if failed {
            self.close("transport close");
        }
    }

    /// Whether `volatile` packets can be written right now: a WebSocket is attached with
    /// room in its write queue, or a polling `GET` is waiting.
    pub fn is_writable(&self) -> bool {
        let state = self.state.lock().expect("engine session poisoned");
        state.ws_tx.as_ref().is_some_and(WsSender::is_writable)
            || (state.upgrade_tx.is_none() && state.poll_waiter.is_some())
    }

    /// Wait for the next long-polling payload.
    pub async fn poll(self: &Arc<Self>) -> Result<String, PollError> {
        let rx = {
            let mut state = self.state.lock().expect("engine session poisoned");
            if let Some(reason) = state.graceful.take() {
                // The session was closed gracefully with packets still queued: hand them
                // over (followed by the close packet) and finish the teardown.
                let mut packets: Vec<EnginePacket> = state.queue.drain(..).collect();
                packets.push(EnginePacket::Close);
                drop(state);
                self.teardown(reason);
                return Ok(encode_payload(&packets));
            }
            if self.is_closed() {
                return Err(PollError::Closed);
            }
            if !state.queue.is_empty() {
                let packets: Vec<EnginePacket> = state.queue.drain(..).collect();
                drop(state);
                return Ok(encode_payload(&packets));
            }
            if state.ws_tx.is_some() {
                return Err(PollError::Closed);
            }
            if state.poll_waiter.is_some() {
                return Err(PollError::Overlap);
            }
            let (tx, rx) = oneshot::channel();
            state.poll_waiter = Some(tx);
            rx
        };

        let timeout = self
            .server()
            .map(|server| server.opts.ping_interval + server.opts.ping_timeout)
            .unwrap_or(Duration::from_secs(45));

        match tokio::time::timeout(timeout, rx).await {
            Ok(Ok(packets)) => Ok(encode_payload(&packets)),
            Ok(Err(_)) => Err(PollError::Closed),
            Err(_) => {
                // Nothing arrived within pingInterval + pingTimeout (this should be rare,
                // since the ping loop writes every pingInterval). Clear our waiter, if it is
                // still there, and answer with a noop so the client polls again.
                let mut state = self.state.lock().expect("engine session poisoned");
                state.poll_waiter = None;
                Ok("6".to_owned())
            }
        }
    }

    /// Mark the start of a polling `POST`. Returns `false` when another `POST` is in flight.
    pub fn begin_post(&self) -> bool {
        !self.post_active.swap(true, Ordering::SeqCst)
    }

    /// Mark the end of a polling `POST`.
    pub fn end_post(&self) {
        self.post_active.store(false, Ordering::SeqCst);
    }

    /// Attach a WebSocket as the session transport (WebSocket-only connections).
    pub(crate) fn attach_ws(&self) -> (WsConn, mpsc::UnboundedReceiver<EngineMessage>) {
        let (sender, rx) = WsSender::new();
        let mut state = self.state.lock().expect("engine session poisoned");
        // Flush anything queued before the socket was attached.
        let queued: Vec<EnginePacket> = state.queue.drain(..).collect();
        for packet in queued {
            let _ = sender.push(packet.encode_ws());
        }
        state.ws_tx = Some(sender.clone());
        (WsConn { sender }, rx)
    }

    /// Attach a WebSocket that is probing an upgrade from long-polling.
    ///
    /// Returns `None` when the session already uses a WebSocket (the protocol allows one).
    pub(crate) fn attach_upgrade_ws(&self) -> Option<(WsConn, mpsc::UnboundedReceiver<EngineMessage>)> {
        let mut state = self.state.lock().expect("engine session poisoned");
        if state.ws_tx.is_some() || state.upgrade_tx.is_some() || self.is_closed() {
            return None;
        }
        let (sender, rx) = WsSender::new();
        state.upgrade_tx = Some(sender.clone());
        Some((WsConn { sender }, rx))
    }

    fn upgrade_tx_matches(&self, conn: &WsConn) -> bool {
        let state = self.state.lock().expect("engine session poisoned");
        state
            .upgrade_tx
            .as_ref()
            .is_some_and(|sender| sender.same_channel(&conn.sender))
    }

    /// Handle a packet received on a WebSocket (either the active transport or an upgrade
    /// probe).
    pub(crate) fn on_ws_packet(self: &Arc<Self>, conn: &WsConn, packet: EnginePacket) {
        match packet {
            EnginePacket::Ping(Some(data)) if data == "probe" => {
                // The client probes the WebSocket before upgrading: answer 3probe and end a
                // pending polling GET with a noop so the polling transport pauses cleanly.
                if self.upgrade_tx_matches(conn) {
                    conn.send(EnginePacket::Pong(Some("probe".into())).encode_ws());
                    let waiter = self
                        .state
                        .lock()
                        .expect("engine session poisoned")
                        .poll_waiter
                        .take();
                    if let Some(waiter) = waiter {
                        let _ = waiter.send(vec![EnginePacket::Noop]);
                    }
                }
            }
            EnginePacket::Upgrade => {
                let mut state = self.state.lock().expect("engine session poisoned");
                if state
                    .upgrade_tx
                    .as_ref()
                    .is_some_and(|sender| sender.same_channel(&conn.sender))
                {
                    state.ws_tx = state.upgrade_tx.take();
                    let queued: Vec<EnginePacket> = state.queue.drain(..).collect();
                    if let Some(ws_tx) = state.ws_tx.as_ref() {
                        for packet in queued {
                            let _ = ws_tx.push(packet.encode_ws());
                        }
                    }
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
        let active = {
            let mut state = self.state.lock().expect("engine session poisoned");
            if state
                .upgrade_tx
                .as_ref()
                .is_some_and(|sender| sender.same_channel(&conn.sender))
            {
                state.upgrade_tx = None;
                false
            } else if state
                .ws_tx
                .as_ref()
                .is_some_and(|sender| sender.same_channel(&conn.sender))
            {
                state.ws_tx = None;
                true
            } else {
                false
            }
        };
        if active {
            self.close("transport close");
        }
    }

    pub(crate) fn on_pong(&self) {
        self.pong_seq.fetch_add(1, Ordering::SeqCst);
        self.pong_notify.notify_waiters();
    }

    async fn wait_pong(&self, seq_before: u64, timeout: Duration) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.pong_notify.notified();
            if self.pong_seq.load(Ordering::SeqCst) != seq_before {
                return true;
            }
            if tokio::time::timeout_at(deadline, notified).await.is_err() {
                return self.pong_seq.load(Ordering::SeqCst) != seq_before;
            }
        }
    }

    /// Start the heartbeat task (server sends `2`, the client must answer `3` within
    /// `ping_timeout`).
    pub(crate) fn start_ping(self: &Arc<Self>) {
        let Some(server) = self.server() else {
            return;
        };
        let interval = server.opts.ping_interval;
        let timeout = server.opts.ping_timeout;
        let session = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(interval).await;
                if session.is_closed() {
                    break;
                }
                let seq = session.pong_seq.load(Ordering::SeqCst);
                session.send(EnginePacket::Ping(None));
                if !session.wait_pong(seq, timeout).await {
                    if !session.is_closed() {
                        tracing::debug!(sid = %session.sid, "ping timeout");
                        session.close("ping timeout");
                    }
                    break;
                }
            }
        });
    }

    /// Close the session after delivering the packets already queued for the client
    /// (followed by the Engine.IO close packet).
    ///
    /// When a polling `GET` is pending, or when the transport is a WebSocket, the queued
    /// packets are flushed immediately. Otherwise (no pending poll) the session stays
    /// reachable until the client's next `GET` picks the queued packets up.
    pub(crate) fn close_gracefully(self: &Arc<Self>, reason: &'static str) {
        let mut finish_now = false;
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if self.closed.swap(true, Ordering::SeqCst) {
                return;
            }
            self.pong_notify.notify_waiters();
            state.upgrade_tx = None;
            if let Some(ws_tx) = state.ws_tx.take() {
                for packet in state.queue.drain(..) {
                    let _ = ws_tx.push(packet.encode_ws());
                }
                let _ = ws_tx.push(EnginePacket::Close.encode_ws());
                finish_now = true;
            } else if let Some(waiter) = state.poll_waiter.take() {
                let mut packets: Vec<EnginePacket> = state.queue.drain(..).collect();
                packets.push(EnginePacket::Close);
                let _ = waiter.send(packets);
                finish_now = true;
            } else {
                // Keep the session (and its queue) around until the next polling GET.
                state.graceful = Some(reason);
            }
        }
        if finish_now {
            self.teardown(reason);
        }
    }

    /// Remove the session from the server and notify the Socket.IO layer.
    fn teardown(self: &Arc<Self>, reason: &'static str) {
        if let Some(server) = self.server() {
            server.remove_engine_session(&self.sid);
            server.on_engine_close(self, reason);
        }
    }

    /// Close the session and tear down everything attached to it.
    pub(crate) fn close(self: &Arc<Self>, reason: &'static str) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        self.pong_notify.notify_waiters();
        {
            let mut state = self.state.lock().expect("engine session poisoned");
            if let Some(waiter) = state.poll_waiter.take() {
                let _ = waiter.send(vec![EnginePacket::Close]);
            }
            if let Some(ws_tx) = state.ws_tx.take() {
                let _ = ws_tx.push(EnginePacket::Close.encode_ws());
            }
            state.upgrade_tx = None;
            state.queue.clear();
        }
        self.teardown(reason);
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
                assert_eq!(&text[..], b"42[\"foo\"]");
                assert_eq!(parse_ws_text(std::str::from_utf8(&text).unwrap()).unwrap(), packet);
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
}