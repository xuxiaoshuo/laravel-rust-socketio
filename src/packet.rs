//! Socket.IO protocol v5 packet encoding and decoding.
//!
//! Reference: <https://socket.io/docs/v4/socket-io-protocol/>.
//!
//! ```text
//! <packet type>[<# of binary attachments>-][<namespace>,][<acknowledgment id>][JSON-stringified payload without binary]
//! ```
//!
//! Each encoded packet travels inside an Engine.IO `message` packet (so on the wire it is
//! prefixed by `4`).

use std::borrow::Cow;
#[cfg(not(feature = "msgpack"))]
use std::fmt;
use std::io::Write as _;
use std::sync::Arc;

use axum::extract::ws::Utf8Bytes;
use bytes::Bytes;
use compact_str::CompactString;
#[cfg(not(feature = "msgpack"))]
use serde::de::{self, MapAccess, SeqAccess, Visitor};
#[cfg(not(feature = "msgpack"))]
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use crate::arg::{Arg, ConnectError};
use crate::error::Error;

/// Maximum number of binary attachments accepted for one packet. Bounds the pending
/// `BINARY_EVENT`/`BINARY_ACK` reassembly state a client can keep alive.
const MAX_BINARY_ATTACHMENTS: usize = 1024;

/// Maximum MessagePack container nesting accepted before decoding (mirrors serde_json's
/// recursion limit and keeps both validation and conversion stacks shallow).
#[cfg(feature = "msgpack")]
const MAX_MSGPACK_DEPTH: usize = 64;

/// Convert a packet buffer into a `String` without a second UTF-8 validation pass.
///
/// Every writer in this module only appends ASCII protocol bytes, `&str` inputs and
/// `serde_json` output, all of which are guaranteed valid UTF-8 on success.
#[inline]
fn into_utf8_string(out: Vec<u8>) -> String {
    // SAFETY: callers only write valid UTF-8 (`&str` bytes, ASCII literals/numbers and
    // successful `serde_json::to_writer` output) into `out`.
    unsafe { String::from_utf8_unchecked(out) }
}

/// Depth and node limits for the JSON capacity estimate. The hint is only a pre-allocation
/// optimization: bounding the walk keeps encoding small events O(1) even when an argument is a
/// huge nested tree, while shallow large strings are still sized accurately.
#[cfg(not(feature = "msgpack"))]
const JSON_HINT_MAX_DEPTH: usize = 4;
#[cfg(not(feature = "msgpack"))]
const JSON_HINT_MAX_NODES: usize = 128;

/// Lightweight upper-bound estimate of the serialized JSON size of one value, used to
/// reserve encoder buffers once instead of growing/re-copying them for large payloads.
#[cfg(not(feature = "msgpack"))]
fn json_value_size_hint(value: &Value) -> usize {
    fn walk(value: &Value, depth: usize, remaining: &mut usize) -> usize {
        if depth >= JSON_HINT_MAX_DEPTH || *remaining == 0 {
            return 16;
        }
        *remaining -= 1;
        match value {
            Value::Null => 4,
            Value::Bool(true) => 4,
            Value::Bool(false) => 5,
            Value::Number(_) => 24,
            Value::String(text) => text.len().saturating_add(2),
            Value::Array(values) => {
                let mut size = 2usize;
                for value in values {
                    if *remaining == 0 {
                        break;
                    }
                    size = size
                        .saturating_add(1)
                        .saturating_add(walk(value, depth + 1, remaining));
                }
                size
            }
            Value::Object(map) => {
                let mut size = 2usize;
                for (key, value) in map {
                    if *remaining == 0 {
                        break;
                    }
                    size = size
                        .saturating_add(key.len())
                        .saturating_add(4)
                        .saturating_add(walk(value, depth + 1, remaining));
                }
                size
            }
        }
    }
    let mut remaining = JSON_HINT_MAX_NODES;
    walk(value, 0, &mut remaining)
}

/// Append the decimal representation of `value` without going through `fmt`.
#[cfg(not(feature = "msgpack"))]
fn push_decimal(out: &mut Vec<u8>, mut value: u64) {
    let mut buf = [0u8; 20];
    let mut cursor = buf.len();
    loop {
        cursor -= 1;
        buf[cursor] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    out.extend_from_slice(&buf[cursor..]);
}

/// Template for packets whose only per-recipient difference is the acknowledgement id.
///
/// Encoding the JSON/MessagePack payload once and stamping only the decimal id per target
/// avoids re-serializing the same event arguments for every socket in a broadcast-with-ack.
pub(crate) struct AckTemplate {
    #[cfg(not(feature = "msgpack"))]
    prefix: Vec<u8>,
    #[cfg(not(feature = "msgpack"))]
    suffix: Vec<u8>,
    #[cfg(feature = "msgpack")]
    prefix: Vec<u8>,
    #[cfg(not(feature = "msgpack"))]
    attachments: Arc<[Bytes]>,
}

impl AckTemplate {
    pub(crate) fn new(packet: &Packet) -> Result<Self, Error> {
        if !matches!(
            packet.packet_type,
            PacketType::Event | PacketType::BinaryEvent | PacketType::Ack | PacketType::BinaryAck
        ) {
            return Err(Error::Protocol(
                "acknowledgement template requires an EVENT or ACK packet".into(),
            ));
        }
        #[cfg(feature = "msgpack")]
        {
            let mut prefix = msgpack_codec::packet_to_bytes(packet, Some(0), None)?;
            if prefix.pop() != Some(0) {
                return Err(Error::Protocol(
                    "unexpected msgpack acknowledgement template layout".into(),
                ));
            }
            Ok(Self { prefix })
        }
        #[cfg(not(feature = "msgpack"))]
        {
            let suffix_hint = json_value_size_hint(&packet.data);
            let mut prefix =
                Vec::with_capacity(64 + packet.nsp.len() + packet.attachments.len() * 4);
            prefix.push(b'4');
            prefix.push(b'0' + packet.packet_type as u8);
            if packet.packet_type.is_binary() {
                if packet.attachments.is_empty() {
                    return Err(Error::Protocol(
                        "binary packet requires at least one attachment".into(),
                    ));
                }
                let _ = write!(prefix, "{}-", packet.attachments.len());
            }
            if packet.nsp != "/" && !packet.nsp.is_empty() {
                prefix.extend_from_slice(packet.nsp.as_bytes());
                prefix.push(b',');
            }
            let mut suffix = Vec::with_capacity(suffix_hint);
            match packet.packet_type {
                PacketType::Event | PacketType::BinaryEvent => {
                    let Some(values) = packet.data.as_array() else {
                        return Err(Error::Protocol("EVENT payload must be an array".into()));
                    };
                    if values.is_empty() {
                        return Err(Error::Protocol("EVENT payload must not be empty".into()));
                    }
                    suffix.push(b'[');
                    for (index, value) in values.iter().enumerate() {
                        if index > 0 {
                            suffix.push(b',');
                        }
                        serde_json::to_writer(&mut suffix, value)?;
                    }
                    suffix.push(b']');
                }
                PacketType::Ack | PacketType::BinaryAck => {
                    if !packet.data.is_array() {
                        return Err(Error::Protocol("ACK payload must be an array".into()));
                    }
                    serde_json::to_writer(&mut suffix, &packet.data)?;
                }
                _ => unreachable!("packet type checked above"),
            }
            Ok(Self {
                prefix,
                suffix,
                attachments: Arc::from(packet.attachments.as_slice()),
            })
        }
    }

    pub(crate) fn stamp(&self, id: u64) -> EncodedFrame {
        #[cfg(feature = "msgpack")]
        {
            let mut out = Vec::with_capacity(self.prefix.len() + 9);
            out.extend_from_slice(&self.prefix);
            msgpack_codec::write_uint(&mut out, id);
            EncodedFrame::binary(Bytes::from(out))
        }
        #[cfg(not(feature = "msgpack"))]
        {
            let mut out = Vec::with_capacity(self.prefix.len() + 20 + self.suffix.len());
            out.extend_from_slice(&self.prefix);
            push_decimal(&mut out, id);
            out.extend_from_slice(&self.suffix);
            EncodedFrame::text(
                Utf8Bytes::from(into_utf8_string(out)),
                self.attachments.clone(),
            )
        }
    }
}

/// The Socket.IO packet types (protocol revision 5, used by Socket.IO v3+ / v4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum PacketType {
    /// Connection to a namespace.
    Connect = 0,
    /// Disconnection from a namespace.
    Disconnect = 1,
    /// Event with a JSON payload.
    Event = 2,
    /// Acknowledgement with a JSON payload.
    Ack = 3,
    /// Connection refused by the server.
    ConnectError = 4,
    /// Event carrying binary attachments.
    BinaryEvent = 5,
    /// Acknowledgement carrying binary attachments.
    BinaryAck = 6,
}

impl PacketType {
    /// Parse a packet type from its numeric id.
    pub fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            0 => PacketType::Connect,
            1 => PacketType::Disconnect,
            2 => PacketType::Event,
            3 => PacketType::Ack,
            4 => PacketType::ConnectError,
            5 => PacketType::BinaryEvent,
            6 => PacketType::BinaryAck,
            _ => return None,
        })
    }

    /// Whether packets of this type carry binary attachments.
    pub fn is_binary(self) -> bool {
        matches!(self, PacketType::BinaryEvent | PacketType::BinaryAck)
    }

    /// Whether packets of this type carry an acknowledgement id.
    pub fn has_id(self) -> bool {
        matches!(
            self,
            PacketType::Event | PacketType::Ack | PacketType::BinaryEvent | PacketType::BinaryAck
        )
    }
}

/// A complete encoded Socket.IO packet ready for an Engine.IO transport.
///
/// - Default parser: an Engine.IO text frame (already prefixed with `4`) plus separate
///   binary attachment frames.
/// - `msgpack` feature: one MessagePack packet carried as an Engine.IO binary message (no
///   `4` prefix on the wire); binary arguments are embedded in the MessagePack payload.
#[derive(Clone, Debug)]
pub(crate) enum EncodedFrame {
    Text {
        frame: Utf8Bytes,
        attachments: Arc<[Bytes]>,
    },
    #[cfg_attr(
        not(any(feature = "msgpack", feature = "redis-stream")),
        allow(dead_code)
    )]
    Binary(Bytes),
}

impl EncodedFrame {
    pub(crate) fn text(frame: Utf8Bytes, attachments: impl Into<Arc<[Bytes]>>) -> Self {
        Self::Text {
            frame,
            attachments: attachments.into(),
        }
    }

    #[cfg_attr(
        not(any(feature = "msgpack", feature = "redis-stream")),
        allow(dead_code)
    )]
    pub(crate) fn binary(bytes: impl Into<Bytes>) -> Self {
        Self::Binary(bytes.into())
    }

    /// Logical payload bytes carried by this frame (text frame plus all binary attachments,
    /// or the MessagePack blob). Used to bound recovery history and replay budgets.
    pub(crate) fn payload_bytes(&self) -> usize {
        match self {
            Self::Text { frame, attachments } => frame
                .as_str()
                .len()
                .saturating_add(attachments.iter().map(Bytes::len).sum::<usize>()),
            Self::Binary(bytes) => bytes.len(),
        }
    }
}

/// A decoded Socket.IO packet.
///
/// Binary attachments are kept in [`Packet::attachments`]; inside [`Packet::data`] each
/// attachment appears as a `{"_placeholder": true, "num": i}` object, exactly as the default
/// Socket.IO parser represents them. [`Packet::args`] resolves top-level placeholders back
/// to [`Arg::Binary`].
#[derive(Clone, Debug, PartialEq)]
pub struct Packet {
    /// Packet type.
    pub packet_type: PacketType,
    /// Namespace, `/` for the main namespace. Parsed packets for the main namespace borrow a
    /// static `"/"` instead of allocating a `String` for every inbound event.
    pub nsp: Cow<'static, str>,
    /// Payload. For events and acks this is a JSON array; `Null` when omitted.
    pub data: Value,
    /// Acknowledgement id, when the sender expects an acknowledgement.
    pub id: Option<u64>,
    /// Binary attachments referenced by placeholders in `data`.
    pub attachments: Vec<Bytes>,
}

impl Packet {
    /// Build a `CONNECT` packet. `data` is `Null` or a JSON object (for example `{"sid": ...}`).
    pub fn connect(nsp: impl Into<String>, data: Value) -> Self {
        Self {
            packet_type: PacketType::Connect,
            nsp: Cow::Owned(nsp.into()),
            data,
            id: None,
            attachments: Vec::new(),
        }
    }

    /// Build a `CONNECT_ERROR` packet.
    pub fn connect_error(nsp: impl Into<String>, error: &ConnectError) -> Self {
        Self {
            packet_type: PacketType::ConnectError,
            nsp: Cow::Owned(nsp.into()),
            data: serde_json::to_value(error)
                .unwrap_or_else(|_| json!({ "message": error.message })),
            id: None,
            attachments: Vec::new(),
        }
    }

    /// Build a `DISCONNECT` packet.
    pub fn disconnect(nsp: impl Into<String>) -> Self {
        Self {
            packet_type: PacketType::Disconnect,
            nsp: Cow::Owned(nsp.into()),
            data: Value::Null,
            id: None,
            attachments: Vec::new(),
        }
    }

    /// Build an `EVENT` (or `BINARY_EVENT`) packet. The event name is the first argument.
    pub fn event(nsp: impl Into<String>, args: Vec<Arg>, id: Option<u64>) -> Self {
        let (data, attachments) = pack_args(args);
        let packet_type = if attachments.is_empty() {
            PacketType::Event
        } else {
            PacketType::BinaryEvent
        };
        Self {
            packet_type,
            nsp: Cow::Owned(nsp.into()),
            data,
            id,
            attachments,
        }
    }

    /// Build an `ACK` (or `BINARY_ACK`) packet.
    pub fn ack(nsp: impl Into<String>, id: u64, args: Vec<Arg>) -> Self {
        let (data, attachments) = pack_args(args);
        let packet_type = if attachments.is_empty() {
            PacketType::Ack
        } else {
            PacketType::BinaryAck
        };
        Self {
            packet_type,
            nsp: Cow::Owned(nsp.into()),
            data,
            id: Some(id),
            attachments,
        }
    }

    /// The event name (`data[0]`) of an event packet, as a string.
    pub fn event_name(&self) -> Option<String> {
        match self.data.as_array()?.first()? {
            Value::String(name) => Some(name.clone()),
            Value::Number(number) => Some(number.to_string()),
            _ => None,
        }
    }

    /// The arguments of an event/ack packet, with top-level binary placeholders resolved to
    /// [`Arg::Binary`]. For an event packet the event name is included as the first argument.
    pub fn args(&self) -> Vec<Arg> {
        self.data
            .as_array()
            .map(|values| values.iter().map(|value| self.resolve(value)).collect())
            .unwrap_or_default()
    }

    /// Consume the packet and take its event/ack arguments without cloning any JSON value:
    /// values move out of `data` and top-level binary placeholders resolve to [`Arg::Binary`].
    pub fn into_args(self) -> Vec<Arg> {
        let Packet {
            data, attachments, ..
        } = self;
        let Value::Array(values) = data else {
            return Vec::new();
        };
        values
            .into_iter()
            .map(|value| resolve_owned(value, &attachments))
            .collect()
    }

    /// Consume an EVENT packet and split it into its event name and remaining arguments
    /// (moving values out of the packet: no JSON clone and no `Vec::remove(0)`).
    pub(crate) fn into_event_parts(self) -> Option<(String, Vec<Arg>)> {
        let Packet {
            data, attachments, ..
        } = self;
        let Value::Array(values) = data else {
            return None;
        };
        let mut values = values.into_iter();
        let name = match values.next()? {
            Value::String(name) => name,
            Value::Number(number) => number.to_string(),
            _ => return None,
        };
        let args = values
            .map(|value| resolve_owned(value, &attachments))
            .collect();
        Some((name, args))
    }

    /// Resolve one top-level value: a binary placeholder becomes [`Arg::Binary`]; anything
    /// else stays JSON.
    pub fn resolve(&self, value: &Value) -> Arg {
        if let Some(index) = placeholder_index(value)
            && let Some(bytes) = self.attachments.get(index)
        {
            return Arg::Binary(bytes.clone());
        }
        Arg::Json(value.clone())
    }

    /// Encode the packet for the default parser.
    ///
    /// Returns the text part (without the Engine.IO `4` prefix) and the binary attachments
    /// that must follow it, each in its own binary frame.
    pub fn encode(&self) -> Result<(String, Vec<Bytes>), Error> {
        self.encode_with(None, None)
    }

    /// Encode the packet with an optional acknowledgement id override and recovery offset.
    ///
    /// This avoids cloning the whole packet (and its JSON payload) just to stamp another
    /// acknowledgement id or append a broadcast offset as the final event argument.
    pub(crate) fn encode_with(
        &self,
        id: Option<u64>,
        offset: Option<&str>,
    ) -> Result<(String, Vec<Bytes>), Error> {
        #[cfg(not(feature = "msgpack"))]
        let capacity = 64
            + self.nsp.len()
            + json_value_size_hint(&self.data)
            + self.attachments.len().saturating_mul(48);
        #[cfg(feature = "msgpack")]
        let capacity = 64 + self.nsp.len();
        let mut out = Vec::with_capacity(capacity);
        self.write_text(&mut out, id, offset)?;
        let text = into_utf8_string(out);
        Ok((text, self.attachments.clone()))
    }

    /// Encode the complete Engine.IO text frame (including the leading `4`) directly into
    /// UTF-8 bytes. JSON is written straight into the frame buffer, so there is no
    /// intermediate `String` or `Value` copy.
    pub(crate) fn encode_frame_with(
        &self,
        id: Option<u64>,
        offset: Option<&str>,
    ) -> Result<EncodedFrame, Error> {
        #[cfg(feature = "msgpack")]
        {
            let _ = (id, offset);
            msgpack_codec::packet_to_bytes(self, id, offset).map(EncodedFrame::binary)
        }
        #[cfg(not(feature = "msgpack"))]
        {
            let mut out = Vec::with_capacity(
                64 + self.nsp.len()
                    + json_value_size_hint(&self.data)
                    + self.attachments.len().saturating_mul(48),
            );
            out.push(b'4');
            self.write_text(&mut out, id, offset)?;
            let text = into_utf8_string(out);
            Ok(EncodedFrame::text(
                Utf8Bytes::from(text),
                self.attachments.clone(),
            ))
        }
    }

    /// Write the Socket.IO text packet (without the Engine.IO `4` prefix) into `out`.
    /// Write the default-parser JSON packet (without the Engine.IO `4` prefix) into `out`.
    fn write_text(
        &self,
        out: &mut Vec<u8>,
        id_override: Option<u64>,
        offset: Option<&str>,
    ) -> Result<(), Error> {
        out.push(b'0' + self.packet_type as u8);

        if self.packet_type.is_binary() {
            if self.attachments.is_empty() {
                return Err(Error::Protocol(
                    "binary packet requires at least one attachment".into(),
                ));
            }
            let _ = write!(out, "{}-", self.attachments.len());
        }

        if self.nsp != "/" && !self.nsp.is_empty() {
            out.extend_from_slice(self.nsp.as_bytes());
            out.push(b',');
        }

        let id = id_override.or(self.id);
        if self.packet_type.has_id()
            && let Some(id) = id
        {
            let _ = write!(out, "{id}");
        }

        match self.packet_type {
            PacketType::Disconnect => {
                if !self.data.is_null() {
                    return Err(Error::Protocol(
                        "DISCONNECT packet cannot carry data".into(),
                    ));
                }
            }
            PacketType::Connect | PacketType::ConnectError => {
                if !self.data.is_null() {
                    serde_json::to_writer(&mut *out, &self.data)?;
                }
            }
            PacketType::Event | PacketType::BinaryEvent => {
                let Some(values) = self.data.as_array() else {
                    return Err(Error::Protocol("EVENT payload must be an array".into()));
                };
                if values.is_empty() {
                    return Err(Error::Protocol("EVENT payload must not be empty".into()));
                }
                out.push(b'[');
                for (index, value) in values.iter().enumerate() {
                    if index > 0 {
                        out.push(b',');
                    }
                    serde_json::to_writer(&mut *out, value)?;
                }
                if let Some(offset) = offset.filter(|offset| !offset.is_empty()) {
                    out.push(b',');
                    serde_json::to_writer(&mut *out, offset)?;
                }
                out.push(b']');
            }
            PacketType::Ack | PacketType::BinaryAck => {
                if !self.data.is_array() {
                    return Err(Error::Protocol("ACK payload must be an array".into()));
                }
                if id.is_none() {
                    return Err(Error::Protocol("ACK packet requires an id".into()));
                }
                serde_json::to_writer(&mut *out, &self.data)?;
            }
        }
        Ok(())
    }
}

/// Whether `value` can be written verbatim between JSON quotes without escaping. Random
/// session/packet ids use an URL-safe alphabet, so connect frames skip the serializer.
#[cfg(not(feature = "msgpack"))]
#[inline]
fn is_plain_json_token(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
}

/// Encode the server's `CONNECT` response frame (`40{"sid":...,"pid":...}`) directly,
/// avoiding a `Value` map, a `Packet` and the generic packet encoder on every connection.
pub(crate) fn encode_connect_frame(nsp: &str, sid: &str, pid: Option<&str>) -> EncodedFrame {
    #[cfg(feature = "msgpack")]
    {
        EncodedFrame::binary(msgpack_codec::connect_to_bytes(nsp, sid, pid))
    }
    #[cfg(not(feature = "msgpack"))]
    {
        let mut out = Vec::with_capacity(64 + nsp.len() + sid.len() + pid.map_or(0, str::len));
        out.extend_from_slice(b"40");
        if !nsp.is_empty() && nsp != "/" {
            out.extend_from_slice(nsp.as_bytes());
            out.push(b',');
        }
        let plain_tokens = is_plain_json_token(sid) && pid.is_none_or(is_plain_json_token);
        if plain_tokens {
            out.extend_from_slice(b"{\"sid\":\"");
            out.extend_from_slice(sid.as_bytes());
            out.push(b'"');
            if let Some(pid) = pid {
                out.extend_from_slice(b",\"pid\":\"");
                out.extend_from_slice(pid.as_bytes());
                out.push(b'"');
            }
        } else {
            out.extend_from_slice(b"{\"sid\":");
            serde_json::to_writer(&mut out, sid)
                .expect("serializing a string into a Vec cannot fail");
            if let Some(pid) = pid {
                out.extend_from_slice(b",\"pid\":");
                serde_json::to_writer(&mut out, pid)
                    .expect("serializing a string into a Vec cannot fail");
            }
        }
        out.push(b'}');
        EncodedFrame::text(Utf8Bytes::from(into_utf8_string(out)), Vec::new())
    }
}

fn resolve_owned(value: Value, attachments: &[Bytes]) -> Arg {
    if let Some(index) = placeholder_index(&value)
        && let Some(bytes) = attachments.get(index)
    {
        return Arg::Binary(bytes.clone());
    }
    Arg::Json(value)
}

/// Encode an EVENT packet (with an optional ack id and recovery offset) straight into an
/// Engine.IO text frame without building an intermediate `Value` tree.
pub(crate) fn encode_event_frame(
    nsp: &str,
    event: &str,
    args: Vec<Arg>,
    id: Option<u64>,
    offset: Option<&str>,
) -> Result<EncodedFrame, Error> {
    #[cfg(feature = "msgpack")]
    {
        msgpack_codec::event_to_bytes(nsp, event, &args, id, offset).map(EncodedFrame::binary)
    }
    #[cfg(not(feature = "msgpack"))]
    {
        write_event_or_ack_frame(nsp, Some(event), args, id, offset)
    }
}

/// Append a recovery offset to an already encoded Socket.IO event frame.
///
/// The offset is spliced in just before the closing `]` of the data array (the default
/// Socket.IO convention), without decoding or re-encoding the JSON payload. Frames that do
/// not end with an array (for example CONNECT or DISCONNECT) are returned unchanged, matching
/// the structured [`crate::adapter::append_offset`] behaviour.
#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
pub(crate) fn append_offset_to_frame(frame: &EncodedFrame, offset: &str) -> EncodedFrame {
    match frame {
        EncodedFrame::Text { frame, attachments } => {
            EncodedFrame::text(append_offset_to_text(frame, offset), attachments.clone())
        }
        EncodedFrame::Binary(bytes) => {
            if offset.is_empty() {
                return EncodedFrame::Binary(bytes.clone());
            }
            #[cfg(feature = "msgpack")]
            match msgpack_codec::append_offset(bytes, offset) {
                Ok(updated) => EncodedFrame::Binary(Bytes::from(updated)),
                Err(error) => {
                    tracing::warn!(%error, "failed to append recovery offset to msgpack frame");
                    EncodedFrame::Binary(bytes.clone())
                }
            }
            #[cfg(not(feature = "msgpack"))]
            {
                tracing::warn!(
                    "cannot append recovery offset to a binary frame without the msgpack feature"
                );
                EncodedFrame::Binary(bytes.clone())
            }
        }
    }
}

fn append_offset_to_text(frame: &Utf8Bytes, offset: &str) -> Utf8Bytes {
    let text = frame.as_str();
    if offset.is_empty() || !text.ends_with(']') {
        return frame.clone();
    }
    // Recovery offsets only contain ASCII digits and `-`.
    // Skip `serde_json::to_string` (and its temporary String) on that hot path; fall back to
    // JSON escaping only for exotic caller-supplied offsets.
    let simple = offset
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'));
    let mut out = String::with_capacity(text.len() + offset.len() + 4);
    out.push_str(&text[..text.len() - 1]);
    out.push(',');
    if simple {
        out.push('"');
        out.push_str(offset);
        out.push('"');
    } else {
        let quoted = serde_json::to_string(offset).unwrap_or_else(|_| "\"\"".to_owned());
        out.push_str(&quoted);
    }
    out.push(']');
    Utf8Bytes::from(out)
}

/// Encode an ACK packet straight into an Engine.IO frame.
pub(crate) fn encode_ack_frame(nsp: &str, id: u64, args: Vec<Arg>) -> Result<EncodedFrame, Error> {
    #[cfg(feature = "msgpack")]
    {
        msgpack_codec::ack_to_bytes(nsp, id, &args).map(EncodedFrame::binary)
    }
    #[cfg(not(feature = "msgpack"))]
    {
        write_event_or_ack_frame(nsp, None, args, Some(id), None)
    }
}

/// Write a JSON string directly when it needs no escaping (the overwhelmingly common case
/// for event names, recovery offsets and short string arguments), falling back to serde_json
/// for quotes, backslashes or control characters.
#[cfg(not(feature = "msgpack"))]
#[inline]
fn write_json_string_fast(out: &mut Vec<u8>, value: &str) -> Result<(), serde_json::Error> {
    let bytes = value.as_bytes();
    if bytes
        .iter()
        .all(|&byte| byte >= b' ' && byte != b'"' && byte != b'\\')
    {
        out.push(b'"');
        out.extend_from_slice(bytes);
        out.push(b'"');
        Ok(())
    } else {
        serde_json::to_writer(out, value)
    }
}

#[cfg(not(feature = "msgpack"))]
#[inline]
fn write_json_value_fast(out: &mut Vec<u8>, value: &Value) -> Result<(), serde_json::Error> {
    if let Value::String(text) = value {
        write_json_string_fast(out, text)
    } else {
        serde_json::to_writer(out, value)
    }
}

#[cfg(not(feature = "msgpack"))]
fn write_event_or_ack_frame(
    nsp: &str,
    event: Option<&str>,
    args: Vec<Arg>,
    id: Option<u64>,
    offset: Option<&str>,
) -> Result<EncodedFrame, Error> {
    let is_event = event.is_some();
    if !is_event && id.is_none() {
        return Err(Error::Protocol("ACK packet requires an id".into()));
    }
    let mut binary_count = 0usize;
    let mut args_hint = 0usize;
    for arg in &args {
        match arg {
            Arg::Json(value) => args_hint = args_hint.saturating_add(json_value_size_hint(value)),
            Arg::Binary(_) => {
                binary_count += 1;
                args_hint = args_hint.saturating_add(48);
            }
        }
    }
    let packet_type = match (is_event, binary_count > 0) {
        (true, false) => PacketType::Event,
        (true, true) => PacketType::BinaryEvent,
        (false, false) => PacketType::Ack,
        (false, true) => PacketType::BinaryAck,
    };
    let mut out = Vec::with_capacity(
        64 + nsp.len()
            + args_hint
            + event.map_or(0, |event| event.len().saturating_add(2))
            + id.map_or(0, |_| 20)
            + offset.map_or(0, |offset| offset.len().saturating_add(3)),
    );
    out.push(b'4');
    out.push(b'0' + packet_type as u8);
    if binary_count > 0 {
        let _ = write!(out, "{binary_count}-");
    }
    if !nsp.is_empty() && nsp != "/" {
        out.extend_from_slice(nsp.as_bytes());
        out.push(b',');
    }
    if packet_type.has_id()
        && let Some(id) = id
    {
        let _ = write!(out, "{id}");
    }
    let mut attachments = Vec::with_capacity(binary_count);
    out.push(b'[');
    let mut first = true;
    if let Some(event) = event {
        write_json_string_fast(&mut out, event)?;
        first = false;
    }
    for arg in args {
        if !first {
            out.push(b',');
        }
        first = false;
        match arg {
            Arg::Json(value) => write_json_value_fast(&mut out, &value)?,
            Arg::Binary(bytes) => {
                let index = attachments.len();
                attachments.push(bytes);
                let _ = write!(out, "{{\"_placeholder\":true,\"num\":{index}}}");
            }
        }
    }
    if let Some(offset) = offset.filter(|offset| !offset.is_empty()) {
        if !first {
            out.push(b',');
        }
        write_json_string_fast(&mut out, offset)?;
    }
    out.push(b']');
    let text = into_utf8_string(out);
    Ok(EncodedFrame::text(Utf8Bytes::from(text), attachments))
}

/// MessagePack Socket.IO parser (`socket.io-msgpack-parser` v3 compatible).
///
/// Wire format: one MessagePack map `{type, nsp, data?, id?}` per Socket.IO packet, sent as an
/// Engine.IO binary message. Binary arguments are native MessagePack binary values (no JSON
/// placeholders or separate attachment frames). `b`-prefixed polling entries carry the same
/// MessagePack blob base64-encoded.
#[cfg(feature = "msgpack")]
mod msgpack_codec {
    use super::*;

    fn protocol(message: impl Into<String>) -> Error {
        Error::Protocol(message.into())
    }

    fn normalized_nsp(nsp: &str) -> &str {
        if nsp.is_empty() { "/" } else { nsp }
    }

    #[inline]
    pub(super) fn write_uint(out: &mut Vec<u8>, value: u64) {
        if value <= 0x7f {
            out.push(value as u8);
        } else if value <= u64::from(u8::MAX) {
            out.push(0xcc);
            out.push(value as u8);
        } else if value <= u64::from(u16::MAX) {
            out.push(0xcd);
            out.extend_from_slice(&(value as u16).to_be_bytes());
        } else if value <= u64::from(u32::MAX) {
            out.push(0xce);
            out.extend_from_slice(&(value as u32).to_be_bytes());
        } else {
            out.push(0xcf);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }

    #[inline]
    fn write_i64(out: &mut Vec<u8>, value: i64) {
        if value >= 0 {
            write_uint(out, value as u64);
        } else if value >= -32 {
            out.push(value as i8 as u8);
        } else if value >= i64::from(i8::MIN) {
            out.push(0xd0);
            out.push(value as i8 as u8);
        } else if value >= i64::from(i16::MIN) {
            out.push(0xd1);
            out.extend_from_slice(&(value as i16).to_be_bytes());
        } else if value >= i64::from(i32::MIN) {
            out.push(0xd2);
            out.extend_from_slice(&(value as i32).to_be_bytes());
        } else {
            out.push(0xd3);
            out.extend_from_slice(&value.to_be_bytes());
        }
    }

    #[inline]
    fn write_f64(out: &mut Vec<u8>, value: f64) {
        out.push(0xcb);
        out.extend_from_slice(&value.to_bits().to_be_bytes());
    }

    #[inline]
    fn write_str(out: &mut Vec<u8>, text: &str) {
        let len = text.len();
        if len <= 31 {
            out.push(0xa0 | len as u8);
        } else if len <= usize::from(u8::MAX) {
            out.push(0xd9);
            out.push(len as u8);
        } else if len <= usize::from(u16::MAX) {
            out.push(0xda);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0xdb);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
        out.extend_from_slice(text.as_bytes());
    }

    #[inline]
    fn write_bin(out: &mut Vec<u8>, bytes: &[u8]) {
        let len = bytes.len();
        if len <= usize::from(u8::MAX) {
            out.push(0xc4);
            out.push(len as u8);
        } else if len <= usize::from(u16::MAX) {
            out.push(0xc5);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0xc6);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
        out.extend_from_slice(bytes);
    }

    #[inline]
    fn write_array_len(out: &mut Vec<u8>, len: usize) {
        if len <= 15 {
            out.push(0x90 | len as u8);
        } else if len <= usize::from(u16::MAX) {
            out.push(0xdc);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0xdd);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
    }

    #[inline]
    fn write_map_len(out: &mut Vec<u8>, len: usize) {
        if len <= 15 {
            out.push(0x80 | len as u8);
        } else if len <= usize::from(u16::MAX) {
            out.push(0xde);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        } else {
            out.push(0xdf);
            out.extend_from_slice(&(len as u32).to_be_bytes());
        }
    }

    /// Write a JSON value straight into MessagePack bytes, resolving default-parser
    /// placeholders from `attachments` into native binary values without building an
    /// intermediate `rmpv::Value` tree.
    fn write_json_value(out: &mut Vec<u8>, value: &Value, attachments: &[Bytes]) {
        if !attachments.is_empty()
            && let Some(index) = placeholder_index(value)
            && let Some(bytes) = attachments.get(index)
        {
            write_bin(out, bytes);
            return;
        }
        match value {
            Value::Null => out.push(0xc0),
            Value::Bool(false) => out.push(0xc2),
            Value::Bool(true) => out.push(0xc3),
            Value::Number(number) => {
                if let Some(value) = number.as_i64() {
                    write_i64(out, value);
                } else if let Some(value) = number.as_u64() {
                    write_uint(out, value);
                } else {
                    write_f64(out, number.as_f64().unwrap_or(0.0));
                }
            }
            Value::String(text) => write_str(out, text),
            Value::Array(values) => {
                write_array_len(out, values.len());
                for value in values {
                    write_json_value(out, value, attachments);
                }
            }
            Value::Object(map) => {
                write_map_len(out, map.len());
                for (key, value) in map {
                    write_str(out, key);
                    write_json_value(out, value, attachments);
                }
            }
        }
    }

    /// Cheap capacity estimate based on top-level strings/binaries so encoding a large
    /// argument does not repeatedly grow and copy the output buffer.
    fn args_size_hint(nsp: &str, args: &[Arg]) -> usize {
        let mut hint = 64usize.saturating_add(nsp.len());
        for arg in args {
            hint = hint.saturating_add(match arg {
                Arg::Binary(bytes) => bytes.len().saturating_add(9),
                Arg::Json(Value::String(text)) => text.len().saturating_add(5),
                Arg::Json(_) => 0,
            });
        }
        hint
    }

    fn packet_size_hint(packet: &Packet) -> usize {
        let mut hint = 64usize.saturating_add(packet.nsp.len()).saturating_add(
            packet
                .attachments
                .iter()
                .fold(0usize, |total, bytes| total.saturating_add(bytes.len() + 9)),
        );
        if let Some(values) = packet.data.as_array() {
            for value in values {
                if let Value::String(text) = value {
                    hint = hint.saturating_add(text.len().saturating_add(5));
                }
            }
        } else if let Value::String(text) = &packet.data {
            hint = hint.saturating_add(text.len().saturating_add(5));
        }
        hint
    }

    fn write_arg(out: &mut Vec<u8>, arg: &Arg) {
        match arg {
            Arg::Json(value) => write_json_value(out, value, &[]),
            Arg::Binary(bytes) => write_bin(out, bytes),
        }
    }

    fn write_packet_header(out: &mut Vec<u8>, field_count: usize, packet_type: u8, nsp: &str) {
        write_map_len(out, field_count);
        write_str(out, "type");
        write_uint(out, u64::from(packet_type));
        write_str(out, "nsp");
        write_str(out, normalized_nsp(nsp));
    }

    /// Validate a MessagePack payload structurally without allocating. Used by
    /// `append_offset` to locate top-level fields (and as a standalone structural check).
    ///
    /// The scanner checks every declared count/length against the bytes that actually remain,
    /// caps nesting depth and attachment count, rejects unsupported extensions up front and
    /// verifies the payload consumes every byte. Any payload that passes cannot amplify memory
    /// beyond its input size.
    struct MsgpackValidator {
        pos: usize,
        bins: usize,
        validate_utf8: bool,
    }

    impl MsgpackValidator {
        fn validate(bytes: &[u8]) -> Result<(), Error> {
            let mut validator = Self {
                pos: 0,
                bins: 0,
                validate_utf8: false,
            };
            validator.value(bytes, 0)?;
            if validator.pos != bytes.len() {
                return Err(protocol("trailing bytes after msgpack packet"));
            }
            Ok(())
        }

        fn take<'a>(&mut self, bytes: &'a [u8], len: usize) -> Result<&'a [u8], Error> {
            let end = self
                .pos
                .checked_add(len)
                .filter(|end| *end <= bytes.len())
                .ok_or_else(|| protocol("truncated msgpack packet"))?;
            let slice = &bytes[self.pos..end];
            self.pos = end;
            Ok(slice)
        }

        fn read_uint(&mut self, bytes: &[u8], width: usize) -> Result<u64, Error> {
            let slice = self.take(bytes, width)?;
            let mut value = 0u64;
            for &byte in slice {
                value = (value << 8) | u64::from(byte);
            }
            Ok(value)
        }

        fn skip_bytes(&mut self, bytes: &[u8], len: u64) -> Result<(), Error> {
            let len = usize::try_from(len).map_err(|_| protocol("truncated msgpack packet"))?;
            self.take(bytes, len).map(|_| ())
        }

        fn string_bytes(&mut self, bytes: &[u8], len: u64) -> Result<(), Error> {
            let len = usize::try_from(len).map_err(|_| protocol("truncated msgpack packet"))?;
            let slice = self.take(bytes, len)?;
            if self.validate_utf8 && std::str::from_utf8(slice).is_err() {
                return Err(protocol("invalid UTF-8 in msgpack string"));
            }
            Ok(())
        }

        fn binary(&mut self, bytes: &[u8], len: u64) -> Result<(), Error> {
            self.bins += 1;
            if self.bins > MAX_BINARY_ATTACHMENTS {
                return Err(protocol("too many binary attachments"));
            }
            self.skip_bytes(bytes, len)
        }

        fn extensions(&mut self, bytes: &[u8], len: u64) -> Result<(), Error> {
            let kind = self.take(bytes, 1)?[0];
            if kind != 0 {
                return Err(protocol("unsupported msgpack extension value"));
            }
            // Ext type 0 is how notepack.io transmits ArrayBuffer values.
            self.binary(bytes, len)
        }

        fn array(&mut self, bytes: &[u8], count: u64, depth: usize) -> Result<(), Error> {
            // Every element needs at least one byte; reject impossible counts before looping.
            if count > (bytes.len() - self.pos) as u64 {
                return Err(protocol("truncated msgpack packet"));
            }
            for _ in 0..count {
                self.value(bytes, depth + 1)?;
            }
            Ok(())
        }

        fn map(&mut self, bytes: &[u8], count: u64, depth: usize) -> Result<(), Error> {
            let items = count.saturating_mul(2);
            if items > (bytes.len() - self.pos) as u64 {
                return Err(protocol("truncated msgpack packet"));
            }
            for _ in 0..items {
                self.value(bytes, depth + 1)?;
            }
            Ok(())
        }

        fn value(&mut self, bytes: &[u8], depth: usize) -> Result<(), Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            let marker = self.take(bytes, 1)?[0];
            match marker {
                0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => Ok(()),
                0x80..=0x8f => self.map(bytes, u64::from(marker & 0x0f), depth),
                0x90..=0x9f => self.array(bytes, u64::from(marker & 0x0f), depth),
                0xa0..=0xbf => self.string_bytes(bytes, u64::from(marker & 0x1f)),
                0xc1 => Err(protocol("invalid msgpack marker")),
                0xc4 => {
                    let len = self.read_uint(bytes, 1)?;
                    self.binary(bytes, len)
                }
                0xc5 => {
                    let len = self.read_uint(bytes, 2)?;
                    self.binary(bytes, len)
                }
                0xc6 => {
                    let len = self.read_uint(bytes, 4)?;
                    self.binary(bytes, len)
                }
                // notepack.io (used by socket.io-msgpack-parser) encodes `ArrayBuffer` /
                // typed arrays as ext type 0 and `undefined` as fixext1 type 0.
                0xc7 => {
                    let len = self.read_uint(bytes, 1)?;
                    self.extensions(bytes, len)
                }
                0xc8 => {
                    let len = self.read_uint(bytes, 2)?;
                    self.extensions(bytes, len)
                }
                0xc9 => {
                    let len = self.read_uint(bytes, 4)?;
                    self.extensions(bytes, len)
                }
                0xd4 => {
                    let kind = self.take(bytes, 1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.take(bytes, 1).map(|_| ())
                }
                0xd5..=0xd8 => Err(protocol("unsupported msgpack extension value")),
                0xca => self.take(bytes, 4).map(|_| ()),
                0xcb => self.take(bytes, 8).map(|_| ()),
                0xcc | 0xd0 => self.take(bytes, 1).map(|_| ()),
                0xcd | 0xd1 => self.take(bytes, 2).map(|_| ()),
                0xce | 0xd2 => self.take(bytes, 4).map(|_| ()),
                0xcf | 0xd3 => self.take(bytes, 8).map(|_| ()),
                0xd9 => {
                    let len = self.read_uint(bytes, 1)?;
                    self.string_bytes(bytes, len)
                }
                0xda => {
                    let len = self.read_uint(bytes, 2)?;
                    self.string_bytes(bytes, len)
                }
                0xdb => {
                    let len = self.read_uint(bytes, 4)?;
                    self.string_bytes(bytes, len)
                }
                0xdc => {
                    let count = self.read_uint(bytes, 2)?;
                    self.array(bytes, count, depth)
                }
                0xdd => {
                    let count = self.read_uint(bytes, 4)?;
                    self.array(bytes, count, depth)
                }
                0xde => {
                    let count = self.read_uint(bytes, 2)?;
                    self.map(bytes, count, depth)
                }
                0xdf => {
                    let count = self.read_uint(bytes, 4)?;
                    self.map(bytes, count, depth)
                }
            }
        }
    }

    /// One parsed MessagePack value; `undefined` stays distinct from `null` because
    /// notepack.io drops `undefined` object properties but keeps `null`.
    enum MpValue {
        Undefined,
        Value(Value),
    }

    #[derive(Clone, Copy)]
    enum BinarySource<'a> {
        Slice(&'a [u8]),
        Bytes(&'a Bytes),
    }

    impl BinarySource<'_> {
        fn slice(self, range: std::ops::Range<usize>) -> Bytes {
            match self {
                Self::Slice(bytes) => Bytes::copy_from_slice(&bytes[range]),
                Self::Bytes(bytes) => bytes.slice(range),
            }
        }
    }

    struct MsgpackParser<'a> {
        bytes: &'a [u8],
        pos: usize,
        source: BinarySource<'a>,
        /// Binaries seen anywhere in the packet (including skipped envelope fields), bounded by
        /// `MAX_BINARY_ATTACHMENTS` like the old validator.
        scanned_bins: usize,
        /// Attachment index assigned to binaries inside the current `data` value, in traversal
        /// order. Top-level event/ack binaries become `Arg::Binary`; nested ones keep a
        /// placeholder whose `num` is this index.
        attachment_index: usize,
        attachments: Vec<Bytes>,
        store_attachments: bool,
    }

    impl<'a> MsgpackParser<'a> {
        fn new(bytes: &'a [u8], source: BinarySource<'a>) -> Self {
            Self {
                bytes,
                pos: 0,
                source,
                scanned_bins: 0,
                attachment_index: 0,
                attachments: Vec::new(),
                store_attachments: true,
            }
        }

        fn take(&mut self, len: usize) -> Result<&'a [u8], Error> {
            let end = self
                .pos
                .checked_add(len)
                .filter(|end| *end <= self.bytes.len())
                .ok_or_else(|| protocol("truncated msgpack packet"))?;
            let slice = &self.bytes[self.pos..end];
            self.pos = end;
            Ok(slice)
        }

        fn read_uint(&mut self, width: usize) -> Result<u64, Error> {
            let slice = self.take(width)?;
            let mut value = 0u64;
            for &byte in slice {
                value = (value << 8) | u64::from(byte);
            }
            Ok(value)
        }

        fn read_len(&mut self, width: usize) -> Result<usize, Error> {
            usize::try_from(self.read_uint(width)?)
                .map_err(|_| protocol("truncated msgpack packet"))
        }

        fn note_binary(&mut self) -> Result<(), Error> {
            self.scanned_bins += 1;
            if self.scanned_bins > MAX_BINARY_ATTACHMENTS {
                return Err(protocol("too many binary attachments"));
            }
            Ok(())
        }

        fn read_int_marker(&mut self, marker: u8) -> Result<Option<i128>, Error> {
            Ok(match marker {
                0x00..=0x7f => Some(i128::from(marker)),
                0xe0..=0xff => Some(i128::from(marker as i8)),
                0xcc => Some(i128::from(self.read_uint(1)?)),
                0xcd => Some(i128::from(self.read_uint(2)?)),
                0xce => Some(i128::from(self.read_uint(4)?)),
                0xcf => Some(i128::from(self.read_uint(8)?)),
                0xd0 => Some(i128::from(self.take(1)?[0] as i8)),
                0xd1 => Some(i128::from(i16::from_be_bytes(
                    self.take(2)?.try_into().expect("2 bytes"),
                ))),
                0xd2 => Some(i128::from(i32::from_be_bytes(
                    self.take(4)?.try_into().expect("4 bytes"),
                ))),
                0xd3 => Some(i128::from(i64::from_be_bytes(
                    self.take(8)?.try_into().expect("8 bytes"),
                ))),
                _ => None,
            })
        }

        fn read_str_marker(&mut self, marker: u8) -> Result<Option<&'a str>, Error> {
            let len = match marker {
                0xa0..=0xbf => usize::from(marker & 0x1f),
                0xd9 => self.read_len(1)?,
                0xda => self.read_len(2)?,
                0xdb => self.read_len(4)?,
                _ => return Ok(None),
            };
            let slice = self.take(len)?;
            let text = std::str::from_utf8(slice)
                .map_err(|_| protocol("invalid UTF-8 in msgpack string"))?;
            Ok(Some(text))
        }

        fn read_array_count(&mut self, marker: u8) -> Result<usize, Error> {
            match marker {
                0x90..=0x9f => Ok(usize::from(marker & 0x0f)),
                0xdc => self.read_len(2),
                0xdd => self.read_len(4),
                _ => unreachable!("array marker checked by caller"),
            }
        }

        fn read_map_count(&mut self, marker: u8) -> Result<usize, Error> {
            match marker {
                0x80..=0x8f => Ok(usize::from(marker & 0x0f)),
                0xde => self.read_len(2),
                0xdf => self.read_len(4),
                _ => unreachable!("map marker checked by caller"),
            }
        }

        fn placeholder(index: usize) -> Value {
            let mut map = serde_json::Map::with_capacity(2);
            map.insert("_placeholder".to_owned(), Value::Bool(true));
            map.insert("num".to_owned(), Value::Number(index.into()));
            Value::Object(map)
        }

        fn nested_binary(&mut self, len: usize) -> Result<MpValue, Error> {
            let start = self.pos;
            self.take(len)?;
            let end = self.pos;
            self.note_binary()?;
            let index = self.attachment_index;
            self.attachment_index += 1;
            if self.store_attachments {
                self.attachments.push(self.source.slice(start..end));
            }
            Ok(MpValue::Value(Self::placeholder(index)))
        }

        fn fast_binary(&mut self, len: usize) -> Result<Arg, Error> {
            let start = self.pos;
            self.take(len)?;
            let end = self.pos;
            self.note_binary()?;
            self.attachment_index += 1;
            Ok(Arg::Binary(self.source.slice(start..end)))
        }

        fn skip_binary(&mut self, len: usize) -> Result<(), Error> {
            self.take(len)?;
            self.note_binary()
        }

        fn parse_object_key(&mut self, depth: usize) -> Result<String, Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            let marker = self.take(1)?[0];
            if let Some(text) = self.read_str_marker(marker)? {
                return Ok(text.to_owned());
            }
            self.skip_marker(marker, depth)?;
            Err(protocol("msgpack object key must be a string"))
        }

        fn parse_array_values(&mut self, count: usize, depth: usize) -> Result<MpValue, Error> {
            let remaining = self.bytes.len() - self.pos;
            if count > remaining {
                return Err(protocol("truncated msgpack packet"));
            }
            let mut values = Vec::with_capacity(count);
            for _ in 0..count {
                values.push(match self.parse_nested_value(depth + 1)? {
                    MpValue::Undefined => Value::Null,
                    MpValue::Value(value) => value,
                });
            }
            Ok(MpValue::Value(Value::Array(values)))
        }

        fn parse_map_values(&mut self, count: usize, depth: usize) -> Result<MpValue, Error> {
            let remaining = self.bytes.len() - self.pos;
            if count.checked_mul(2).is_none_or(|items| items > remaining) {
                return Err(protocol("truncated msgpack packet"));
            }
            let mut map = serde_json::Map::with_capacity(count);
            for _ in 0..count {
                let key = self.parse_object_key(depth + 1)?;
                let value = self.parse_nested_value(depth + 1)?;
                if let MpValue::Value(value) = value {
                    map.insert(key, value);
                }
            }
            Ok(MpValue::Value(Value::Object(map)))
        }

        fn parse_nested_value(&mut self, depth: usize) -> Result<MpValue, Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            let marker = self.take(1)?[0];
            self.parse_nested_marker(marker, depth)
        }

        fn parse_nested_marker(&mut self, marker: u8, depth: usize) -> Result<MpValue, Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            match marker {
                0x00..=0x7f => Ok(MpValue::Value(Value::from(marker))),
                0xe0..=0xff => Ok(MpValue::Value(Value::from(marker as i8))),
                0xc0 => Ok(MpValue::Value(Value::Null)),
                0xc2 => Ok(MpValue::Value(Value::Bool(false))),
                0xc3 => Ok(MpValue::Value(Value::Bool(true))),
                0x80..=0x8f | 0xde | 0xdf => {
                    let count = self.read_map_count(marker)?;
                    self.parse_map_values(count, depth)
                }
                0x90..=0x9f | 0xdc | 0xdd => {
                    let count = self.read_array_count(marker)?;
                    self.parse_array_values(count, depth)
                }
                0xa0..=0xbf | 0xd9 | 0xda | 0xdb => {
                    let text = self
                        .read_str_marker(marker)?
                        .expect("string marker handled above");
                    Ok(MpValue::Value(Value::String(text.to_owned())))
                }
                0xc1 => Err(protocol("invalid msgpack marker")),
                0xc4 => {
                    let len = self.read_len(1)?;
                    self.nested_binary(len)
                }
                0xc5 => {
                    let len = self.read_len(2)?;
                    self.nested_binary(len)
                }
                0xc6 => {
                    let len = self.read_len(4)?;
                    self.nested_binary(len)
                }
                0xc7..=0xc9 => {
                    let width = match marker {
                        0xc7 => 1,
                        0xc8 => 2,
                        _ => 4,
                    };
                    let len = self.read_len(width)?;
                    let kind = self.take(1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.nested_binary(len)
                }
                0xca => {
                    let value = f64::from(f32::from_bits(self.read_uint(4)? as u32));
                    let number = serde_json::Number::from_f64(value)
                        .ok_or_else(|| protocol("non-finite msgpack number"))?;
                    Ok(MpValue::Value(Value::Number(number)))
                }
                0xcb => {
                    let value = f64::from_bits(self.read_uint(8)?);
                    let number = serde_json::Number::from_f64(value)
                        .ok_or_else(|| protocol("non-finite msgpack number"))?;
                    Ok(MpValue::Value(Value::Number(number)))
                }
                0xcc | 0xd0 => {
                    let value = self.read_int_marker(marker)?.expect("integer marker");
                    Ok(MpValue::Value(Value::Number(
                        i64::try_from(value)
                            .map(Into::into)
                            .unwrap_or_else(|_| u64::try_from(value).expect("int range").into()),
                    )))
                }
                0xcd | 0xce | 0xcf | 0xd1 | 0xd2 | 0xd3 => {
                    let value = self.read_int_marker(marker)?.expect("integer marker");
                    let number = i64::try_from(value)
                        .map(serde_json::Number::from)
                        .or_else(|_| u64::try_from(value).map(serde_json::Number::from))
                        .map_err(|_| protocol("unsupported msgpack integer"))?;
                    Ok(MpValue::Value(Value::Number(number)))
                }
                0xd4 => {
                    let kind = self.take(1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.take(1)?;
                    Ok(MpValue::Undefined)
                }
                0xd5..=0xd8 => Err(protocol("unsupported msgpack extension value")),
            }
        }

        fn parse_fast_arg(&mut self, depth: usize) -> Result<Arg, Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            let marker = self.take(1)?[0];
            match marker {
                0xc4 => {
                    let len = self.read_len(1)?;
                    self.fast_binary(len)
                }
                0xc5 => {
                    let len = self.read_len(2)?;
                    self.fast_binary(len)
                }
                0xc6 => {
                    let len = self.read_len(4)?;
                    self.fast_binary(len)
                }
                0xc7..=0xc9 => {
                    let width = match marker {
                        0xc7 => 1,
                        0xc8 => 2,
                        _ => 4,
                    };
                    let len = self.read_len(width)?;
                    let kind = self.take(1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.fast_binary(len)
                }
                _ => match self.parse_nested_marker(marker, depth)? {
                    MpValue::Undefined => Ok(Arg::Json(Value::Null)),
                    MpValue::Value(value) => Ok(Arg::Json(value)),
                },
            }
        }

        fn skip_value(&mut self, depth: usize) -> Result<(), Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            let marker = self.take(1)?[0];
            self.skip_marker(marker, depth)
        }

        fn skip_marker(&mut self, marker: u8, depth: usize) -> Result<(), Error> {
            if depth > MAX_MSGPACK_DEPTH {
                return Err(protocol("msgpack nesting too deep"));
            }
            match marker {
                0x00..=0x7f | 0xe0..=0xff | 0xc0 | 0xc2 | 0xc3 => Ok(()),
                0x80..=0x8f | 0xde | 0xdf => {
                    let count = self.read_map_count(marker)?;
                    let remaining = self.bytes.len() - self.pos;
                    let items = count
                        .checked_mul(2)
                        .filter(|items| *items <= remaining)
                        .ok_or_else(|| protocol("truncated msgpack packet"))?;
                    let _ = items;
                    for _ in 0..count {
                        self.skip_value(depth + 1)?;
                        self.skip_value(depth + 1)?;
                    }
                    Ok(())
                }
                0x90..=0x9f | 0xdc | 0xdd => {
                    let count = self.read_array_count(marker)?;
                    let remaining = self.bytes.len() - self.pos;
                    if count > remaining {
                        return Err(protocol("truncated msgpack packet"));
                    }
                    for _ in 0..count {
                        self.skip_value(depth + 1)?;
                    }
                    Ok(())
                }
                0xa0..=0xbf | 0xd9 | 0xda | 0xdb => {
                    self.read_str_marker(marker)?;
                    Ok(())
                }
                0xc1 => Err(protocol("invalid msgpack marker")),
                0xc4 => {
                    let len = self.read_len(1)?;
                    self.skip_binary(len)
                }
                0xc5 => {
                    let len = self.read_len(2)?;
                    self.skip_binary(len)
                }
                0xc6 => {
                    let len = self.read_len(4)?;
                    self.skip_binary(len)
                }
                0xc7..=0xc9 => {
                    let width = match marker {
                        0xc7 => 1,
                        0xc8 => 2,
                        _ => 4,
                    };
                    let len = self.read_len(width)?;
                    let kind = self.take(1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.skip_binary(len)
                }
                0xca => {
                    self.take(4)?;
                    Ok(())
                }
                0xcb => {
                    self.take(8)?;
                    Ok(())
                }
                0xcc | 0xd0 => {
                    self.take(1)?;
                    Ok(())
                }
                0xcd | 0xd1 => {
                    self.take(2)?;
                    Ok(())
                }
                0xce | 0xd2 => {
                    self.take(4)?;
                    Ok(())
                }
                0xcf | 0xd3 => {
                    self.take(8)?;
                    Ok(())
                }
                0xd4 => {
                    let kind = self.take(1)?[0];
                    if kind != 0 {
                        return Err(protocol("unsupported msgpack extension value"));
                    }
                    self.take(1)?;
                    Ok(())
                }
                0xd5..=0xd8 => Err(protocol("unsupported msgpack extension value")),
            }
        }

        fn parse_data_field(&mut self, fast: bool) -> Result<EData, Error> {
            let marker = self.take(1)?[0];
            // A later duplicate `data` key replaces the earlier one, so attachments/indices
            // from an overwritten value must not leak into the final packet.
            self.attachments.clear();
            self.attachment_index = 0;
            if marker == 0xd4 {
                let kind = self.take(1)?[0];
                if kind != 0 {
                    return Err(protocol("unsupported msgpack extension value"));
                }
                self.take(1)?;
                return Ok(EData::Undefined);
            }
            if fast && matches!(marker, 0x90..=0x9f | 0xdc | 0xdd) {
                let count = self.read_array_count(marker)?;
                let remaining = self.bytes.len() - self.pos;
                if count > remaining {
                    return Err(protocol("truncated msgpack packet"));
                }
                self.store_attachments = false;
                let mut args = Vec::with_capacity(count);
                for _ in 0..count {
                    args.push(self.parse_fast_arg(2)?);
                }
                return Ok(EData::Args(args));
            }
            self.store_attachments = true;
            match self.parse_nested_marker(marker, 1)? {
                MpValue::Undefined => Ok(EData::Undefined),
                MpValue::Value(value) => Ok(EData::Value(value)),
            }
        }

        fn parse_envelope(&mut self, fast: bool) -> Result<Envelope<'a>, Error> {
            let marker = self.take(1)?[0];
            let count = match marker {
                0x80..=0x8f => usize::from(marker & 0x0f),
                0xde => self.read_len(2)?,
                0xdf => self.read_len(4)?,
                _ => return Err(protocol("msgpack packet must be a map")),
            };
            let remaining = self.bytes.len() - self.pos;
            if count.checked_mul(2).is_none_or(|items| items > remaining) {
                return Err(protocol("truncated msgpack packet"));
            }
            let mut envelope = Envelope::default();
            for _ in 0..count {
                let key_marker = self.take(1)?[0];
                let key = if let Some(key) = self.read_str_marker(key_marker)? {
                    Some(key)
                } else {
                    self.skip_marker(key_marker, 1)?;
                    None
                };
                let Some(key) = key else {
                    self.skip_value(1)?;
                    continue;
                };
                match key {
                    "type" => {
                        let value_marker = self.take(1)?[0];
                        envelope.ty =
                            Some(if let Some(number) = self.read_int_marker(value_marker)? {
                                EType::Int(number)
                            } else {
                                self.skip_marker(value_marker, 1)?;
                                EType::Invalid
                            });
                    }
                    "nsp" => {
                        let value_marker = self.take(1)?[0];
                        envelope.nsp =
                            Some(if let Some(nsp) = self.read_str_marker(value_marker)? {
                                ENsp::Str(nsp)
                            } else {
                                self.skip_marker(value_marker, 1)?;
                                ENsp::Invalid
                            });
                    }
                    "id" => {
                        let value_marker = self.take(1)?[0];
                        envelope.id = Some(if value_marker == 0xd4 {
                            let kind = self.take(1)?[0];
                            if kind != 0 {
                                return Err(protocol("unsupported msgpack extension value"));
                            }
                            self.take(1)?;
                            EId::Undefined
                        } else if let Some(number) = self.read_int_marker(value_marker)? {
                            EId::Int(number)
                        } else {
                            self.skip_marker(value_marker, 1)?;
                            EId::Invalid
                        });
                    }
                    "data" => envelope.data = Some(self.parse_data_field(fast)?),
                    _ => self.skip_value(1)?,
                }
            }
            if self.pos != self.bytes.len() {
                return Err(protocol("trailing bytes after msgpack packet"));
            }
            Ok(envelope)
        }
    }

    enum EType {
        Int(i128),
        Invalid,
    }

    enum ENsp<'a> {
        Str(&'a str),
        Invalid,
    }

    enum EId {
        Undefined,
        Int(i128),
        Invalid,
    }

    enum EData {
        Undefined,
        Value(Value),
        Args(Vec<Arg>),
    }

    #[derive(Default)]
    struct Envelope<'a> {
        ty: Option<EType>,
        nsp: Option<ENsp<'a>>,
        id: Option<EId>,
        data: Option<EData>,
    }

    /// Fast MessagePack decode result: EVENT/ACK go straight to argument vectors (binary
    /// attachments are zero-copy slices of the input `Bytes`), while CONNECT/DISCONNECT/
    /// CONNECT_ERROR still produce a regular [`Packet`].
    pub(crate) enum MsgpackDecoded<'a> {
        Event(FastEvent<'a>),
        Ack(FastAck<'a>),
        Packet(Packet),
    }

    fn evaluated_type(envelope: &Envelope<'_>) -> Result<i128, Error> {
        let type_number = match envelope.ty {
            Some(EType::Int(number)) => number,
            _ => return Err(protocol("invalid packet type")),
        };
        if !(0..=4).contains(&type_number) {
            return Err(protocol("invalid packet type"));
        }
        Ok(type_number)
    }

    fn evaluated_id(id: Option<&EId>) -> Result<Option<u64>, Error> {
        match id {
            None | Some(EId::Undefined) => Ok(None),
            Some(EId::Int(number)) => {
                let id = u64::try_from(*number).map_err(|_| protocol("invalid packet id"))?;
                Ok(Some(id))
            }
            Some(EId::Invalid) => Err(protocol("invalid packet id")),
        }
    }

    fn packet_namespace(nsp: &str) -> Cow<'static, str> {
        if nsp == "/" {
            Cow::Borrowed("/")
        } else {
            Cow::Owned(nsp.to_owned())
        }
    }

    fn build_packet(envelope: Envelope<'_>, attachments: Vec<Bytes>) -> Result<Packet, Error> {
        let type_number = evaluated_type(&envelope)?;
        let Some(ENsp::Str(nsp)) = envelope.nsp else {
            return Err(protocol("invalid namespace"));
        };
        let id = evaluated_id(envelope.id.as_ref())?;
        let data = match type_number {
            0 => match envelope.data {
                None | Some(EData::Undefined) => Value::Null,
                Some(EData::Value(value @ Value::Object(_))) => value,
                _ => return Err(protocol("invalid payload")),
            },
            1 => {
                if !matches!(envelope.data, None | Some(EData::Undefined)) {
                    return Err(protocol("invalid payload"));
                }
                Value::Null
            }
            4 => match envelope.data {
                Some(EData::Value(value @ (Value::String(_) | Value::Object(_)))) => value,
                _ => return Err(protocol("invalid payload")),
            },
            _ => {
                let Some(EData::Value(value @ Value::Array(_))) = envelope.data else {
                    return Err(protocol("invalid payload"));
                };
                if value.as_array().is_some_and(Vec::is_empty) {
                    return Err(protocol("invalid payload"));
                }
                value
            }
        };
        let packet_type = match type_number {
            0 => PacketType::Connect,
            1 => PacketType::Disconnect,
            2 if attachments.is_empty() => PacketType::Event,
            2 => PacketType::BinaryEvent,
            3 if attachments.is_empty() => PacketType::Ack,
            3 => PacketType::BinaryAck,
            _ => PacketType::ConnectError,
        };
        if matches!(packet_type, PacketType::Ack | PacketType::BinaryAck) && id.is_none() {
            return Err(protocol("ACK packet requires an id"));
        }
        Ok(Packet {
            packet_type,
            nsp: packet_namespace(nsp),
            data,
            id,
            attachments,
        })
    }

    fn build_fast<'a>(
        envelope: Envelope<'a>,
        attachments: Vec<Bytes>,
        bytes_len: usize,
    ) -> Result<MsgpackDecoded<'a>, Error> {
        let type_number = evaluated_type(&envelope)?;
        if !matches!(type_number, 2 | 3) {
            return build_packet(envelope, attachments).map(MsgpackDecoded::Packet);
        }
        let Some(ENsp::Str(nsp)) = envelope.nsp else {
            return Err(protocol("invalid namespace"));
        };
        let nsp = if nsp == "/" {
            Cow::Borrowed("/")
        } else {
            Cow::Borrowed(nsp)
        };
        let id = evaluated_id(envelope.id.as_ref())?;
        let Some(EData::Args(args)) = envelope.data else {
            return Err(protocol("invalid payload"));
        };
        if args.is_empty() {
            return Err(protocol("invalid payload"));
        }
        if type_number == 3 {
            let Some(id) = id else {
                return Err(protocol("ACK packet requires an id"));
            };
            return Ok(MsgpackDecoded::Ack(FastAck { nsp, id, args }));
        }
        let mut args = args.into_iter();
        let event: CompactString = match args.next().expect("checked non-empty") {
            Arg::Json(Value::String(name)) => name.into(),
            Arg::Json(Value::Number(number)) => number.to_string().into(),
            _ => return Err(protocol("invalid event name")),
        };
        Ok(MsgpackDecoded::Event(FastEvent {
            nsp,
            id,
            event,
            args: args.collect(),
            bytes: bytes_len,
        }))
    }

    pub(crate) fn decode_fast<'a>(data: &'a Bytes) -> Result<MsgpackDecoded<'a>, Error> {
        let mut parser = MsgpackParser::new(data.as_ref(), BinarySource::Bytes(data));
        let envelope = parser.parse_envelope(true)?;
        let attachments = parser.attachments;
        build_fast(envelope, attachments, data.len())
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Packet, Error> {
        let mut parser = MsgpackParser::new(bytes, BinarySource::Slice(bytes));
        let envelope = parser.parse_envelope(false)?;
        let attachments = parser.attachments;
        build_packet(envelope, attachments)
    }

    pub(super) fn packet_to_bytes(
        packet: &Packet,
        id_override: Option<u64>,
        offset: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        let id = if packet.packet_type.has_id() {
            id_override.or(packet.id)
        } else {
            None
        };
        let mut out = Vec::with_capacity(packet_size_hint(packet));
        match packet.packet_type {
            PacketType::Disconnect => {
                if !packet.data.is_null() {
                    return Err(protocol("DISCONNECT packet cannot carry data"));
                }
                write_packet_header(&mut out, 2, 1, &packet.nsp);
            }
            PacketType::Connect => {
                if packet.data.is_null() {
                    write_packet_header(&mut out, 2, 0, &packet.nsp);
                } else if packet.data.is_object() {
                    write_packet_header(&mut out, 3, 0, &packet.nsp);
                    write_str(&mut out, "data");
                    write_json_value(&mut out, &packet.data, &packet.attachments);
                } else {
                    return Err(protocol("CONNECT payload must be an object"));
                }
            }
            PacketType::ConnectError => {
                if packet.data.is_string() || packet.data.is_object() {
                    write_packet_header(&mut out, 3, 4, &packet.nsp);
                    write_str(&mut out, "data");
                    write_json_value(&mut out, &packet.data, &packet.attachments);
                } else {
                    return Err(protocol("CONNECT_ERROR payload must be a string or object"));
                }
            }
            PacketType::Event | PacketType::BinaryEvent => {
                let Some(values) = packet.data.as_array() else {
                    return Err(protocol("EVENT payload must be an array"));
                };
                if values.is_empty() {
                    return Err(protocol("EVENT payload must not be empty"));
                }
                let extra = offset.filter(|offset| !offset.is_empty());
                let field_count = 3 + usize::from(id.is_some());
                write_packet_header(&mut out, field_count, 2, &packet.nsp);
                write_str(&mut out, "data");
                write_array_len(&mut out, values.len() + usize::from(extra.is_some()));
                for value in values {
                    write_json_value(&mut out, value, &packet.attachments);
                }
                if let Some(offset) = extra {
                    write_str(&mut out, offset);
                }
                if let Some(id) = id {
                    write_str(&mut out, "id");
                    write_uint(&mut out, id);
                }
            }
            PacketType::Ack | PacketType::BinaryAck => {
                let Some(values) = packet.data.as_array() else {
                    return Err(protocol("ACK payload must be an array"));
                };
                let Some(id) = id else {
                    return Err(protocol("ACK packet requires an id"));
                };
                write_packet_header(&mut out, 4, 3, &packet.nsp);
                write_str(&mut out, "data");
                write_array_len(&mut out, values.len());
                for value in values {
                    write_json_value(&mut out, value, &packet.attachments);
                }
                write_str(&mut out, "id");
                write_uint(&mut out, id);
            }
        }
        Ok(out)
    }

    pub(super) fn event_to_bytes(
        nsp: &str,
        event: &str,
        args: &[Arg],
        id: Option<u64>,
        offset: Option<&str>,
    ) -> Result<Vec<u8>, Error> {
        let extra = offset.filter(|offset| !offset.is_empty());
        let mut out = Vec::with_capacity(args_size_hint(nsp, args));
        write_packet_header(&mut out, 3 + usize::from(id.is_some()), 2, nsp);
        write_str(&mut out, "data");
        write_array_len(&mut out, 1 + args.len() + usize::from(extra.is_some()));
        write_str(&mut out, event);
        for arg in args {
            write_arg(&mut out, arg);
        }
        if let Some(offset) = extra {
            write_str(&mut out, offset);
        }
        if let Some(id) = id {
            write_str(&mut out, "id");
            write_uint(&mut out, id);
        }
        Ok(out)
    }

    pub(super) fn ack_to_bytes(nsp: &str, id: u64, args: &[Arg]) -> Result<Vec<u8>, Error> {
        let mut out = Vec::with_capacity(args_size_hint(nsp, args));
        write_packet_header(&mut out, 4, 3, nsp);
        write_str(&mut out, "data");
        write_array_len(&mut out, args.len());
        for arg in args {
            write_arg(&mut out, arg);
        }
        write_str(&mut out, "id");
        write_uint(&mut out, id);
        Ok(out)
    }

    pub(super) fn connect_to_bytes(nsp: &str, sid: &str, pid: Option<&str>) -> Vec<u8> {
        let mut out = Vec::with_capacity(64);
        write_packet_header(&mut out, 3, 0, nsp);
        write_str(&mut out, "data");
        write_map_len(&mut out, 1 + usize::from(pid.is_some()));
        write_str(&mut out, "sid");
        write_str(&mut out, sid);
        if let Some(pid) = pid {
            write_str(&mut out, "pid");
            write_str(&mut out, pid);
        }
        out
    }

    /// Decode a MessagePack string value starting at `pos` without allocating, returning
    /// `Ok(None)` when the value is not a string. Used to match top-level map keys.
    fn mp_str_value(bytes: &[u8], pos: usize) -> Result<Option<&str>, Error> {
        let Some(&marker) = bytes.get(pos) else {
            return Ok(None);
        };
        let (len, header) = match marker {
            0xa0..=0xbf => (usize::from(marker & 0x1f), 1usize),
            0xd9 => {
                let Some(&len) = bytes.get(pos + 1) else {
                    return Err(protocol("truncated msgpack packet"));
                };
                (usize::from(len), 2)
            }
            0xda => {
                let Some(slice) = bytes.get(pos + 1..pos + 3) else {
                    return Err(protocol("truncated msgpack packet"));
                };
                (usize::from(u16::from_be_bytes([slice[0], slice[1]])), 3)
            }
            0xdb => {
                let Some(slice) = bytes.get(pos + 1..pos + 5) else {
                    return Err(protocol("truncated msgpack packet"));
                };
                (
                    u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize,
                    5,
                )
            }
            _ => return Ok(None),
        };
        let start = pos
            .checked_add(header)
            .ok_or_else(|| protocol("truncated msgpack packet"))?;
        let end = start
            .checked_add(len)
            .ok_or_else(|| protocol("truncated msgpack packet"))?;
        let slice = bytes
            .get(start..end)
            .ok_or_else(|| protocol("truncated msgpack packet"))?;
        let text =
            std::str::from_utf8(slice).map_err(|_| protocol("invalid UTF-8 in msgpack string"))?;
        Ok(Some(text))
    }

    /// Parse a MessagePack array header at `pos`, returning `(element_count, header_len)`.
    fn mp_array_header(bytes: &[u8], pos: usize) -> Option<(usize, usize)> {
        let marker = *bytes.get(pos)?;
        match marker {
            0x90..=0x9f => Some((usize::from(marker & 0x0f), 1)),
            0xdc => {
                let slice = bytes.get(pos + 1..pos + 3)?;
                Some((usize::from(u16::from_be_bytes([slice[0], slice[1]])), 3))
            }
            0xdd => {
                let slice = bytes.get(pos + 1..pos + 5)?;
                Some((
                    u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize,
                    5,
                ))
            }
            _ => None,
        }
    }

    /// Splice a recovery offset into an already encoded EVENT/ACK packet by appending it to
    /// each top-level MessagePack `data` array. The original bytes (including other fields
    /// and integer widths) are copied verbatim instead of decoding and re-encoding a tree.
    pub(super) fn append_offset(bytes: &[u8], offset: &str) -> Result<Vec<u8>, Error> {
        let Some(&marker) = bytes.first() else {
            return Err(protocol("truncated msgpack packet"));
        };
        let (count, header_end) = match marker {
            0x80..=0x8f => (usize::from(marker & 0x0f), 1usize),
            0xde => {
                let Some(slice) = bytes.get(1..3) else {
                    return Err(protocol("truncated msgpack packet"));
                };
                (usize::from(u16::from_be_bytes([slice[0], slice[1]])), 3)
            }
            0xdf => {
                let Some(slice) = bytes.get(1..5) else {
                    return Err(protocol("truncated msgpack packet"));
                };
                (
                    u32::from_be_bytes([slice[0], slice[1], slice[2], slice[3]]) as usize,
                    5,
                )
            }
            _ => {
                // Non-map top-level values are validated and returned unchanged.
                MsgpackValidator::validate(bytes)?;
                return Ok(bytes.to_vec());
            }
        };
        let mut scanner = MsgpackValidator {
            pos: header_end,
            bins: 0,
            validate_utf8: true,
        };
        // (value_start, contents_start, value_end, element_count). Keep a single inline
        // entry for the common packet; only a malformed/duplicate `data` map allocates a Vec.
        type Range = (usize, usize, usize, usize);
        let mut single: Option<Range> = None;
        let mut extra: Vec<Range> = Vec::new();
        for _ in 0..count {
            let key_start = scanner.pos;
            scanner.value(bytes, 1)?;
            let value_start = scanner.pos;
            scanner.value(bytes, 1)?;
            let value_end = scanner.pos;
            if let Some("data") = mp_str_value(bytes, key_start)?
                && let Some((array_count, array_header_len)) = mp_array_header(bytes, value_start)
            {
                let contents_start = value_start + array_header_len;
                let Some(next_count) = array_count.checked_add(1) else {
                    return Err(protocol("msgpack array too large"));
                };
                if next_count > u32::MAX as usize {
                    return Err(protocol("msgpack array too large"));
                }
                let range = (value_start, contents_start, value_end, array_count);
                if extra.is_empty() {
                    if let Some(existing) = single.take() {
                        extra.push(existing);
                        extra.push(range);
                    } else {
                        single = Some(range);
                    }
                } else {
                    extra.push(range);
                }
            }
        }
        if scanner.pos != bytes.len() {
            return Err(protocol("trailing bytes after msgpack packet"));
        }
        let range_count = usize::from(single.is_some()) + extra.len();
        if range_count == 0 {
            return Ok(bytes.to_vec());
        }
        let mut out = Vec::with_capacity(bytes.len() + range_count * (offset.len() + 5));
        let mut last = 0usize;
        let apply = |range: Range, out: &mut Vec<u8>, last: &mut usize| {
            let (value_start, contents_start, value_end, array_count) = range;
            out.extend_from_slice(&bytes[*last..value_start]);
            write_array_len(out, array_count + 1);
            out.extend_from_slice(&bytes[contents_start..value_end]);
            write_str(out, offset);
            *last = value_end;
        };
        if let Some(range) = single {
            apply(range, &mut out, &mut last);
        }
        for range in extra {
            apply(range, &mut out, &mut last);
        }
        out.extend_from_slice(&bytes[last..]);
        Ok(out)
    }
}

#[cfg(feature = "msgpack")]
pub(crate) use msgpack_codec::{MsgpackDecoded, decode_fast as decode_msgpack_fast};

/// Decode a MessagePack-encoded Socket.IO packet (as produced by `socket.io-msgpack-parser`).
///
/// Exposed so fuzz targets and protocol diagnostics can exercise the parser directly.
#[cfg(feature = "msgpack")]
pub fn decode_msgpack(bytes: &[u8]) -> Result<Packet, Error> {
    msgpack_codec::decode(bytes)
}

/// Whether `value` is a default-parser binary placeholder and which attachment it points to.
pub fn placeholder_index(value: &Value) -> Option<usize> {
    let object = value.as_object()?;
    if object.get("_placeholder").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    object
        .get("num")
        .and_then(Value::as_u64)
        .map(|num| num as usize)
}

/// Turn arguments into a JSON data array plus the extracted binary attachments.
fn pack_args(args: Vec<Arg>) -> (Value, Vec<Bytes>) {
    let mut attachments = Vec::new();
    let mut values = Vec::with_capacity(args.len());
    for arg in args {
        match arg {
            Arg::Json(value) => values.push(value),
            Arg::Binary(bytes) => {
                let index = attachments.len();
                attachments.push(bytes);
                values.push(json!({ "_placeholder": true, "num": index }));
            }
        }
    }
    (Value::Array(values), attachments)
}

/// Reassembles Socket.IO packets that carry binary attachments.
///
/// A `BINARY_EVENT`/`BINARY_ACK` text packet is followed by as many binary frames as its
/// header announces. Feed text packets to [`Decoder::decode_text`] and binary frames to
/// [`Decoder::decode_binary`] in order.
#[derive(Debug, Default)]
pub struct Decoder {
    pending: Option<PendingBinary>,
    #[cfg(not(feature = "msgpack"))]
    pending_fast: Option<PendingFastBinary>,
}

#[derive(Debug)]
struct PendingBinary {
    packet: Packet,
    expected: usize,
    /// Logical wire byte weight accumulated from the text header and binary frames.
    bytes: usize,
}

/// Maximum attachment slots preallocated for a pending binary header. Normal packets carry
/// a handful of attachments; capping avoids an attacker reserving a large Vec by declaring
/// the protocol maximum and never sending the frames.
#[cfg(not(feature = "msgpack"))]
const MAX_PREALLOCATED_BINARY_ATTACHMENTS: usize = 16;

/// One top-level argument of a default-parser `BINARY_EVENT`/`BINARY_ACK` header whose
/// binary placeholder resolution is deferred until the attachment frames arrive.
#[cfg(not(feature = "msgpack"))]
#[derive(Debug)]
enum DeferredValue {
    Json(Value),
    Attachment(usize),
}

#[cfg(not(feature = "msgpack"))]
#[derive(Debug)]
struct DeferredArg(DeferredValue);

#[cfg(not(feature = "msgpack"))]
impl<'de> Deserialize<'de> for DeferredArg {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DeferredArgVisitor;

        fn value_to_deferred<E: de::Error>(value: Value) -> Result<DeferredArg, E> {
            Ok(DeferredArg(DeferredValue::Json(value)))
        }

        impl<'de> Visitor<'de> for DeferredArgVisitor {
            type Value = DeferredArg;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a JSON argument or binary placeholder")
            }

            fn visit_bool<E: de::Error>(self, value: bool) -> Result<Self::Value, E> {
                value_to_deferred(Value::Bool(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                value_to_deferred(Value::Number(value.into()))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                value_to_deferred(Value::Number(value.into()))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                let number = serde_json::Number::from_f64(value)
                    .ok_or_else(|| E::custom("JSON number must be finite"))?;
                value_to_deferred(Value::Number(number))
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                value_to_deferred(Value::String(value.to_owned()))
            }

            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                value_to_deferred(Value::String(value))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                value_to_deferred(Value::Null)
            }

            fn visit_none<E: de::Error>(self) -> Result<Self::Value, E> {
                value_to_deferred(Value::Null)
            }

            fn visit_some<D: Deserializer<'de>>(
                self,
                deserializer: D,
            ) -> Result<Self::Value, D::Error> {
                DeferredArg::deserialize(deserializer)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut values = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(1024));
                while let Some(value) = seq.next_element::<Value>()? {
                    values.push(value);
                }
                value_to_deferred(Value::Array(values))
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                // Recognise a top-level binary placeholder without allocating a temporary
                // `serde_json::Map`. Duplicate keys follow JSON last-value-wins semantics.
                let mut placeholder: Option<Value> = None;
                let mut num: Option<Value> = None;
                let mut rest = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    let value = map.next_value::<Value>()?;
                    match key.as_str() {
                        "_placeholder" => placeholder = Some(value),
                        "num" => num = Some(value),
                        _ => {
                            rest.insert(key, value);
                        }
                    }
                }
                if placeholder.as_ref().and_then(Value::as_bool) == Some(true)
                    && let Some(index) = num.as_ref().and_then(Value::as_u64)
                {
                    return Ok(DeferredArg(DeferredValue::Attachment(index as usize)));
                }
                if let Some(value) = placeholder {
                    rest.insert("_placeholder".to_owned(), value);
                }
                if let Some(value) = num {
                    rest.insert("num".to_owned(), value);
                }
                value_to_deferred(Value::Object(rest))
            }
        }

        deserializer.deserialize_any(DeferredArgVisitor)
    }
}

#[cfg(not(feature = "msgpack"))]
struct BinaryEventPayload {
    event: CompactString,
    args: Vec<DeferredArg>,
}

#[cfg(not(feature = "msgpack"))]
impl<'de> Deserialize<'de> for BinaryEventPayload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BinaryEventVisitor;

        impl<'de> Visitor<'de> for BinaryEventVisitor {
            type Value = BinaryEventPayload;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Socket.IO binary event array")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let event = seq
                    .next_element::<EventName>()?
                    .ok_or_else(|| de::Error::custom("EVENT payload must not be empty"))?
                    .0;
                let mut args =
                    Vec::with_capacity(seq.size_hint().unwrap_or(0).saturating_sub(1).min(256));
                while let Some(arg) = seq.next_element::<DeferredArg>()? {
                    args.push(arg);
                }
                Ok(BinaryEventPayload { event, args })
            }
        }

        deserializer.deserialize_seq(BinaryEventVisitor)
    }
}

#[cfg(not(feature = "msgpack"))]
struct DeferredArgs(Vec<DeferredArg>);

#[cfg(not(feature = "msgpack"))]
impl<'de> Deserialize<'de> for DeferredArgs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DeferredArgsVisitor;

        impl<'de> Visitor<'de> for DeferredArgsVisitor {
            type Value = DeferredArgs;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Socket.IO acknowledgement array")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut args = Vec::with_capacity(seq.size_hint().unwrap_or(0).min(256));
                while let Some(arg) = seq.next_element::<DeferredArg>()? {
                    args.push(arg);
                }
                Ok(DeferredArgs(args))
            }
        }

        deserializer.deserialize_seq(DeferredArgsVisitor)
    }
}

#[cfg(not(feature = "msgpack"))]
#[derive(Debug)]
enum PendingFastKind {
    Event {
        nsp: Cow<'static, str>,
        id: Option<u64>,
        event: CompactString,
        args: Vec<DeferredArg>,
    },
    Ack {
        nsp: Cow<'static, str>,
        id: u64,
        args: Vec<DeferredArg>,
    },
}

/// Pending `BINARY_EVENT`/`BINARY_ACK` header parsed without an intermediate Value tree.
#[cfg(not(feature = "msgpack"))]
#[derive(Debug)]
pub(crate) struct PendingFastBinary {
    kind: PendingFastKind,
    expected: usize,
    attachments: Vec<Bytes>,
    bytes: usize,
}

#[cfg(not(feature = "msgpack"))]
impl PendingFastBinary {
    fn parse(input: &str) -> Result<Option<Self>, Error> {
        let bytes = input.as_bytes();
        let Some(&first) = bytes.first() else {
            return Ok(None);
        };
        if first != b'5' && first != b'6' {
            return Ok(None);
        }
        let is_event = first == b'5';
        let mut index = 1usize;
        let count_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == count_start || index >= bytes.len() || bytes[index] != b'-' {
            return Err(Error::Protocol(
                "binary packet must declare its attachment count (`<n>-`)".into(),
            ));
        }
        let expected = input[count_start..index]
            .parse::<usize>()
            .map_err(|_| Error::Protocol("invalid attachment count".into()))?;
        if expected == 0 {
            return Err(Error::Protocol(
                "binary packet must have at least one attachment".into(),
            ));
        }
        if expected > MAX_BINARY_ATTACHMENTS {
            return Err(Error::Protocol("too many binary attachments".into()));
        }
        index += 1;

        let nsp: Cow<'static, str> = if index < bytes.len() && bytes[index] == b'/' {
            let start = index;
            while index < bytes.len() && bytes[index] != b',' {
                index += 1;
            }
            if index >= bytes.len() {
                return Err(Error::Protocol(
                    "namespace must be followed by a comma".into(),
                ));
            }
            let nsp = &input[start..index];
            index += 1;
            if nsp == "/" {
                Cow::Borrowed("/")
            } else {
                Cow::Owned(nsp.to_owned())
            }
        } else {
            Cow::Borrowed("/")
        };

        let id_start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        let has_id = index > id_start;
        if !is_event && !has_id {
            return Err(Error::Protocol("ACK packet requires an id".into()));
        }
        let id = if has_id {
            Some(
                input[id_start..index]
                    .parse::<u64>()
                    .map_err(|_| Error::Protocol("invalid acknowledgement id".into()))?,
            )
        } else {
            None
        };

        let payload = &input[index..];
        if payload.is_empty() || !payload.trim_start().starts_with('[') {
            return Err(Error::Protocol(if is_event {
                "EVENT payload must be an array".into()
            } else {
                "ACK payload must be an array".into()
            }));
        }
        let kind = if is_event {
            let parsed: BinaryEventPayload = serde_json::from_str(payload)
                .map_err(|error| Error::Protocol(format!("invalid JSON payload: {error}")))?;
            PendingFastKind::Event {
                nsp,
                id,
                event: parsed.event,
                args: parsed.args,
            }
        } else {
            let parsed: DeferredArgs = serde_json::from_str(payload)
                .map_err(|error| Error::Protocol(format!("invalid JSON payload: {error}")))?;
            PendingFastKind::Ack {
                nsp,
                id: id.expect("required id checked above"),
                args: parsed.0,
            }
        };
        Ok(Some(Self {
            kind,
            expected,
            attachments: Vec::with_capacity(expected.min(MAX_PREALLOCATED_BINARY_ATTACHMENTS)),
            bytes: input.len(),
        }))
    }
}

/// Result of a fast default-parser binary header + attachments assembly.
#[cfg(not(feature = "msgpack"))]
pub(crate) enum FastBinaryDecoded {
    Event(FastEvent<'static>),
    Ack(FastAck<'static>),
}

#[cfg(not(feature = "msgpack"))]
fn resolve_deferred_arg(arg: DeferredArg, attachments: &[Bytes]) -> Arg {
    match arg.0 {
        DeferredValue::Json(value) => Arg::Json(value),
        DeferredValue::Attachment(index) => match attachments.get(index) {
            Some(bytes) => Arg::Binary(bytes.clone()),
            None => {
                let mut map = serde_json::Map::with_capacity(2);
                map.insert("_placeholder".to_owned(), Value::Bool(true));
                map.insert("num".to_owned(), Value::from(index as u64));
                Arg::Json(Value::Object(map))
            }
        },
    }
}

#[cfg(not(feature = "msgpack"))]
fn resolve_deferred_args(args: Vec<DeferredArg>, attachments: &[Bytes]) -> Vec<Arg> {
    args.into_iter()
        .map(|arg| resolve_deferred_arg(arg, attachments))
        .collect()
}

impl Decoder {
    /// Create an empty decoder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the decoder is waiting for binary attachments.
    pub fn is_pending(&self) -> bool {
        #[cfg(not(feature = "msgpack"))]
        {
            self.pending.is_some() || self.pending_fast.is_some()
        }
        #[cfg(feature = "msgpack")]
        {
            self.pending.is_some()
        }
    }

    /// Feed the text part of an Engine.IO message frame (without the leading `4`).
    ///
    /// Returns `Ok(Some(packet))` when the packet is complete, `Ok(None)` when binary
    /// attachments are still expected, and an error for malformed packets.
    pub fn decode_text(&mut self, input: &str) -> Result<Option<Packet>, Error> {
        self.decode_text_measured(input)
            .map(|completed| completed.map(|(packet, _)| packet))
    }

    /// Like [`Self::decode_text`], also returning the accumulated wire byte weight when the
    /// packet completes immediately or after binary attachment frames.
    pub(crate) fn decode_text_measured(
        &mut self,
        input: &str,
    ) -> Result<Option<(Packet, usize)>, Error> {
        if self.is_pending() {
            return Err(Error::Protocol(
                "received a text packet while waiting for binary attachments".into(),
            ));
        }
        let (packet, expected) = parse_text(input)?;
        if expected == 0 {
            Ok(Some((packet, input.len())))
        } else {
            self.pending = Some(PendingBinary {
                packet,
                expected,
                bytes: input.len(),
            });
            Ok(None)
        }
    }

    /// Feed one binary attachment frame. Returns the complete packet once the last
    /// announced attachment has arrived.
    pub fn decode_binary(&mut self, data: Bytes) -> Result<Option<Packet>, Error> {
        self.decode_binary_measured(data)
            .map(|completed| completed.map(|(packet, _)| packet))
    }

    /// Like [`Self::decode_binary`], also returning the accumulated wire byte weight
    /// (`text header + all binary frames`) when the packet completes.
    pub(crate) fn decode_binary_measured(
        &mut self,
        data: Bytes,
    ) -> Result<Option<(Packet, usize)>, Error> {
        #[cfg(not(feature = "msgpack"))]
        if self.pending_fast.is_some() {
            return Err(Error::Protocol(
                "pending binary packet requires the fast decoder path".into(),
            ));
        }
        let Some(pending) = self.pending.as_mut() else {
            return Err(Error::Protocol(
                "received an unexpected binary attachment".into(),
            ));
        };
        if pending.packet.attachments.len() >= pending.expected {
            return Err(Error::Protocol("too many binary attachments".into()));
        }
        pending.bytes = pending.bytes.saturating_add(data.len());
        pending.packet.attachments.push(data);
        if pending.packet.attachments.len() == pending.expected {
            let pending = self.pending.take().expect("pending packet exists");
            Ok(Some((pending.packet, pending.bytes)))
        } else {
            Ok(None)
        }
    }
}

/// An EVENT packet parsed straight into event name + arguments, skipping the intermediate
/// `serde_json::Value` array that [`Packet::data`] would hold. Used by the plain JSON fast
/// path and by the MessagePack direct decoder.
#[derive(Debug)]
pub(crate) struct FastEvent<'a> {
    /// Borrows the namespace slice straight from the input frame (non-root namespaces no
    /// longer allocate a `String` per inbound event); root uses a static `"/"`.
    pub nsp: Cow<'a, str>,
    pub id: Option<u64>,
    pub event: CompactString,
    pub args: Vec<Arg>,
    /// Raw frame byte length, used as the inbound queue weight without walking the parsed
    /// JSON argument tree a second time.
    pub bytes: usize,
}

/// First element of an EVENT payload, parsed without an intermediate `Value`.
#[cfg(not(feature = "msgpack"))]
struct EventName(CompactString);

#[cfg(not(feature = "msgpack"))]
impl<'de> Deserialize<'de> for EventName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EventNameVisitor;

        impl Visitor<'_> for EventNameVisitor {
            type Value = EventName;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string or number event name")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(EventName(value.into()))
            }

            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(EventName(value.into()))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                Ok(EventName(
                    serde_json::Number::from(value).to_string().into(),
                ))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(EventName(
                    serde_json::Number::from(value).to_string().into(),
                ))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                serde_json::Number::from_f64(value)
                    .map(|number| EventName(number.to_string().into()))
                    .ok_or_else(|| E::custom("EVENT name number must be finite"))
            }
        }

        deserializer.deserialize_any(EventNameVisitor)
    }
}

#[cfg(not(feature = "msgpack"))]
struct EventPayload {
    event: CompactString,
    args: Vec<Arg>,
}

#[cfg(not(feature = "msgpack"))]
impl<'de> Deserialize<'de> for EventPayload {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EventVisitor;

        impl<'de> Visitor<'de> for EventVisitor {
            type Value = EventPayload;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a Socket.IO event array")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let event = seq
                    .next_element::<EventName>()?
                    .ok_or_else(|| de::Error::custom("EVENT payload must not be empty"))?
                    .0;
                let mut args = Vec::with_capacity(seq.size_hint().unwrap_or(0).saturating_sub(1));
                while let Some(arg) = seq.next_element::<Arg>()? {
                    args.push(arg);
                }
                Ok(EventPayload { event, args })
            }
        }

        deserializer.deserialize_seq(EventVisitor)
    }
}

/// A plain ACK packet (`3…`) parsed straight into id + arguments without building the
/// intermediate `Packet`/`Value` tree.
#[derive(Debug)]
pub(crate) struct FastAck<'a> {
    /// Borrows the namespace slice from the input frame; root uses a static `"/"`.
    pub nsp: Cow<'a, str>,
    pub id: u64,
    pub args: Vec<Arg>,
}

#[cfg(not(feature = "msgpack"))]
impl Decoder {
    /// Fast path for plain EVENT packets (`2…`): parse the event name and arguments directly
    /// into `(String, Vec<Arg>)` without building the intermediate `Value` tree used by
    /// [`Decoder::decode_text`]. Returns `None` when this decoder is waiting for binary
    /// attachments or the packet is not a plain EVENT, in which case callers should fall
    /// back to [`Decoder::decode_text`].
    pub(crate) fn decode_event_fast<'a>(
        &mut self,
        input: &'a str,
    ) -> Option<Result<FastEvent<'a>, Error>> {
        if self.is_pending() {
            return None;
        }
        decode_plain_event(input)
    }

    /// Fast path for plain ACK packets (`3…`): parse id + arguments directly into
    /// `Vec<Arg>` without the intermediate `Packet`/`Value` tree.
    pub(crate) fn decode_ack_fast<'a>(
        &mut self,
        input: &'a str,
    ) -> Option<Result<FastAck<'a>, Error>> {
        if self.is_pending() {
            return None;
        }
        decode_plain_ack(input)
    }

    /// Fast path for default-parser binary headers (`5…` / `6…`): parse attachment count,
    /// namespace, id and JSON arguments into deferred top-level placeholders without
    /// building a `Packet`/`Value` tree. Returns `None` when the packet is not a binary
    /// header or another packet is already pending.
    pub(crate) fn decode_binary_header_fast(&mut self, input: &str) -> Option<Result<(), Error>> {
        if self.pending.is_some() || self.pending_fast.is_some() {
            return None;
        }
        match PendingFastBinary::parse(input) {
            Ok(Some(pending)) => {
                self.pending_fast = Some(pending);
                Some(Ok(()))
            }
            Ok(None) => None,
            Err(error) => Some(Err(error)),
        }
    }

    /// Whether the pending binary packet uses the fast deferred-placeholder path.
    pub(crate) fn has_fast_pending(&self) -> bool {
        self.pending_fast.is_some()
    }

    /// Feed one binary attachment to the fast pending packet state, returning the assembled
    /// fast event/ack once the last announced attachment arrives.
    pub(crate) fn decode_binary_fast(
        &mut self,
        data: Bytes,
    ) -> Result<Option<FastBinaryDecoded>, Error> {
        let Some(pending) = self.pending_fast.as_mut() else {
            return Err(Error::Protocol(
                "received an unexpected binary attachment".into(),
            ));
        };
        if pending.attachments.len() >= pending.expected {
            return Err(Error::Protocol("too many binary attachments".into()));
        }
        pending.bytes = pending.bytes.saturating_add(data.len());
        pending.attachments.push(data);
        if pending.attachments.len() < pending.expected {
            return Ok(None);
        }
        let pending = self.pending_fast.take().expect("pending packet exists");
        let PendingFastBinary {
            kind,
            attachments,
            bytes,
            ..
        } = pending;
        match kind {
            PendingFastKind::Event {
                nsp,
                id,
                event,
                args,
            } => Ok(Some(FastBinaryDecoded::Event(FastEvent {
                nsp,
                id,
                event,
                args: resolve_deferred_args(args, &attachments),
                bytes,
            }))),
            PendingFastKind::Ack { nsp, id, args } => Ok(Some(FastBinaryDecoded::Ack(FastAck {
                nsp,
                id,
                args: resolve_deferred_args(args, &attachments),
            }))),
        }
    }
}

/// Parse a plain EVENT frame without touching `Decoder` state. Returns `None` when `input`
/// is not an EVENT packet (`2…`); callers are responsible for checking that binary
/// assembly is not pending.
#[cfg(not(feature = "msgpack"))]
pub(crate) fn decode_plain_event(input: &str) -> Option<Result<FastEvent<'_>, Error>> {
    if !input.starts_with('2') {
        return None;
    }
    Some(parse_plain_event(input))
}

/// Parse a plain ACK frame without touching `Decoder` state. Returns `None` when `input` is
/// not an ACK packet (`3…`).
#[cfg(not(feature = "msgpack"))]
pub(crate) fn decode_plain_ack(input: &str) -> Option<Result<FastAck<'_>, Error>> {
    if !input.starts_with('3') {
        return None;
    }
    Some(parse_plain_ack(input))
}

#[cfg(not(feature = "msgpack"))]
fn parse_plain_ack(input: &str) -> Result<FastAck<'_>, Error> {
    let bytes = input.as_bytes();
    let mut index = 1usize;
    let nsp: Cow<'_, str> = if index < bytes.len() && bytes[index] == b'/' {
        let start = index;
        while index < bytes.len() && bytes[index] != b',' {
            index += 1;
        }
        if index >= bytes.len() {
            return Err(Error::Protocol(
                "namespace must be followed by a comma".into(),
            ));
        }
        let nsp = Cow::Borrowed(&input[start..index]);
        index += 1;
        nsp
    } else {
        Cow::Borrowed("/")
    };
    let start = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index == start {
        return Err(Error::Protocol("ACK packet requires an id".into()));
    }
    let id = input[start..index]
        .parse::<u64>()
        .map_err(|_| Error::Protocol("invalid acknowledgement id".into()))?;
    let payload = &input[index..];
    if payload.is_empty() || !payload.trim_start().starts_with('[') {
        return Err(Error::Protocol("ACK payload must be an array".into()));
    }
    let args: Vec<Arg> = serde_json::from_str(payload)
        .map_err(|error| Error::Protocol(format!("invalid JSON payload: {error}")))?;
    Ok(FastAck { nsp, id, args })
}

#[cfg(not(feature = "msgpack"))]
fn parse_plain_event(input: &str) -> Result<FastEvent<'_>, Error> {
    let bytes = input.as_bytes();
    let mut index = 1usize;
    let nsp: Cow<'_, str> = if index < bytes.len() && bytes[index] == b'/' {
        let start = index;
        while index < bytes.len() && bytes[index] != b',' {
            index += 1;
        }
        if index >= bytes.len() {
            return Err(Error::Protocol(
                "namespace must be followed by a comma".into(),
            ));
        }
        let nsp = Cow::Borrowed(&input[start..index]);
        index += 1;
        nsp
    } else {
        Cow::Borrowed("/")
    };
    let mut id = None;
    let start = index;
    while index < bytes.len() && bytes[index].is_ascii_digit() {
        index += 1;
    }
    if index > start {
        id = Some(
            input[start..index]
                .parse::<u64>()
                .map_err(|_| Error::Protocol("invalid acknowledgement id".into()))?,
        );
    }
    let payload = &input[index..];
    if payload.is_empty() || !payload.trim_start().starts_with('[') {
        return Err(Error::Protocol("EVENT payload must be an array".into()));
    }
    let parsed: EventPayload = serde_json::from_str(payload)
        .map_err(|error| Error::Protocol(format!("invalid JSON payload: {error}")))?;
    Ok(FastEvent {
        nsp,
        id,
        event: parsed.event,
        args: parsed.args,
        bytes: input.len(),
    })
}

/// Parse the text part of a packet, returning the packet and the number of binary
/// attachments still expected.
fn parse_text(input: &str) -> Result<(Packet, usize), Error> {
    let bytes = input.as_bytes();
    let Some(&first) = bytes.first() else {
        return Err(Error::Protocol("empty Socket.IO packet".into()));
    };
    if !first.is_ascii_digit() {
        return Err(Error::Protocol(format!(
            "invalid packet type `{}`",
            char::from(first)
        )));
    }
    let packet_type = PacketType::from_u8(first - b'0')
        .ok_or_else(|| Error::Protocol(format!("unknown packet type `{}`", char::from(first))))?;

    let mut index = 1usize;
    let mut expected = 0usize;
    if packet_type.is_binary() {
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index == start || index >= bytes.len() || bytes[index] != b'-' {
            return Err(Error::Protocol(
                "binary packet must declare its attachment count (`<n>-`)".into(),
            ));
        }
        expected = input[start..index]
            .parse::<usize>()
            .map_err(|_| Error::Protocol("invalid attachment count".into()))?;
        if expected == 0 {
            return Err(Error::Protocol(
                "binary packet must have at least one attachment".into(),
            ));
        }
        if expected > MAX_BINARY_ATTACHMENTS {
            return Err(Error::Protocol("too many binary attachments".into()));
        }
        index += 1;
    }

    let nsp: Cow<'static, str> = if index < bytes.len() && bytes[index] == b'/' {
        let start = index;
        while index < bytes.len() && bytes[index] != b',' {
            index += 1;
        }
        if index >= bytes.len() {
            return Err(Error::Protocol(
                "namespace must be followed by a comma".into(),
            ));
        }
        let nsp = Cow::Owned(input[start..index].to_owned());
        index += 1;
        nsp
    } else {
        // Main namespace: borrow the static "/" instead of allocating per event.
        Cow::Borrowed("/")
    };

    let mut id = None;
    if packet_type.has_id() {
        let start = index;
        while index < bytes.len() && bytes[index].is_ascii_digit() {
            index += 1;
        }
        if index > start {
            id = Some(
                input[start..index]
                    .parse::<u64>()
                    .map_err(|_| Error::Protocol("invalid acknowledgement id".into()))?,
            );
        }
    }

    let payload = &input[index..];
    let data = if payload.is_empty() {
        Value::Null
    } else {
        serde_json::from_str::<Value>(payload)
            .map_err(|error| Error::Protocol(format!("invalid JSON payload: {error}")))?
    };

    match packet_type {
        PacketType::Event | PacketType::BinaryEvent => {
            let Some(values) = data.as_array() else {
                return Err(Error::Protocol("EVENT payload must be an array".into()));
            };
            if values.is_empty() {
                return Err(Error::Protocol("EVENT payload must not be empty".into()));
            }
        }
        PacketType::Ack | PacketType::BinaryAck => {
            if !data.is_array() {
                return Err(Error::Protocol("ACK payload must be an array".into()));
            }
            if id.is_none() {
                return Err(Error::Protocol("ACK packet requires an id".into()));
            }
        }
        PacketType::Connect | PacketType::ConnectError => {
            if !data.is_null() && !data.is_object() {
                return Err(Error::Protocol("CONNECT payload must be an object".into()));
            }
        }
        PacketType::Disconnect => {}
    }

    Ok((
        Packet {
            packet_type,
            nsp,
            data,
            id,
            attachments: Vec::new(),
        },
        expected,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode(packet: &Packet) -> String {
        packet.encode().unwrap().0
    }

    #[test]
    fn encodes_protocol_doc_examples() {
        assert_eq!(encode(&Packet::connect("/", Value::Null)), "0");
        assert_eq!(
            encode(&Packet::connect(
                "/admin",
                json!({"sid": "oSO0OpakMV_3jnilAAAA"})
            )),
            "0/admin,{\"sid\":\"oSO0OpakMV_3jnilAAAA\"}"
        );
        assert_eq!(
            encode(&Packet::connect_error(
                "/",
                &ConnectError::new("Not authorized")
            )),
            "4{\"message\":\"Not authorized\"}"
        );
        assert_eq!(
            encode(&Packet::event("/", vec!["foo".into()], None)),
            "2[\"foo\"]"
        );
        assert_eq!(
            encode(&Packet::event("/admin", vec!["bar".into()], None)),
            "2/admin,[\"bar\"]"
        );
        assert_eq!(
            encode(&Packet::event("/", vec!["foo".into()], Some(12))),
            "212[\"foo\"]"
        );
        assert_eq!(
            encode(&Packet::ack("/admin", 13, vec!["bar".into()])),
            "3/admin,13[\"bar\"]"
        );
        assert_eq!(encode(&Packet::disconnect("/")), "1");
        assert_eq!(encode(&Packet::disconnect("/admin")), "1/admin,");
    }

    #[test]
    fn encodes_with_offset_and_id_override_without_mutating() {
        let packet = Packet::event("/chat", vec!["msg".into(), json!("hi").into()], None);
        let (text, _) = packet
            .encode_with(Some(7), Some("1700000000000-0"))
            .unwrap();
        assert_eq!(text, "2/chat,7[\"msg\",\"hi\",\"1700000000000-0\"]");
        // The original packet is untouched.
        assert_eq!(packet.id, None);
        assert_eq!(encode(&packet), "2/chat,[\"msg\",\"hi\"]");

        // Empty argument list after the event name still splices the offset correctly.
        let (text, _) = Packet::event("/", vec!["ping".into()], None)
            .encode_with(None, Some("1-2"))
            .unwrap();
        assert_eq!(text, "2[\"ping\",\"1-2\"]");

        // Binary events keep their header and splice the offset into the JSON payload.
        let binary = Packet::event(
            "/",
            vec!["bin".into(), Arg::Binary(Bytes::from_static(&[1, 2]))],
            None,
        );
        let (text, attachments) = binary.encode_with(None, Some("9-9")).unwrap();
        assert_eq!(
            text,
            "51-[\"bin\",{\"_placeholder\":true,\"num\":0},\"9-9\"]"
        );
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].as_ref(), &[1, 2]);
    }

    #[test]
    fn encodes_binary_event_like_the_doc() {
        let packet = Packet::event(
            "/",
            vec!["baz".into(), Arg::Binary(Bytes::from_static(&[1, 2, 3, 4]))],
            None,
        );
        let (text, attachments) = packet.encode().unwrap();
        assert_eq!(text, "51-[\"baz\",{\"_placeholder\":true,\"num\":0}]");
        assert_eq!(attachments.len(), 1);
        assert_eq!(attachments[0].as_ref(), &[1, 2, 3, 4]);
    }

    #[test]
    fn encodes_multiple_attachments_in_namespace() {
        let packet = Packet::event(
            "/admin",
            vec![
                "baz".into(),
                Arg::Binary(Bytes::from_static(&[1, 2])),
                Arg::Binary(Bytes::from_static(&[3, 4])),
            ],
            None,
        );
        let (text, _) = packet.encode().unwrap();
        assert_eq!(
            text,
            "52-/admin,[\"baz\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]"
        );
    }

    #[test]
    fn encodes_binary_ack_with_id() {
        let packet = Packet::ack(
            "/",
            15,
            vec!["bar".into(), Arg::Binary(Bytes::from_static(&[1, 2, 3, 4]))],
        );
        let (text, _) = packet.encode().unwrap();
        assert_eq!(text, "61-15[\"bar\",{\"_placeholder\":true,\"num\":0}]");
    }

    #[test]
    fn decodes_text_packets() {
        let mut decoder = Decoder::new();

        let packet = decoder.decode_text("0").unwrap().unwrap();
        assert_eq!(packet.packet_type, PacketType::Connect);
        assert_eq!(packet.nsp, "/");
        assert!(matches!(packet.nsp, Cow::Borrowed("/")));
        assert!(packet.data.is_null());

        let packet = decoder
            .decode_text("0/admin,{\"token\":\"123\"}")
            .unwrap()
            .unwrap();
        assert_eq!(packet.packet_type, PacketType::Connect);
        assert_eq!(packet.nsp, "/admin");
        assert_eq!(packet.data, json!({"token": "123"}));

        let packet = decoder.decode_text("2/admin,13[\"bar\"]").unwrap().unwrap();
        assert_eq!(packet.packet_type, PacketType::Event);
        assert_eq!(packet.nsp, "/admin");
        assert_eq!(packet.id, Some(13));
        assert_eq!(packet.event_name().unwrap(), "bar");
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn fast_event_parser_matches_the_full_decoder() {
        let mut decoder = Decoder::new();
        let fast = decoder
            .decode_event_fast("2/chat,13[\"message\",1,{\"a\":[true,null]},\"x\"]")
            .expect("plain event takes the fast path")
            .unwrap();
        assert_eq!(fast.nsp, "/chat");
        assert!(matches!(fast.nsp, Cow::Borrowed("/chat")));
        assert_eq!(fast.id, Some(13));
        assert_eq!(fast.event, "message");
        let fast_args: Vec<Value> = fast.args.into_iter().map(Arg::into_value).collect();
        assert_eq!(
            fast_args,
            vec![json!(1), json!({"a": [true, null]}), json!("x")]
        );

        let decoded = decoder
            .decode_text("2/chat,13[\"message\",1,{\"a\":[true,null]},\"x\"]")
            .unwrap()
            .unwrap();
        let (event, args) = decoded.into_event_parts().unwrap();
        assert_eq!(event, "message");
        assert_eq!(
            args.into_iter().map(Arg::into_value).collect::<Vec<_>>(),
            fast_args
        );

        // Root namespace keeps the borrowed zero-allocation form; numeric event names work.
        let root = decoder
            .decode_event_fast("242[\"answer\"]")
            .unwrap()
            .unwrap();
        assert_eq!(root.nsp, "/");
        assert!(matches!(root.nsp, Cow::Borrowed("/")));
        assert_eq!(root.id, Some(42));
        assert_eq!(root.event, "answer");
        let decimal = decoder.decode_event_fast("2[1.5]").unwrap().unwrap();
        assert_eq!(decimal.event, "1.5");

        // Binary events, other packet types and decoders with pending attachments fall back.
        assert!(
            decoder
                .decode_event_fast("51-[\"bin\",{\"_placeholder\":true,\"num\":0}]")
                .is_none()
        );
        assert!(
            decoder
                .decode_event_fast("0/admin,{\"token\":\"x\"}")
                .is_none()
        );
        assert!(decoder.decode_event_fast("3[\"ack\"]").is_none());
        assert!(decoder.decode_event_fast("2[]").unwrap().is_err());
        assert!(decoder.decode_event_fast("2{}").unwrap().is_err());
        assert!(decoder.decode_event_fast("2[\"x\",]").unwrap().is_err());
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn fast_ack_parser_matches_the_full_decoder() {
        let mut decoder = Decoder::new();
        let fast = decoder
            .decode_ack_fast("3/chat,13[\"bar\",1,{\"ok\":true}]")
            .expect("plain ack takes the fast path")
            .unwrap();
        assert_eq!(fast.nsp, "/chat");
        assert!(matches!(fast.nsp, Cow::Borrowed("/chat")));
        assert_eq!(fast.id, 13);
        let fast_args: Vec<Value> = fast.args.into_iter().map(Arg::into_value).collect();
        assert_eq!(fast_args, vec![json!("bar"), json!(1), json!({"ok": true})]);

        let decoded = decoder
            .decode_text("3/chat,13[\"bar\",1,{\"ok\":true}]")
            .unwrap()
            .unwrap();
        assert_eq!(decoded.id, Some(13));
        assert_eq!(
            decoded
                .into_args()
                .into_iter()
                .map(Arg::into_value)
                .collect::<Vec<_>>(),
            fast_args
        );

        // Root namespace borrows "/" and leading JSON whitespace is accepted like the full decoder.
        let root = decoder
            .decode_ack_fast("37 [\"done\"]")
            .expect("ack")
            .unwrap();
        assert_eq!(root.nsp, "/");
        assert!(matches!(root.nsp, Cow::Borrowed("/")));
        assert_eq!(root.id, 7);
        assert_eq!(
            root.args
                .into_iter()
                .map(Arg::into_value)
                .collect::<Vec<_>>(),
            vec![json!("done")]
        );

        // Other packet types and pending binary decoders fall back to the full decoder.
        assert!(decoder.decode_ack_fast("2[\"event\"]").is_none());
        assert!(
            decoder
                .decode_ack_fast("61-1[{\"_placeholder\":true,\"num\":0}]")
                .is_none()
        );
        assert!(
            decoder
                .decode_ack_fast("3[\"missing-id\"]")
                .unwrap()
                .is_err()
        );
        assert!(decoder.decode_ack_fast("3/admin,1{}").unwrap().is_err());
        assert!(decoder.decode_ack_fast("3/admin,").unwrap().is_err());
        assert!(
            decoder
                .decode_text("61-1[{\"_placeholder\":true,\"num\":0}]")
                .unwrap()
                .is_none()
        );
        assert!(decoder.decode_ack_fast("32[\"while-pending\"]").is_none());
        assert!(decoder.decode_event_fast("22[\"while-pending\"]").is_none());
    }

    #[cfg(not(feature = "msgpack"))]
    fn args_as_values(args: Vec<Arg>) -> Vec<Value> {
        args.into_iter().map(Arg::into_value).collect()
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn generated_plain_events_and_acks_match_the_full_decoder() {
        let namespaces = [None, Some("/chat"), Some("/admin"), Some("/a/b")];
        let event_names = [
            "message",
            "ev",
            "事件",
            "a\"b",
            "line\nbreak",
            " space ",
            "back\\slash",
            "🔥",
        ];
        let long_string = "a".repeat(32);
        let strings = [
            "plain",
            "with \"quotes\" and \\backslash",
            "line\nbreak\ttab\r",
            "中文/emoji 🚀",
            "",
            "\u{0001}control",
            long_string.as_str(),
        ];
        let values = [
            Value::Null,
            json!(true),
            json!(false),
            json!(0),
            json!(-17),
            json!(9007199254740991u64),
            json!(1.5),
            json!(-0.25),
            json!([1, "two", null, {"nested": [true]}]),
            json!({"k": "v", "arr": [1, 2, 3]}),
        ];
        let mut rng = 0xA5A5_5A5A_1234_9876u64;
        for iteration in 0..300u64 {
            let nsp = namespaces[(xorshift64(&mut rng) as usize) % namespaces.len()];
            let name_value = if xorshift64(&mut rng).is_multiple_of(5) {
                json!((xorshift64(&mut rng) % 10_000) as i64)
            } else if xorshift64(&mut rng).is_multiple_of(2) {
                Value::String(
                    event_names[(xorshift64(&mut rng) as usize) % event_names.len()].to_owned(),
                )
            } else {
                Value::String(strings[(xorshift64(&mut rng) as usize) % strings.len()].to_owned())
            };
            let mut array = vec![name_value];
            let arg_count = (xorshift64(&mut rng) % 5) as usize;
            for index in 0..arg_count {
                if index == 1 && xorshift64(&mut rng).is_multiple_of(2) {
                    array.push(Value::String(
                        strings[(xorshift64(&mut rng) as usize) % strings.len()].to_owned(),
                    ));
                } else {
                    array.push(values[(xorshift64(&mut rng) as usize) % values.len()].clone());
                }
            }
            let payload = serde_json::to_string(&Value::Array(array)).unwrap();

            // EVENT frame: `2` + optional namespace + optional id + JSON array.
            let mut event_frame = String::from("2");
            if let Some(nsp) = nsp {
                event_frame.push_str(nsp);
                event_frame.push(',');
            }
            let event_id = if xorshift64(&mut rng).is_multiple_of(2) {
                Some(xorshift64(&mut rng) % 100_000)
            } else {
                None
            };
            if let Some(id) = event_id {
                event_frame.push_str(&id.to_string());
            }
            event_frame.push_str(&payload);

            let mut fast_decoder = Decoder::new();
            let fast = fast_decoder
                .decode_event_fast(&event_frame)
                .expect("plain event must use the fast path")
                .unwrap_or_else(|error| panic!("fast decoder rejected {event_frame:?}: {error}"));
            assert_eq!(fast.nsp.as_ref(), nsp.unwrap_or("/"));
            assert_eq!(fast.id, event_id);
            assert_eq!(fast.bytes, event_frame.len());
            let fast_event = fast.event.clone();
            let fast_args = args_as_values(fast.args);

            let mut full_decoder = Decoder::new();
            let packet = full_decoder
                .decode_text(&event_frame)
                .unwrap_or_else(|error| panic!("full decoder rejected {event_frame:?}: {error}"))
                .expect("plain event completes immediately");
            assert_eq!(packet.nsp.as_ref(), nsp.unwrap_or("/"));
            assert_eq!(packet.id, event_id);
            let (full_event, full_args) = packet
                .into_event_parts()
                .expect("EVENT packet has event parts");
            assert_eq!(fast_event.as_str(), full_event, "iteration {iteration}");
            assert_eq!(
                fast_args,
                args_as_values(full_args),
                "iteration {iteration} frame {event_frame:?}"
            );

            // ACK frame: `3` + optional namespace + required id + JSON array.
            let mut ack_frame = String::from("3");
            if let Some(nsp) = nsp {
                ack_frame.push_str(nsp);
                ack_frame.push(',');
            }
            let ack_id = xorshift64(&mut rng) % 100_000;
            ack_frame.push_str(&ack_id.to_string());
            // ACK payload may be any JSON array, not necessarily an event-shaped one.
            let mut ack_array = Vec::new();
            for _ in 0..(xorshift64(&mut rng) % 4) {
                ack_array.push(values[(xorshift64(&mut rng) as usize) % values.len()].clone());
            }
            if xorshift64(&mut rng).is_multiple_of(2) {
                ack_array.push(Value::String(
                    strings[(xorshift64(&mut rng) as usize) % strings.len()].to_owned(),
                ));
            }
            let ack_payload = serde_json::to_string(&Value::Array(ack_array)).unwrap();
            ack_frame.push_str(&ack_payload);

            let fast = fast_decoder
                .decode_ack_fast(&ack_frame)
                .expect("plain ack must use the fast path")
                .unwrap_or_else(|error| panic!("fast ack rejected {ack_frame:?}: {error}"));
            assert_eq!(fast.nsp.as_ref(), nsp.unwrap_or("/"));
            assert_eq!(fast.id, ack_id);
            let fast_ack_args = args_as_values(fast.args);
            let packet = full_decoder
                .decode_text(&ack_frame)
                .unwrap_or_else(|error| panic!("full ack rejected {ack_frame:?}: {error}"))
                .expect("plain ack completes immediately");
            assert_eq!(packet.nsp.as_ref(), nsp.unwrap_or("/"));
            assert_eq!(packet.id, Some(ack_id));
            assert_eq!(
                fast_ack_args,
                args_as_values(packet.into_args()),
                "iteration {iteration} frame {ack_frame:?}"
            );
        }
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn random_frames_never_panic_the_plain_fast_parsers() {
        const ALPHABET: &[u8] = b"0123456789/,:\"[]{}abcXYZ-_\\ .#@!?<>|~`\n\t";
        let mut rng = 0x1234_5678_9ABC_DEF1u64;
        for _ in 0..4000 {
            let len = (xorshift64(&mut rng) % 120) as usize;
            let mut text = String::with_capacity(len);
            for _ in 0..len {
                let index = (xorshift64(&mut rng) as usize) % ALPHABET.len();
                text.push(char::from(ALPHABET[index]));
            }
            let mut fast_event_decoder = Decoder::new();
            if let Some(Ok(fast)) = fast_event_decoder.decode_event_fast(&text) {
                let packet = Decoder::new()
                    .decode_text(&text)
                    .unwrap_or_else(|error| {
                        panic!(
                            "fast parser accepted event {text:?} but full decode failed: {error}"
                        )
                    })
                    .unwrap_or_else(|| {
                        panic!("fast parser accepted event {text:?} but full decode was pending")
                    });
                let full_nsp = packet.nsp.to_string();
                let full_id = packet.id;
                let (event, args) = packet
                    .into_event_parts()
                    .unwrap_or_else(|| panic!("fast parser accepted non-event {text:?}"));
                assert_eq!(fast.nsp.as_ref(), full_nsp, "{text:?}");
                assert_eq!(fast.id, full_id, "{text:?}");
                assert_eq!(fast.event.as_str(), event, "{text:?}");
                assert_eq!(args_as_values(fast.args), args_as_values(args), "{text:?}");
            }
            let mut fast_ack_decoder = Decoder::new();
            if let Some(Ok(fast)) = fast_ack_decoder.decode_ack_fast(&text) {
                let packet = Decoder::new()
                    .decode_text(&text)
                    .unwrap_or_else(|error| {
                        panic!("fast parser accepted ack {text:?} but full decode failed: {error}")
                    })
                    .unwrap_or_else(|| {
                        panic!("fast parser accepted ack {text:?} but full decode was pending")
                    });
                assert_eq!(packet.nsp.as_ref(), fast.nsp.as_ref(), "{text:?}");
                assert_eq!(packet.id, Some(fast.id), "{text:?}");
                assert_eq!(
                    args_as_values(packet.into_args()),
                    args_as_values(fast.args),
                    "{text:?}"
                );
            }
        }
    }

    #[cfg(not(feature = "msgpack"))]
    fn text_frame(frame: EncodedFrame) -> (Utf8Bytes, Arc<[Bytes]>) {
        match frame {
            EncodedFrame::Text { frame, attachments } => (frame, attachments),
            EncodedFrame::Binary(_) => panic!("expected a text frame"),
        }
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn connect_frame_encoder_matches_protocol_examples() {
        let (frame, _) = text_frame(encode_connect_frame("/", "sid-1", None));
        assert_eq!(frame.as_str(), "40{\"sid\":\"sid-1\"}");
        let (frame, _) = text_frame(encode_connect_frame("/admin", "a\"b", Some("p\\q")));
        assert_eq!(
            frame.as_str(),
            "40/admin,{\"sid\":\"a\\\"b\",\"pid\":\"p\\\\q\"}"
        );
        let (frame, _) = text_frame(encode_connect_frame("/x", "s", Some("p")));
        assert_eq!(
            serde_json::from_str::<Value>(frame.as_str().strip_prefix("40/x,").unwrap()).unwrap(),
            json!({"sid": "s", "pid": "p"})
        );
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn append_offset_escapes_non_simple_offsets() {
        let frame = EncodedFrame::text(Utf8Bytes::from("2[\"ev\",1]"), Vec::new());
        let offset = "weird\"\\offset";
        let (stamped, _) = text_frame(append_offset_to_frame(&frame, offset));
        let value: Value =
            serde_json::from_str(stamped.as_str().strip_prefix('2').unwrap()).unwrap();
        assert_eq!(value, json!(["ev", 1, "weird\"\\offset"]));
    }

    #[test]
    fn rejects_invalid_packets() {
        let mut decoder = Decoder::new();
        assert!(decoder.decode_text("").is_err());
        assert!(decoder.decode_text("9[]").is_err());
        assert!(decoder.decode_text("2{}").is_err());
        assert!(decoder.decode_text("2[]").is_err());
        assert!(decoder.decode_text("3[\"x\"]").is_err()); // ACK without id
        assert!(decoder.decode_text("5-[\"x\"]").is_err());
        assert!(decoder.decode_text("50-[\"x\"]").is_err());
    }

    #[test]
    fn reassembles_binary_ack() {
        let mut decoder = Decoder::new();
        let packet = decoder
            .decode_text("61-/admin,1[{\"_placeholder\":true,\"num\":0}]")
            .unwrap();
        assert!(packet.is_none());
        assert!(decoder.is_pending());

        // A text packet while attachments are pending is a protocol error.
        assert!(decoder.decode_text("2[\"x\"]").is_err());

        let done = decoder
            .decode_binary(Bytes::from_static(&[1, 2, 3]))
            .unwrap()
            .unwrap();
        assert_eq!(done.packet_type, PacketType::BinaryAck);
        assert_eq!(done.nsp, "/admin");
        assert_eq!(done.id, Some(1));
        assert_eq!(done.attachments, vec![Bytes::from_static(&[1, 2, 3])]);
        let args = done.args();
        assert_eq!(args.len(), 1);
        assert_eq!(args[0].as_binary().unwrap().as_ref(), &[1, 2, 3]);
        assert!(!decoder.is_pending());

        // Unexpected binary frame.
        assert!(decoder.decode_binary(Bytes::from_static(&[1])).is_err());
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn direct_event_and_ack_encoders_match_packet_encoding() {
        let args = vec![
            Arg::Json(json!({"name": "a.bin", "n": 1})),
            Arg::Binary(Bytes::from_static(&[0, 1, 2, 255])),
            Arg::Json(json!([true, null])),
        ];
        // Event with binary attachment, ack id and recovery offset.
        let mut packet_args = vec![Arg::Json(json!("upload"))];
        packet_args.extend(args.iter().cloned());
        let packet = Packet::event("/chat", packet_args, Some(9));
        let (old_text, old_attachments) =
            text_frame(packet.encode_frame_with(None, Some("123-0")).unwrap());
        let (frame, attachments) = text_frame(
            encode_event_frame("/chat", "upload", args.clone(), Some(9), Some("123-0")).unwrap(),
        );
        assert_eq!(frame.as_str(), old_text.as_str());
        assert_eq!(attachments, old_attachments);
        // Object key order depends on serde_json's `preserve_order` feature (enabled transitively by
        // laravel-rust), so compare the payload structurally rather than as a fixed string.
        let payload = format!(
            "[{}",
            frame.as_str().split_once('[').expect("event array").1
        );
        let parsed: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(
            parsed,
            json!([
                "upload",
                { "name": "a.bin", "n": 1 },
                { "_placeholder": true, "num": 0 },
                [true, null],
                "123-0"
            ])
        );

        // Main namespace event without id or offset.
        let packet = Packet::event("/", vec![Arg::Json(json!("ping"))], None);
        let (old_text, _) = text_frame(packet.encode_frame_with(None, None).unwrap());
        let (frame, attachments) =
            text_frame(encode_event_frame("/", "ping", Vec::new(), None, None).unwrap());
        assert_eq!(frame.as_str(), old_text.as_str());
        assert!(attachments.is_empty());
        assert_eq!(frame.as_str(), "42[\"ping\"]");

        // ACK with binary attachment.
        let mut ack_args = vec![Arg::Json(json!("upload"))];
        ack_args.extend(args);
        let packet = Packet::ack("/admin", 15, ack_args.clone());
        let (old_text, old_attachments) = text_frame(packet.encode_frame_with(None, None).unwrap());
        let (frame, attachments) = text_frame(encode_ack_frame("/admin", 15, ack_args).unwrap());
        assert_eq!(frame.as_str(), old_text.as_str());
        assert_eq!(attachments, old_attachments);
        assert!(frame.as_str().starts_with("461-/admin,15[\"upload\","));
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn json_string_fast_path_matches_serde_json_for_special_characters() {
        let values = [
            "plain",
            "",
            "quote\"here",
            "back\\slash",
            "line\nbreak\t",
            "ctrl\u{0001}\u{001f}",
            "中文/emoji🚀",
            "1-0",
        ];
        for value in values {
            let mut out = Vec::new();
            write_json_string_fast(&mut out, value).unwrap();
            assert_eq!(
                String::from_utf8(out).unwrap(),
                serde_json::to_string(value).unwrap(),
                "fast string encoding must match serde_json for {value:?}"
            );
            let mut value_out = Vec::new();
            write_json_value_fast(&mut value_out, &Value::String(value.to_owned())).unwrap();
            assert_eq!(
                String::from_utf8(value_out).unwrap(),
                serde_json::to_string(value).unwrap()
            );
        }

        let event = "say\"hi";
        let arg = "line\nbreak\\";
        let (frame, _) = text_frame(
            encode_event_frame(
                "/",
                event,
                vec![Arg::Json(json!(arg))],
                Some(5),
                Some("1-0"),
            )
            .unwrap(),
        );
        let payload = format!("[{}", frame.as_str().split_once('[').unwrap().1);
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            json!([event, arg, "1-0"])
        );

        let (ack, _) = text_frame(
            encode_ack_frame("/", 7, vec![Arg::Json(Value::String(arg.to_owned()))]).unwrap(),
        );
        let payload = format!("[{}", ack.as_str().split_once('[').unwrap().1);
        assert_eq!(
            serde_json::from_str::<Value>(&payload).unwrap(),
            json!([arg])
        );
    }

    #[test]
    fn consuming_packet_takes_args_and_event_parts_without_cloning() {
        let packet = Packet::event(
            "/",
            vec![
                Arg::Json(json!("chat")),
                Arg::Json(json!({"text": "hi"})),
                Arg::Binary(Bytes::from_static(&[7, 8, 9])),
            ],
            Some(3),
        );
        let (name, args) = packet.into_event_parts().unwrap();
        assert_eq!(name, "chat");
        assert_eq!(args.len(), 2);
        assert_eq!(args[0].as_value(), Some(&json!({"text": "hi"})));
        assert_eq!(args[1].as_binary().unwrap().as_ref(), &[7, 8, 9]);

        let packet = Packet::ack(
            "/",
            4,
            vec![
                Arg::Json(json!("ok")),
                Arg::Binary(Bytes::from_static(&[1])),
            ],
        );
        let args = packet.into_args();
        assert_eq!(args.len(), 2);
        assert_eq!(args[0].as_value(), Some(&json!("ok")));
        assert_eq!(args[1].as_binary().unwrap().as_ref(), &[1]);
    }

    #[test]
    fn binary_event_roundtrip() {
        let original = Packet::event(
            "/chat",
            vec![
                "upload".into(),
                json!({"name": "a.bin"}).into(),
                Arg::Binary(Bytes::from_static(&[0, 1, 2, 255])),
            ],
            Some(7),
        );
        let (text, attachments) = original.encode().unwrap();
        let mut decoder = Decoder::new();
        assert!(decoder.decode_text(&text).unwrap().is_none());
        let mut done = None;
        for attachment in attachments {
            done = decoder.decode_binary(attachment).unwrap();
        }
        let done = done.unwrap();
        assert_eq!(done.packet_type, PacketType::BinaryEvent);
        assert_eq!(done.nsp, "/chat");
        assert_eq!(done.id, Some(7));
        let args = done.args();
        assert_eq!(args[0].as_value().unwrap(), &json!("upload"));
        assert_eq!(args[1].as_value().unwrap(), &json!({"name": "a.bin"}));
        assert_eq!(args[2].as_binary().unwrap().as_ref(), &[0, 1, 2, 255]);
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn append_offset_to_frame_only_stamps_array_payloads_without_decoding_json() {
        let frame = EncodedFrame::text(
            Utf8Bytes::from("42[\"room-message\",{\"text\":\"hi\"}]"),
            Vec::new(),
        );
        let (stamped, _) = text_frame(append_offset_to_frame(&frame, "1700000000000-3"));
        assert_eq!(
            stamped.as_str(),
            "42[\"room-message\",{\"text\":\"hi\"},\"1700000000000-3\"]"
        );

        // Binary event frames are arrays too (the placeholder stays untouched).
        let binary = EncodedFrame::text(
            Utf8Bytes::from("451-[\"upload\",{\"_placeholder\":true,\"num\":0}]"),
            Vec::new(),
        );
        let (stamped, _) = text_frame(append_offset_to_frame(&binary, "9-0"));
        assert_eq!(
            stamped.as_str(),
            "451-[\"upload\",{\"_placeholder\":true,\"num\":0},\"9-0\"]"
        );

        // Non-array payloads (CONNECT object, empty DISCONNECT...) are returned unchanged.
        let (connect, _) = text_frame(encode_connect_frame("/x", "abc", None));
        let (stamped, _) = text_frame(append_offset_to_frame(
            &EncodedFrame::text(Utf8Bytes::from("40{\"sid\":\"abc\"}"), Vec::new()),
            "1-0",
        ));
        assert_eq!(stamped.as_str(), "40{\"sid\":\"abc\"}");
        let cleanup = EncodedFrame::text(Utf8Bytes::from("4"), Vec::new());
        let (stamped, _) = text_frame(append_offset_to_frame(&cleanup, "1-0"));
        assert_eq!(stamped.as_str(), "4");
        let _ = connect;
    }

    #[cfg(feature = "msgpack")]
    fn binary_frame_bytes(frame: EncodedFrame) -> Bytes {
        match frame {
            EncodedFrame::Binary(bytes) => bytes,
            EncodedFrame::Text { .. } => panic!("msgpack must produce a binary frame"),
        }
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_matches_the_official_parser_example() {
        // {type: 2, nsp: "/", data: ["hello", "you"]} from socket.io-msgpack-parser's README.
        const WIRE: &[u8] = &[
            0x83, 0xa4, b't', b'y', b'p', b'e', 0x02, 0xa3, b'n', b's', b'p', 0xa1, b'/', 0xa4,
            b'd', b'a', b't', b'a', 0x92, 0xa5, b'h', b'e', b'l', b'l', b'o', 0xa3, b'y', b'o',
            b'u',
        ];
        let encoded = binary_frame_bytes(
            encode_event_frame("/", "hello", vec![Arg::Json(json!("you"))], None, None).unwrap(),
        );
        assert_eq!(encoded.as_ref(), WIRE);

        let decoded = msgpack_codec::decode(WIRE).unwrap();
        assert_eq!(decoded.packet_type, PacketType::Event);
        assert_eq!(decoded.nsp, "/");
        assert_eq!(decoded.id, None);
        assert_eq!(decoded.data, json!(["hello", "you"]));
        assert!(decoded.attachments.is_empty());
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_append_offset_rewrites_fixarray_header_and_rejects_trailing_bytes() {
        // 1 event name + 14 arguments = a 15-element data array (largest fixarray), so
        // appending the offset must upgrade the header to array16.
        let args: Vec<Arg> = (0..14).map(|index| Arg::Json(json!(index))).collect();
        let base = binary_frame_bytes(encode_event_frame("/", "ev", args, None, None).unwrap());
        assert_eq!(base[18], 0x9f);
        let stamped = binary_frame_bytes(append_offset_to_frame(
            &EncodedFrame::Binary(base.clone()),
            "1700000000000-7",
        ));
        assert_eq!(stamped[18], 0xdc);
        assert_eq!(&stamped[19..21], &[0x00, 0x10]);
        let decoded = msgpack_codec::decode(&stamped).unwrap();
        let args = decoded.args();
        assert_eq!(args.len(), 16);
        assert_eq!(args[0].as_value(), Some(&json!("ev")));
        assert_eq!(args[14].as_value(), Some(&json!(13)));
        assert_eq!(args[15].as_value(), Some(&json!("1700000000000-7")));

        let mut trailing = base.to_vec();
        trailing.push(0);
        assert!(msgpack_codec::append_offset(&trailing, "1-0").is_err());
        assert!(msgpack_codec::append_offset(&[], "1-0").is_err());
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_roundtrips_all_packet_types_arguments_and_offsets() {
        // CONNECT
        let connect_bytes =
            binary_frame_bytes(encode_connect_frame("/chat", "sid-1", Some("pid-1")));
        let decoded = msgpack_codec::decode(&connect_bytes).unwrap();
        assert_eq!(decoded.packet_type, PacketType::Connect);
        assert_eq!(decoded.nsp, "/chat");
        assert_eq!(decoded.data, json!({"sid": "sid-1", "pid": "pid-1"}));
        // Non-array packets are left untouched by append_offset.
        assert_eq!(
            binary_frame_bytes(append_offset_to_frame(
                &EncodedFrame::Binary(connect_bytes.clone()),
                "1-0"
            )),
            connect_bytes
        );

        // CONNECT without data and argv for namespace on the wire.
        let decoded =
            msgpack_codec::decode(&binary_frame_bytes(encode_connect_frame("/", "s", None)))
                .unwrap();
        assert_eq!(decoded.packet_type, PacketType::Connect);
        assert_eq!(decoded.data, json!({"sid": "s"}));

        // EVENT with JSON, binary, id and a recovery offset appended to the encoded frame.
        let frame = encode_event_frame(
            "/chat",
            "upload",
            vec![
                Arg::Json(json!({"name": "a.bin", "n": 1})),
                Arg::Binary(Bytes::from_static(&[0, 1, 2, 255])),
                Arg::Json(json!([true, null])),
            ],
            Some(9),
            None,
        )
        .unwrap();
        let base = binary_frame_bytes(frame);
        let stamped = binary_frame_bytes(append_offset_to_frame(
            &EncodedFrame::Binary(base.clone()),
            "1700000000000-3",
        ));
        assert_ne!(stamped, base);
        let decoded = msgpack_codec::decode(&stamped).unwrap();
        assert_eq!(decoded.packet_type, PacketType::BinaryEvent);
        assert_eq!(decoded.nsp, "/chat");
        assert_eq!(decoded.id, Some(9));
        let args = decoded.args();
        assert_eq!(args[0].as_value().unwrap(), &json!("upload"));
        assert_eq!(
            args[1].as_value().unwrap(),
            &json!({"name": "a.bin", "n": 1})
        );
        assert_eq!(args[2].as_binary().unwrap().as_ref(), &[0, 1, 2, 255]);
        assert_eq!(args[3].as_value().unwrap(), &json!([true, null]));
        assert_eq!(args[4].as_value().unwrap(), &json!("1700000000000-3"));

        // Re-stamping a frame that already carries an offset appends the new one (the
        // adapter always stamps fresh frames; this mirrors the JSON encoder behaviour).
        let restamped = binary_frame_bytes(append_offset_to_frame(
            &EncodedFrame::Binary(stamped.clone()),
            "1700000000001-0",
        ));
        let restamped_args = msgpack_codec::decode(&restamped).unwrap().args();
        assert_eq!(
            restamped_args.last().and_then(|arg| arg.as_value()),
            Some(&json!("1700000000001-0"))
        );

        // ACK with an id and JSON arguments, plus binary ACK.
        let ack = msgpack_codec::decode(&binary_frame_bytes(
            encode_ack_frame(
                "/admin",
                15,
                vec![Arg::Json(json!("ok")), Arg::Json(json!({"n": 2}))],
            )
            .unwrap(),
        ))
        .unwrap();
        assert_eq!(ack.packet_type, PacketType::Ack);
        assert_eq!(ack.nsp, "/admin");
        assert_eq!(ack.id, Some(15));
        assert_eq!(ack.args()[0].as_value().unwrap(), &json!("ok"));

        let binary_ack = msgpack_codec::decode(&binary_frame_bytes(
            encode_ack_frame("/", 7, vec![Arg::Binary(Bytes::from_static(&[9, 8]))]).unwrap(),
        ))
        .unwrap();
        assert_eq!(binary_ack.packet_type, PacketType::BinaryAck);
        assert_eq!(binary_ack.args()[0].as_binary().unwrap().as_ref(), &[9, 8]);

        // DISCONNECT and CONNECT_ERROR.
        let disconnect = msgpack_codec::decode(&binary_frame_bytes(
            Packet::disconnect("/admin")
                .encode_frame_with(None, None)
                .unwrap(),
        ))
        .unwrap();
        assert_eq!(disconnect.packet_type, PacketType::Disconnect);
        assert_eq!(disconnect.nsp, "/admin");
        assert_eq!(disconnect.data, Value::Null);

        let error = crate::arg::ConnectError {
            message: "not authorized".into(),
            data: Some(json!({"code": 401})),
        };
        let connect_error = msgpack_codec::decode(&binary_frame_bytes(
            Packet::connect_error("/admin", &error)
                .encode_frame_with(None, None)
                .unwrap(),
        ))
        .unwrap();
        assert_eq!(connect_error.packet_type, PacketType::ConnectError);
        assert_eq!(connect_error.data["message"], json!("not authorized"));
        assert_eq!(connect_error.data["data"], json!({"code": 401}));
    }

    #[test]
    fn measured_decoder_counts_header_and_attachment_bytes() {
        let mut decoder = Decoder::new();
        let header = "61-1[{\"_placeholder\":true,\"num\":0}]";
        assert!(decoder.decode_text_measured(header).unwrap().is_none());
        let (packet, bytes) = decoder
            .decode_binary_measured(Bytes::from_static(&[1, 2, 3, 4]))
            .unwrap()
            .unwrap();
        assert_eq!(packet.attachments.len(), 1);
        assert_eq!(bytes, header.len() + 4);
        assert!(!decoder.is_pending());
    }

    #[test]
    fn ack_template_matches_packet_encoding() {
        let event = Packet::event(
            "/chat",
            vec![
                Arg::Json(json!("upload")),
                Arg::Json(json!({"n": 1})),
                Arg::Binary(Bytes::from_static(&[1, 2, 3, 4, 5])),
            ],
            None,
        );
        let template = AckTemplate::new(&event).unwrap();
        for id in [0u64, 7, 255, 65_536, 4_294_967_296, u64::MAX] {
            let expected = event.encode_frame_with(Some(id), None).unwrap();
            let stamped = template.stamp(id);
            match (expected, stamped) {
                (
                    EncodedFrame::Text {
                        frame: a,
                        attachments: aa,
                    },
                    EncodedFrame::Text {
                        frame: b,
                        attachments: ba,
                    },
                ) => {
                    assert_eq!(a.as_str(), b.as_str());
                    assert_eq!(aa, ba);
                }
                (EncodedFrame::Binary(a), EncodedFrame::Binary(b)) => assert_eq!(a, b),
                _ => panic!("template changed frame kind"),
            }
        }
        let root = Packet::event("/", vec![Arg::Json(json!("ping"))], None);
        let template = AckTemplate::new(&root).unwrap();
        for id in [1u64, 42, 1000] {
            let expected = root.encode_frame_with(Some(id), None).unwrap();
            let stamped = template.stamp(id);
            match (expected, stamped) {
                (EncodedFrame::Text { frame: a, .. }, EncodedFrame::Text { frame: b, .. }) => {
                    assert_eq!(a.as_str(), b.as_str());
                }
                (EncodedFrame::Binary(a), EncodedFrame::Binary(b)) => assert_eq!(a, b),
                _ => panic!("template changed frame kind"),
            }
        }
        let ack = Packet::ack(
            "/admin",
            5,
            vec![
                Arg::Json(json!("ok")),
                Arg::Binary(Bytes::from_static(&[9])),
            ],
        );
        let template = AckTemplate::new(&ack).unwrap();
        let expected = ack.encode_frame_with(Some(123456), None).unwrap();
        let stamped = template.stamp(123456);
        match (expected, stamped) {
            (
                EncodedFrame::Text {
                    frame: a,
                    attachments: aa,
                },
                EncodedFrame::Text {
                    frame: b,
                    attachments: ba,
                },
            ) => {
                assert_eq!(a.as_str(), b.as_str());
                assert_eq!(aa, ba);
            }
            (EncodedFrame::Binary(a), EncodedFrame::Binary(b)) => assert_eq!(a, b),
            _ => panic!("template changed frame kind"),
        }
        let connect = Packet::connect("/", json!({"sid": "x"}));
        assert!(AckTemplate::new(&connect).is_err());
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_fast_decode_borrows_binary_and_namespace_without_copying() {
        let frame = binary_frame_bytes(
            encode_event_frame(
                "/chat",
                "upload",
                vec![
                    Arg::Json(json!({"n": 1})),
                    Arg::Binary(Bytes::from_static(&[10, 20, 30, 40])),
                    Arg::Json(json!("tail")),
                ],
                Some(42),
                Some("1700000000000-7"),
            )
            .unwrap(),
        );
        let wire = frame.clone();
        let base = wire.as_ptr() as usize;
        let MsgpackDecoded::Event(event) = msgpack_codec::decode_fast(&wire).unwrap() else {
            panic!("event should use the fast decoder");
        };
        assert_eq!(event.event, "upload");
        assert_eq!(event.nsp, "/chat");
        assert!(matches!(event.nsp, Cow::Borrowed("/chat")));
        assert_eq!(event.id, Some(42));
        assert_eq!(event.bytes, wire.len());
        assert_eq!(event.args.len(), 4);
        assert_eq!(event.args[0].as_value().unwrap(), &json!({"n": 1}));
        let binary = event.args[1].as_binary().unwrap();
        assert_eq!(binary.as_ref(), &[10, 20, 30, 40]);
        let ptr = binary.as_ptr() as usize;
        assert!(ptr >= base && ptr + binary.len() <= base + wire.len());
        assert_eq!(event.args[2].as_value().unwrap(), &json!("tail"));
        assert_eq!(event.args[3].as_value().unwrap(), &json!("1700000000000-7"));

        // Root namespace uses the static "/" and numeric/empty-id events stay fast.
        let root = binary_frame_bytes(
            encode_event_frame("/", "ping", vec![Arg::Json(json!(1))], None, None).unwrap(),
        );
        let MsgpackDecoded::Event(root_event) = msgpack_codec::decode_fast(&root).unwrap() else {
            panic!("root event should use the fast decoder");
        };
        assert_eq!(root_event.nsp, "/");
        assert!(matches!(root_event.nsp, Cow::Borrowed("/")));
        assert_eq!(root_event.args[0].as_value().unwrap(), &json!(1));

        // Binary ACK is also parsed directly with a zero-copy binary slice.
        let ack_wire = binary_frame_bytes(
            encode_ack_frame(
                "/admin",
                5,
                vec![
                    Arg::Binary(Bytes::from_static(&[7, 8, 9])),
                    Arg::Json(json!("ok")),
                ],
            )
            .unwrap(),
        );
        let ack_base = ack_wire.as_ptr() as usize;
        let MsgpackDecoded::Ack(ack) = msgpack_codec::decode_fast(&ack_wire).unwrap() else {
            panic!("ack should use the fast decoder");
        };
        assert_eq!(ack.nsp, "/admin");
        assert!(matches!(ack.nsp, Cow::Borrowed("/admin")));
        assert_eq!(ack.id, 5);
        let ack_bin = ack.args[0].as_binary().unwrap();
        assert_eq!(ack_bin.as_ref(), &[7, 8, 9]);
        let ack_ptr = ack_bin.as_ptr() as usize;
        assert!(ack_ptr >= ack_base && ack_ptr + ack_bin.len() <= ack_base + ack_wire.len());
        assert_eq!(ack.args[1].as_value().unwrap(), &json!("ok"));

        // Nested binary values keep placeholder semantics instead of becoming top-level args.
        let nested = Packet {
            packet_type: PacketType::BinaryEvent,
            nsp: Cow::Borrowed("/"),
            data: json!(["nested", {"blob": {"_placeholder": true, "num": 0}}]),
            id: None,
            attachments: vec![Bytes::from_static(&[1, 2])],
        };
        let nested_wire = binary_frame_bytes(nested.encode_frame_with(None, None).unwrap());
        let MsgpackDecoded::Event(nested_event) = msgpack_codec::decode_fast(&nested_wire).unwrap()
        else {
            panic!("nested binary event should use the fast decoder");
        };
        assert_eq!(nested_event.event, "nested");
        assert_eq!(
            nested_event.args[0].as_value().unwrap(),
            &json!({"blob": {"_placeholder": true, "num": 0}})
        );

        // Non-event packets still fall back to the full Packet representation.
        let connect = binary_frame_bytes(encode_connect_frame("/chat", "sid-1", Some("pid-1")));
        match msgpack_codec::decode_fast(&connect).unwrap() {
            MsgpackDecoded::Packet(packet) => {
                assert_eq!(packet.packet_type, PacketType::Connect);
                assert_eq!(packet.data, json!({"sid": "sid-1", "pid": "pid-1"}));
            }
            _ => panic!("connect must return Packet"),
        }

        let mut trailing = nested_wire.to_vec();
        trailing.push(0);
        assert!(msgpack_codec::decode_fast(&Bytes::from(trailing)).is_err());
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_rejects_malformed_packets() {
        use rmpv::Value as Mp;

        // Not a map.
        assert!(msgpack_codec::decode(&[0x92, 0x01, 0x02]).is_err());
        // Trailing garbage.
        let valid =
            binary_frame_bytes(encode_event_frame("/", "ev", Vec::new(), None, None).unwrap());
        let mut trailing = valid.to_vec();
        trailing.push(0x00);
        assert!(msgpack_codec::decode(&trailing).is_err());

        let map = |fields: &[(Mp, Mp)]| {
            let mut out = Vec::new();
            rmpv::encode::write_value(&mut out, &Mp::Map(fields.to_vec())).unwrap();
            out
        };
        let mp = |value: &str| Mp::String(rmpv::Utf8String::from(value));
        let ty = mp("type");
        let nsp = mp("nsp");
        let data = mp("data");
        let id = mp("id");

        // Unsupported type (> 4).
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(5i64)),
                (nsp.clone(), mp("/"))
            ]))
            .is_err()
        );
        // Missing type.
        assert!(msgpack_codec::decode(&map(&[(nsp.clone(), mp("/"))])).is_err());
        // Missing / non-string namespace.
        assert!(msgpack_codec::decode(&map(&[(ty.clone(), Mp::from(1i64))])).is_err());
        // DISCONNECT must not carry data.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(1i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::Array(vec![])),
            ]))
            .is_err()
        );
        // EVENT data must be a non-empty array.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(2i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::from("not-an-array")),
            ]))
            .is_err()
        );
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(2i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::Array(vec![])),
            ]))
            .is_err()
        );
        // ACK requires an integer id.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(3i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::Array(vec![mp("ok")])),
            ]))
            .is_err()
        );
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(3i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::Array(vec![mp("ok")])),
                (id.clone(), mp("bad")),
            ]))
            .is_err()
        );
        // CONNECT data must be an object.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(0i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::from("nope")),
            ]))
            .is_err()
        );
        // CONNECT_ERROR data must be a string or object.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(4i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::from(123i64)),
            ]))
            .is_err()
        );
        // Non-string object keys inside payloads are rejected.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(2i64)),
                (nsp.clone(), mp("/")),
                (
                    data.clone(),
                    Mp::Array(vec![Mp::Map(vec![(Mp::from(1i64), mp("x"))])])
                ),
            ]))
            .is_err()
        );
        // Unsupported extension values are rejected.
        assert!(
            msgpack_codec::decode(&map(&[
                (ty.clone(), Mp::from(2i64)),
                (nsp.clone(), mp("/")),
                (data.clone(), Mp::Array(vec![Mp::Ext(1, vec![0])])),
            ]))
            .is_err()
        );
    }

    fn xorshift64(state: &mut u64) -> u64 {
        let mut value = *state;
        value ^= value << 13;
        value ^= value >> 7;
        value ^= value << 17;
        *state = value;
        value
    }

    #[test]
    fn malformed_and_oversized_json_frames_are_rejected() {
        for malformed in [
            "",
            "9",
            "451-",
            "451-[]",
            "451-[\"_placeholder\"]",
            "40{\"sid\":",
            "2[]",
            "2[",
            "2[\"ev\"",
            "3[]",
            "39999999999999999999999999999999",
        ] {
            let mut decoder = Decoder::new();
            assert!(
                decoder.decode_text(malformed).is_err(),
                "should reject {malformed:?}"
            );
        }
        // Too many announced binary attachments (1024 accepted as pending, 1025 rejected).
        let mut decoder = Decoder::new();
        assert_eq!(
            decoder
                .decode_text("51024-[\"ev\",{\"_placeholder\":true,\"num\":0}]")
                .unwrap(),
            None
        );
        assert!(decoder.is_pending());
        let mut decoder = Decoder::new();
        assert!(
            decoder
                .decode_text("51025-[\"ev\",{\"_placeholder\":true,\"num\":0}]")
                .is_err()
        );
        // serde_json's recursion limit stops deeply nested payloads.
        let deep = format!("2[\"ev\",{},{}]", "[".repeat(200), "]".repeat(200));
        let mut decoder = Decoder::new();
        assert!(decoder.decode_text(&deep).is_err());
    }

    #[test]
    fn random_malformed_frames_never_panic() {
        const ALPHABET: &[u8] = b"0123456789/,:\"[]{}abcXYZ-_\\ .#@!?<>|~`\n\t";
        let mut rng = 0x9E37_79B9_7F4A_7C15u64;
        for _ in 0..3000 {
            let len = (xorshift64(&mut rng) % 160) as usize;
            let mut text = String::with_capacity(len);
            for _ in 0..len {
                let index = (xorshift64(&mut rng) as usize) % ALPHABET.len();
                text.push(char::from(ALPHABET[index]));
            }
            let mut decoder = Decoder::new();
            let _ = decoder.decode_text(&text);
            let _ = decoder.decode_binary(Bytes::from_static(&[1, 2, 3]));
            let _ = crate::engine::decode_payload(&text, 1_000_000);
            let _ = crate::engine::parse_ws_text(&text);
        }
        // Random raw bytes through the public Engine.IO text/binary entry points.
        let mut rng = 0xD1B5_4A32_D192_ED03u64;
        for _ in 0..1000 {
            let len = (xorshift64(&mut rng) % 64) as usize;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                bytes.push((xorshift64(&mut rng) & 0xff) as u8);
            }
            let _ = crate::engine::parse_ws_binary(&bytes);
            if let Ok(text) = std::str::from_utf8(&bytes) {
                let _ = decoder_json_smoke(text);
            }
        }
    }

    fn decoder_json_smoke(text: &str) -> Result<(), Error> {
        let mut decoder = Decoder::new();
        decoder.decode_text(text).map(|_| ())
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_accepts_notepack_undefined_and_ext0_arraybuffers() {
        // Packet objects from socket.io-msgpack-parser always carry `data`, encoded as
        // fixext1 type 0 (`undefined`) when there is no auth payload.
        let connect = [
            0x83, 0xa4, b't', b'y', b'p', b'e', 0x00, // "type": 0
            0xa4, b'd', b'a', b't', b'a', 0xd4, 0x00, 0x00, // "data": undefined
            0xa3, b'n', b's', b'p', 0xa1, b'/', // "nsp": "/"
        ];
        let packet = msgpack_codec::decode(&connect).unwrap();
        assert_eq!(packet.packet_type, PacketType::Connect);
        assert_eq!(packet.nsp, "/");
        assert!(packet.data.is_null());

        let disconnect = [
            0x83, 0xa4, b't', b'y', b'p', b'e', 0x01, // "type": 1
            0xa4, b'd', b'a', b't', b'a', 0xd4, 0x00, 0x00, // "data": undefined
            0xa3, b'n', b's', b'p', 0xa1, b'/', // "nsp": "/"
        ];
        assert_eq!(
            msgpack_codec::decode(&disconnect).unwrap().packet_type,
            PacketType::Disconnect
        );

        // notepack.io encodes ArrayBuffer / typed arrays as ext type 0 rather than msgpack
        // bin; a one-byte `[0]` ArrayBuffer must stay binary and not be confused with undefined.
        let event = [
            0x83, 0xa4, b't', b'y', b'p', b'e', 0x02, // "type": 2
            0xa3, b'n', b's', b'p', 0xa1, b'/', // "nsp": "/"
            0xa4, b'd', b'a', b't', b'a', 0x93, // "data": [
            0xa2, b'e', b'v', // "ev",
            0xc7, 0x01, 0x00,
            0x00, // ext8 type 0 len 1 payload 0x00 -> ArrayBuffer([0]) -> bin
            0xc4, 0x01, 0x05, // bin8 len 1 payload 0x05
        ];
        let packet = msgpack_codec::decode(&event).unwrap();
        assert_eq!(packet.packet_type, PacketType::BinaryEvent);
        assert_eq!(
            packet.attachments,
            vec![Bytes::from_static(&[0]), Bytes::from_static(&[5])]
        );
        assert_eq!(
            packet.data,
            json!(["ev", { "_placeholder": true, "num": 0 }, { "_placeholder": true, "num": 1 }])
        );

        // Extension types other than 0 remain unsupported.
        let bad_event = [
            0x83, 0xa4, b't', b'y', b'p', b'e', 0x02, // "type": 2
            0xa3, b'n', b's', b'p', 0xa1, b'/', // "nsp": "/"
            0xa4, b'd', b'a', b't', b'a', 0x92, // "data": [
            0xa2, b'e', b'v', // "ev",
            0xc7, 0x01, 0x01, 0x00, // ext8 type 1
        ];
        assert!(msgpack_codec::decode(&bad_event).is_err());
    }

    #[cfg(feature = "msgpack")]
    #[test]
    fn msgpack_rejects_amplification_headers_deep_nesting_and_too_many_binaries() {
        use rmpv::Value as Mp;

        // A handful of bytes declaring multi-gigabyte containers or strings must fail without
        // allocating (the validator checks declared lengths against the remaining input).
        let huge: &[&[u8]] = &[
            &[0xdd, 0xff, 0xff, 0xff, 0xff], // array32(4B)
            &[0xdf, 0xff, 0xff, 0xff, 0xff], // map32(4B)
            &[0xdb, 0xff, 0xff, 0xff, 0xff], // str32(4G)
            &[0xc6, 0xff, 0xff, 0xff, 0xff], // bin32(4G)
            &[0xda, 0xff, 0xff],             // truncated str16
            &[0xdc, 0xff, 0xff],             // truncated array16
            &[0xc5, 0xff, 0xff],             // truncated bin16
            &[
                0x81, 0xa4, b't', b'y', b'p', b'e', 0x02, 0xa3, b'n', b's', b'p', 0xa1, b'/', 0xa4,
                b'd', b'a', b't', b'a', 0xdd, 0xff, 0xff, 0xff, 0xff,
            ],
            &[0xc1],
            &[0xc7, 0x01, 0x00, 0x00], // ext8 unsupported
            &[0xd4, 0x01, 0x00],       // fixext1 unsupported
        ];
        for bytes in huge {
            assert!(
                msgpack_codec::decode(bytes).is_err(),
                "should reject {bytes:02x?}"
            );
        }

        // Deep container nesting is rejected by the depth limit.
        let mut deep = vec![0x91u8; 100];
        deep.push(0xc0);
        assert!(msgpack_codec::decode(&deep).is_err());

        // More than 1024 embedded binary values are rejected.
        let map = |bins: usize| {
            let mut out = Vec::new();
            let fields = vec![
                (Mp::from("type"), Mp::from(2i64)),
                (Mp::from("nsp"), Mp::from("/")),
                (
                    Mp::from("data"),
                    Mp::Array(vec![
                        Mp::from("upload"),
                        Mp::Array((0..bins).map(|_| Mp::Binary(vec![])).collect()),
                    ]),
                ),
            ];
            rmpv::encode::write_value(&mut out, &Mp::Map(fields)).unwrap();
            out
        };
        assert!(msgpack_codec::decode(&map(MAX_BINARY_ATTACHMENTS + 1)).is_err());
        assert!(msgpack_codec::decode(&map(MAX_BINARY_ATTACHMENTS)).is_ok());

        // Pseudo-random byte strings never panic.
        let mut rng = 0x94D0_49BB_1331_11EBu64;
        for _ in 0..3000 {
            let len = (xorshift64(&mut rng) % 96) as usize;
            let mut bytes = Vec::with_capacity(len);
            for _ in 0..len {
                bytes.push((xorshift64(&mut rng) & 0xff) as u8);
            }
            let _ = msgpack_codec::decode(&bytes);
            let owned = Bytes::copy_from_slice(&bytes);
            let _ = msgpack_codec::decode_fast(&owned);
        }
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn fast_binary_event_and_ack_resolve_top_level_placeholders_without_value_tree() {
        let header = r#"51-/chat,7["upload",{"_placeholder":true,"num":0},{"nested":{"_placeholder":true,"num":0}},"tail"]"#;
        let mut fast = Decoder::new();
        assert!(fast.decode_binary_header_fast(header).unwrap().is_ok());
        assert!(fast.is_pending() && fast.has_fast_pending());
        assert!(fast.decode_text("2[\"x\"]").is_err());

        let bytes = Bytes::from_static(&[1, 2, 3, 255]);
        let decoded = fast.decode_binary_fast(bytes.clone()).unwrap().unwrap();
        match decoded {
            FastBinaryDecoded::Event(event) => {
                assert_eq!(event.nsp, "/chat");
                assert_eq!(event.id, Some(7));
                assert_eq!(event.event, "upload");
                assert_eq!(event.args.len(), 3);
                assert!(matches!(&event.args[0], Arg::Binary(b) if **b == *bytes));
                match &event.args[1] {
                    Arg::Json(Value::Object(map)) => {
                        let nested = map.get("nested").unwrap();
                        assert_eq!(nested.get("_placeholder"), Some(&Value::Bool(true)));
                        assert_eq!(nested.get("num"), Some(&Value::from(0)));
                    }
                    other => panic!("nested placeholder should stay JSON, got {other:?}"),
                }
                assert!(matches!(&event.args[2], Arg::Json(v) if v == &json!("tail")));
                assert_eq!(event.bytes, header.len() + 4);
            }
            _ => panic!("expected event"),
        }
        assert!(!fast.is_pending());

        // Reversed placeholder keys and multiple attachments; nested placeholder stays JSON.
        let ack_header = r#"62-/chat,9[{"_placeholder":true,"num":1},{"num":0,"_placeholder":true},[{"_placeholder":true,"num":0}]]"#;
        assert!(fast.decode_binary_header_fast(ack_header).unwrap().is_ok());
        assert!(
            fast.decode_binary_fast(Bytes::from_static(b"zero"))
                .unwrap()
                .is_none()
        );
        let decoded = fast
            .decode_binary_fast(Bytes::from_static(b"one"))
            .unwrap()
            .unwrap();
        match decoded {
            FastBinaryDecoded::Ack(ack) => {
                assert_eq!(ack.nsp, "/chat");
                assert_eq!(ack.id, 9);
                assert!(matches!(&ack.args[0], Arg::Binary(b) if b.as_ref() == b"one"));
                assert!(matches!(&ack.args[1], Arg::Binary(b) if b.as_ref() == b"zero"));
                match &ack.args[2] {
                    Arg::Json(Value::Array(items)) => {
                        assert_eq!(items.len(), 1);
                        assert_eq!(items[0].get("_placeholder"), Some(&Value::Bool(true)));
                    }
                    other => panic!("nested placeholder should stay JSON, got {other:?}"),
                }
            }
            _ => panic!("expected ack"),
        }

        // Out-of-range placeholder falls back to a JSON placeholder object, matching the
        // full decoder's `Arg::Json` resolution.
        let out_of_range = r#"51-["e",{"_placeholder":true,"num":4}]"#;
        assert!(
            fast.decode_binary_header_fast(out_of_range)
                .unwrap()
                .is_ok()
        );
        let decoded = fast
            .decode_binary_fast(Bytes::from_static(b"x"))
            .unwrap()
            .unwrap();
        match decoded {
            FastBinaryDecoded::Event(event) => {
                assert_eq!(event.event, "e");
                assert_eq!(event.args.len(), 1);
                assert!(
                    matches!(&event.args[0], Arg::Json(v) if v == &json!({"_placeholder": true, "num": 4}))
                );
            }
            _ => panic!("expected event"),
        }

        // Full public decoder semantics stay intact and agree on the same header.
        let mut full = Decoder::new();
        assert!(full.decode_text(header).unwrap().is_none());
        let packet = full.decode_binary(bytes).unwrap().unwrap();
        let (name, args) = packet.into_event_parts().unwrap();
        assert_eq!(name, "upload");
        assert_eq!(args.len(), 3);
        assert!(matches!(&args[0], Arg::Binary(b) if b.as_ref() == [1, 2, 3, 255]));
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn fast_binary_header_rejects_malformed_shapes() {
        let mut decoder = Decoder::new();
        for bad in [
            "50-[]",
            "51-[",
            "51025-[]",
            "51-/chat",
            "61-[\"only-ack-without-id\"]",
            "51-{\"not\":\"array\"}",
            "51-[\"event\"",
        ] {
            let result = decoder
                .decode_binary_header_fast(bad)
                .expect("5/6 prefix must take the fast header parser");
            assert!(result.is_err(), "expected error for {bad:?}");
            assert!(!decoder.is_pending());
        }
        // Non-binary frames are left to the plain parsers.
        assert!(decoder.decode_binary_header_fast("2[\"ev\"]").is_none());
        assert!(decoder.decode_binary_header_fast("3[\"ev\"]").is_none());
    }

    #[cfg(not(feature = "msgpack"))]
    #[test]
    fn json_size_hints_reserve_for_large_values() {
        let big = "x".repeat(64 * 1024);
        let value = json!({"blob": big.clone(), "nums": [1, 2, 3], "flag": true});
        let hint = json_value_size_hint(&value);
        assert!(
            hint >= big.len() + 32,
            "hint {hint} should cover large strings"
        );
        let frame = encode_event_frame("/", "big", vec![Arg::Json(value)], Some(12), None).unwrap();
        let EncodedFrame::Text { frame, .. } = frame else {
            panic!("JSON encoder must produce a text frame");
        };
        assert!(frame.as_str().contains(&big));

        // The estimate stops at the node budget instead of walking a huge array/object tree,
        // so it stays bounded even when the serialized payload is much larger.
        let huge = Value::Array((0..100_000).map(|n| json!({"n": n})).collect());
        let bounded_hint = json_value_size_hint(&huge);
        assert!(
            bounded_hint < 16 * 1024,
            "bounded hint must not recurse over every node: {bounded_hint}"
        );
        let encoded =
            encode_event_frame("/", "huge", vec![Arg::Json(huge)], Some(1), None).unwrap();
        let EncodedFrame::Text { frame, .. } = encoded else {
            panic!("JSON encoder must produce a text frame");
        };
        assert!(frame.as_str().len() > bounded_hint);
        // Deep nesting also stops at the depth limit and still encodes correctly.
        let mut deep = json!("leaf");
        for _ in 0..64 {
            deep = Value::Array(vec![deep]);
        }
        let deep_hint = json_value_size_hint(&deep);
        assert!(
            deep_hint <= 16 * 8,
            "deep hint should remain tiny: {deep_hint}"
        );
        let encoded =
            encode_event_frame("/", "deep", vec![Arg::Json(deep)], Some(2), None).unwrap();
        let EncodedFrame::Text { frame, .. } = encoded else {
            panic!("JSON encoder must produce a text frame");
        };
        assert!(frame.as_str().contains("leaf"));
    }
}
