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
use std::fmt;
use std::io::Write as _;

use axum::extract::ws::Utf8Bytes;
use bytes::Bytes;
use serde::de::{self, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{Value, json};

use crate::arg::{Arg, ConnectError};
use crate::error::Error;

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
            data: serde_json::to_value(error).unwrap_or_else(|_| json!({ "message": error.message })),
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
        let Packet { data, attachments, .. } = self;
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
        let Packet { data, attachments, .. } = self;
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
    pub(crate) fn encode_with(&self, id: Option<u64>, offset: Option<&str>) -> Result<(String, Vec<Bytes>), Error> {
        let mut out = Vec::with_capacity(64 + self.nsp.len());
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
    ) -> Result<(Utf8Bytes, Vec<Bytes>), Error> {
        let mut out = Vec::with_capacity(64 + self.nsp.len());
        out.push(b'4');
        self.write_text(&mut out, id, offset)?;
        let text = into_utf8_string(out);
        Ok((Utf8Bytes::from(text), self.attachments.clone()))
    }

    /// Write the Socket.IO text packet (without the Engine.IO `4` prefix) into `out`.
    fn write_text(&self, out: &mut Vec<u8>, id_override: Option<u64>, offset: Option<&str>) -> Result<(), Error> {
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
                    return Err(Error::Protocol("DISCONNECT packet cannot carry data".into()));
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

/// Encode the server's `CONNECT` response frame (`40{"sid":...,"pid":...}`) directly,
/// avoiding a `Value` map, a `Packet` and the generic packet encoder on every connection.
pub(crate) fn encode_connect_frame(nsp: &str, sid: &str, pid: Option<&str>) -> Utf8Bytes {
    let mut out = Vec::with_capacity(64 + nsp.len() + sid.len() + pid.map_or(0, str::len));
    out.extend_from_slice(b"40");
    if !nsp.is_empty() && nsp != "/" {
        out.extend_from_slice(nsp.as_bytes());
        out.push(b',');
    }
    out.extend_from_slice(b"{\"sid\":");
    serde_json::to_writer(&mut out, sid).expect("serializing a string into a Vec cannot fail");
    if let Some(pid) = pid {
        out.extend_from_slice(b",\"pid\":");
        serde_json::to_writer(&mut out, pid).expect("serializing a string into a Vec cannot fail");
    }
    out.push(b'}');
    Utf8Bytes::from(into_utf8_string(out))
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
) -> Result<(Utf8Bytes, Vec<Bytes>), Error> {
    write_event_or_ack_frame(nsp, Some(event), args, id, offset)
}

/// Append a recovery offset to an already encoded Socket.IO event frame.
///
/// The offset is spliced in just before the closing `]` of the data array (the default
/// Socket.IO convention), without decoding or re-encoding the JSON payload. Frames that do
/// not end with an array (for example CONNECT or DISCONNECT) are returned unchanged, matching
/// the structured [`crate::adapter::append_offset`] behaviour.
#[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
pub(crate) fn append_offset_to_frame(frame: &Utf8Bytes, offset: &str) -> Utf8Bytes {
    let text = frame.as_str();
    if offset.is_empty() || !text.ends_with(']') {
        return frame.clone();
    }
    // Recovery offsets and local pseudo-offsets only contain ASCII letters, digits and `-`.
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

/// Encode an ACK packet straight into an Engine.IO text frame.
pub(crate) fn encode_ack_frame(nsp: &str, id: u64, args: Vec<Arg>) -> Result<(Utf8Bytes, Vec<Bytes>), Error> {
    write_event_or_ack_frame(nsp, None, args, Some(id), None)
}

fn write_event_or_ack_frame(
    nsp: &str,
    event: Option<&str>,
    args: Vec<Arg>,
    id: Option<u64>,
    offset: Option<&str>,
) -> Result<(Utf8Bytes, Vec<Bytes>), Error> {
    let is_event = event.is_some();
    if !is_event && id.is_none() {
        return Err(Error::Protocol("ACK packet requires an id".into()));
    }
    let binary_count = args.iter().filter(|arg| arg.is_binary()).count();
    let packet_type = match (is_event, binary_count > 0) {
        (true, false) => PacketType::Event,
        (true, true) => PacketType::BinaryEvent,
        (false, false) => PacketType::Ack,
        (false, true) => PacketType::BinaryAck,
    };
    let mut out = Vec::with_capacity(64 + nsp.len());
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
        serde_json::to_writer(&mut out, event)?;
        first = false;
    }
    for arg in args {
        if !first {
            out.push(b',');
        }
        first = false;
        match arg {
            Arg::Json(value) => serde_json::to_writer(&mut out, &value)?,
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
        serde_json::to_writer(&mut out, offset)?;
    }
    out.push(b']');
    let text = into_utf8_string(out);
    Ok((Utf8Bytes::from(text), attachments))
}

/// Whether `value` is a default-parser binary placeholder and which attachment it points to.
pub fn placeholder_index(value: &Value) -> Option<usize> {
    let object = value.as_object()?;
    if object.get("_placeholder").and_then(Value::as_bool) != Some(true) {
        return None;
    }
    object.get("num").and_then(Value::as_u64).map(|num| num as usize)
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
}

#[derive(Debug)]
struct PendingBinary {
    packet: Packet,
    expected: usize,
}

impl Decoder {
    /// Create an empty decoder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the decoder is waiting for binary attachments.
    pub fn is_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Feed the text part of an Engine.IO message frame (without the leading `4`).
    ///
    /// Returns `Ok(Some(packet))` when the packet is complete, `Ok(None)` when binary
    /// attachments are still expected, and an error for malformed packets.
    pub fn decode_text(&mut self, input: &str) -> Result<Option<Packet>, Error> {
        if self.pending.is_some() {
            return Err(Error::Protocol(
                "received a text packet while waiting for binary attachments".into(),
            ));
        }
        let (packet, expected) = parse_text(input)?;
        if expected == 0 {
            Ok(Some(packet))
        } else {
            self.pending = Some(PendingBinary { packet, expected });
            Ok(None)
        }
    }

    /// Feed one binary attachment frame. Returns the complete packet once the last
    /// announced attachment has arrived.
    pub fn decode_binary(&mut self, data: Bytes) -> Result<Option<Packet>, Error> {
        let Some(pending) = self.pending.as_mut() else {
            return Err(Error::Protocol(
                "received an unexpected binary attachment".into(),
            ));
        };
        if pending.packet.attachments.len() >= pending.expected {
            return Err(Error::Protocol("too many binary attachments".into()));
        }
        pending.packet.attachments.push(data);
        if pending.packet.attachments.len() == pending.expected {
            let pending = self.pending.take().expect("pending packet exists");
            Ok(Some(pending.packet))
        } else {
            Ok(None)
        }
    }
}

/// A plain (non-binary) EVENT packet parsed straight into event name + arguments, skipping
/// the intermediate `serde_json::Value` array that [`Packet::data`] would hold.
#[derive(Debug)]
pub(crate) struct FastEvent<'a> {
    /// Borrows the namespace slice straight from the input frame (non-root namespaces no
    /// longer allocate a `String` per inbound event); root uses a static `"/"`.
    pub nsp: Cow<'a, str>,
    pub id: Option<u64>,
    pub event: String,
    pub args: Vec<Arg>,
}

/// First element of an EVENT payload, parsed without an intermediate `Value`.
struct EventName(String);

impl<'de> Deserialize<'de> for EventName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EventNameVisitor;

        impl Visitor<'_> for EventNameVisitor {
            type Value = EventName;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string or number event name")
            }

            fn visit_str<E: de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(EventName(value.to_owned()))
            }

            fn visit_string<E: de::Error>(self, value: String) -> Result<Self::Value, E> {
                Ok(EventName(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> Result<Self::Value, E> {
                Ok(EventName(serde_json::Number::from(value).to_string()))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> Result<Self::Value, E> {
                Ok(EventName(serde_json::Number::from(value).to_string()))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> Result<Self::Value, E> {
                serde_json::Number::from_f64(value)
                    .map(|number| EventName(number.to_string()))
                    .ok_or_else(|| E::custom("EVENT name number must be finite"))
            }
        }

        deserializer.deserialize_any(EventNameVisitor)
    }
}

struct EventPayload {
    event: String,
    args: Vec<Arg>,
}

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

impl Decoder {
    /// Fast path for plain EVENT packets (`2…`): parse the event name and arguments directly
    /// into `(String, Vec<Arg>)` without building the intermediate `Value` tree used by
    /// [`Decoder::decode_text`]. Returns `None` when this decoder is waiting for binary
    /// attachments or the packet is not a plain EVENT, in which case callers should fall
    /// back to [`Decoder::decode_text`].
    pub(crate) fn decode_event_fast<'a>(&mut self, input: &'a str) -> Option<Result<FastEvent<'a>, Error>> {
        if self.pending.is_some() {
            return None;
        }
        decode_plain_event(input)
    }

    /// Fast path for plain ACK packets (`3…`): parse id + arguments directly into
    /// `Vec<Arg>` without the intermediate `Packet`/`Value` tree.
    pub(crate) fn decode_ack_fast<'a>(&mut self, input: &'a str) -> Option<Result<FastAck<'a>, Error>> {
        if self.pending.is_some() {
            return None;
        }
        decode_plain_ack(input)
    }
}

/// Parse a plain EVENT frame without touching `Decoder` state. Returns `None` when `input`
/// is not an EVENT packet (`2…`); callers are responsible for checking that binary
/// assembly is not pending.
pub(crate) fn decode_plain_event(input: &str) -> Option<Result<FastEvent<'_>, Error>> {
    if !input.starts_with('2') {
        return None;
    }
    Some(parse_plain_event(input))
}

/// Parse a plain ACK frame without touching `Decoder` state. Returns `None` when `input` is
/// not an ACK packet (`3…`).
pub(crate) fn decode_plain_ack(input: &str) -> Option<Result<FastAck<'_>, Error>> {
    if !input.starts_with('3') {
        return None;
    }
    Some(parse_plain_ack(input))
}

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
                return Err(Error::Protocol(
                    "CONNECT payload must be an object".into(),
                ));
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
            encode(&Packet::connect("/admin", json!({"sid": "oSO0OpakMV_3jnilAAAA"}))),
            "0/admin,{\"sid\":\"oSO0OpakMV_3jnilAAAA\"}"
        );
        assert_eq!(
            encode(&Packet::connect_error("/", &ConnectError::new("Not authorized"))),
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
        let (text, _) = packet.encode_with(Some(7), Some("1700000000000-0")).unwrap();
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
        assert_eq!(text, "51-[\"bin\",{\"_placeholder\":true,\"num\":0},\"9-9\"]");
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
        assert_eq!(fast_args, vec![json!(1), json!({"a": [true, null]}), json!("x")]);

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
        let root = decoder.decode_event_fast("242[\"answer\"]").unwrap().unwrap();
        assert_eq!(root.nsp, "/");
        assert!(matches!(root.nsp, Cow::Borrowed("/")));
        assert_eq!(root.id, Some(42));
        assert_eq!(root.event, "answer");
        let decimal = decoder.decode_event_fast("2[1.5]").unwrap().unwrap();
        assert_eq!(decimal.event, "1.5");

        // Binary events, other packet types and decoders with pending attachments fall back.
        assert!(decoder.decode_event_fast("51-[\"bin\",{\"_placeholder\":true,\"num\":0}]").is_none());
        assert!(decoder.decode_event_fast("0/admin,{\"token\":\"x\"}").is_none());
        assert!(decoder.decode_event_fast("3[\"ack\"]").is_none());
        assert!(decoder.decode_event_fast("2[]").unwrap().is_err());
        assert!(decoder.decode_event_fast("2{}").unwrap().is_err());
        assert!(decoder.decode_event_fast("2[\"x\",]").unwrap().is_err());
    }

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
            decoded.into_args().into_iter().map(Arg::into_value).collect::<Vec<_>>(),
            fast_args
        );

        // Root namespace borrows "/" and leading JSON whitespace is accepted like the full decoder.
        let root = decoder.decode_ack_fast("37 [\"done\"]").expect("ack").unwrap();
        assert_eq!(root.nsp, "/");
        assert!(matches!(root.nsp, Cow::Borrowed("/")));
        assert_eq!(root.id, 7);
        assert_eq!(
            root.args.into_iter().map(Arg::into_value).collect::<Vec<_>>(),
            vec![json!("done")]
        );

        // Other packet types and pending binary decoders fall back to the full decoder.
        assert!(decoder.decode_ack_fast("2[\"event\"]").is_none());
        assert!(decoder.decode_ack_fast("61-1[{\"_placeholder\":true,\"num\":0}]").is_none());
        assert!(decoder.decode_ack_fast("3[\"missing-id\"]").unwrap().is_err());
        assert!(decoder.decode_ack_fast("3/admin,1{}").unwrap().is_err());
        assert!(decoder.decode_ack_fast("3/admin,").unwrap().is_err());
        assert!(decoder.decode_text("61-1[{\"_placeholder\":true,\"num\":0}]").unwrap().is_none());
        assert!(decoder.decode_ack_fast("32[\"while-pending\"]").is_none());
        assert!(decoder.decode_event_fast("22[\"while-pending\"]").is_none());
    }

    #[test]
    fn connect_frame_encoder_matches_protocol_examples() {
        assert_eq!(
            encode_connect_frame("/", "sid-1", None).as_str(),
            "40{\"sid\":\"sid-1\"}"
        );
        assert_eq!(
            encode_connect_frame("/admin", "a\"b", Some("p\\q")).as_str(),
            "40/admin,{\"sid\":\"a\\\"b\",\"pid\":\"p\\\\q\"}"
        );
        let frame = encode_connect_frame("/x", "s", Some("p"));
        assert_eq!(
            serde_json::from_str::<Value>(frame.as_str().strip_prefix("40/x,").unwrap()).unwrap(),
            json!({"sid": "s", "pid": "p"})
        );
    }

    #[test]
    fn append_offset_escapes_non_simple_offsets() {
        let frame = Utf8Bytes::from("2[\"ev\",1]");
        let offset = "weird\"\\offset";
        let stamped = append_offset_to_frame(&frame, offset);
        let value: Value = serde_json::from_str(stamped.as_str().strip_prefix('2').unwrap()).unwrap();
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
        let (old_text, old_attachments) = packet.encode_frame_with(None, Some("123-0")).unwrap();
        let (frame, attachments) = encode_event_frame("/chat", "upload", args.clone(), Some(9), Some("123-0")).unwrap();
        assert_eq!(frame.as_str(), old_text.as_str());
        assert_eq!(attachments, old_attachments);
        assert_eq!(
            frame.as_str(),
            "451-/chat,9[\"upload\",{\"n\":1,\"name\":\"a.bin\"},{\"_placeholder\":true,\"num\":0},[true,null],\"123-0\"]"
        );

        // Main namespace event without id or offset.
        let packet = Packet::event("/", vec![Arg::Json(json!("ping"))], None);
        let (old_text, _) = packet.encode_frame_with(None, None).unwrap();
        let (frame, attachments) = encode_event_frame("/", "ping", Vec::new(), None, None).unwrap();
        assert_eq!(frame.as_str(), old_text.as_str());
        assert!(attachments.is_empty());
        assert_eq!(frame.as_str(), "42[\"ping\"]");

        // ACK with binary attachment.
        let mut ack_args = vec![Arg::Json(json!("upload"))];
        ack_args.extend(args);
        let packet = Packet::ack("/admin", 15, ack_args.clone());
        let (old_text, old_attachments) = packet.encode_frame_with(None, None).unwrap();
        let (frame, attachments) = encode_ack_frame("/admin", 15, ack_args).unwrap();
        assert_eq!(frame.as_str(), old_text.as_str());
        assert_eq!(attachments, old_attachments);
        assert!(frame.as_str().starts_with("461-/admin,15[\"upload\","));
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

        let packet = Packet::ack("/", 4, vec![Arg::Json(json!("ok")), Arg::Binary(Bytes::from_static(&[1]))]);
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

    #[test]
    fn append_offset_to_frame_only_stamps_array_payloads_without_decoding_json() {
        let frame = Utf8Bytes::from("42[\"room-message\",{\"text\":\"hi\"}]");
        let stamped = append_offset_to_frame(&frame, "1700000000000-3");
        assert_eq!(stamped.as_str(), "42[\"room-message\",{\"text\":\"hi\"},\"1700000000000-3\"]");
        // The original frame is untouched.
        assert_eq!(frame.as_str(), "42[\"room-message\",{\"text\":\"hi\"}]");

        // Binary event frames are arrays too (the placeholder stays untouched).
        let binary = Utf8Bytes::from("451-[\"upload\",{\"_placeholder\":true,\"num\":0}]");
        let stamped = append_offset_to_frame(&binary, "9-0");
        assert_eq!(stamped.as_str(), "451-[\"upload\",{\"_placeholder\":true,\"num\":0},\"9-0\"]");

        // Non-array payloads (CONNECT object, empty DISCONNECT...) are returned unchanged.
        let connect = Utf8Bytes::from("40{\"sid\":\"abc\"}");
        assert_eq!(append_offset_to_frame(&connect, "1-0").as_str(), "40{\"sid\":\"abc\"}");
        let cleanup = Utf8Bytes::from("4");
        assert_eq!(append_offset_to_frame(&cleanup, "1-0").as_str(), "4");
    }
}