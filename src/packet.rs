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

use bytes::Bytes;
use serde_json::{Value, json};

use crate::arg::{Arg, ConnectError};
use crate::error::Error;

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
    /// Namespace, `/` for the main namespace.
    pub nsp: String,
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
            nsp: nsp.into(),
            data,
            id: None,
            attachments: Vec::new(),
        }
    }

    /// Build a `CONNECT_ERROR` packet.
    pub fn connect_error(nsp: impl Into<String>, error: &ConnectError) -> Self {
        Self {
            packet_type: PacketType::ConnectError,
            nsp: nsp.into(),
            data: serde_json::to_value(error).unwrap_or_else(|_| json!({ "message": error.message })),
            id: None,
            attachments: Vec::new(),
        }
    }

    /// Build a `DISCONNECT` packet.
    pub fn disconnect(nsp: impl Into<String>) -> Self {
        Self {
            packet_type: PacketType::Disconnect,
            nsp: nsp.into(),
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
            nsp: nsp.into(),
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
            nsp: nsp.into(),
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
        let mut out = String::with_capacity(32);
        out.push(char::from(b'0' + self.packet_type as u8));

        if self.packet_type.is_binary() {
            if self.attachments.is_empty() {
                return Err(Error::Protocol(
                    "binary packet requires at least one attachment".into(),
                ));
            }
            out.push_str(&self.attachments.len().to_string());
            out.push('-');
        }

        if self.nsp != "/" && !self.nsp.is_empty() {
            out.push_str(&self.nsp);
            out.push(',');
        }

        if self.packet_type.has_id()
            && let Some(id) = id.or(self.id)
        {
            out.push_str(&id.to_string());
        }

        match self.packet_type {
            PacketType::Disconnect => {
                if !self.data.is_null() {
                    return Err(Error::Protocol("DISCONNECT packet cannot carry data".into()));
                }
            }
            PacketType::Connect | PacketType::ConnectError => {
                if !self.data.is_null() {
                    out.push_str(&serde_json::to_string(&self.data)?);
                }
            }
            PacketType::Event | PacketType::BinaryEvent => {
                let Some(values) = self.data.as_array() else {
                    return Err(Error::Protocol("EVENT payload must be an array".into()));
                };
                if values.is_empty() {
                    return Err(Error::Protocol("EVENT payload must not be empty".into()));
                }
                let payload = serde_json::to_string(&self.data)?;
                match offset.filter(|offset| !offset.is_empty()) {
                    Some(offset) => {
                        // `payload` is a serialized JSON array, so it ends with `]`; splice the
                        // offset in as the final element without cloning the value tree.
                        let body = payload.strip_suffix(']').unwrap_or(&payload);
                        out.push_str(body);
                        if body.len() > 1 {
                            out.push(',');
                        }
                        out.push_str(&serde_json::to_string(offset)?);
                        out.push(']');
                    }
                    None => out.push_str(&payload),
                }
            }
            PacketType::Ack | PacketType::BinaryAck => {
                if !self.data.is_array() {
                    return Err(Error::Protocol("ACK payload must be an array".into()));
                }
                if id.or(self.id).is_none() {
                    return Err(Error::Protocol("ACK packet requires an id".into()));
                }
                out.push_str(&serde_json::to_string(&self.data)?);
            }
        }

        Ok((out, self.attachments.clone()))
    }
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

    let nsp = if index < bytes.len() && bytes[index] == b'/' {
        let start = index;
        while index < bytes.len() && bytes[index] != b',' {
            index += 1;
        }
        if index >= bytes.len() {
            return Err(Error::Protocol(
                "namespace must be followed by a comma".into(),
            ));
        }
        let nsp = input[start..index].to_owned();
        index += 1;
        nsp
    } else {
        "/".to_owned()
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
}