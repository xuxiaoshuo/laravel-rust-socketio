//! Event arguments, acknowledgements, handshake data and small helper traits.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use serde::de::{self, Deserializer};
use serde::ser::{SerializeStruct, Serializer};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::oneshot;

/// One argument of a Socket.IO event.
///
/// JSON values travel as-is; [`Arg::Binary`] arguments are sent as binary attachments
/// (`BINARY_EVENT` / `BINARY_ACK` packets).
///
/// When serialized to JSON (for example in acknowledgement results returned to Rust callers
/// or in adapter wire messages), `Arg::Json` serializes as the plain JSON value and
/// `Arg::Binary` as `{ "$sio_binary": "<base64>" }`.
#[derive(Clone, Debug)]
pub enum Arg {
    /// A JSON value.
    Json(Value),
    /// A binary attachment.
    Binary(Bytes),
}

/// JSON key marking a serialized [`Arg::Binary`] value.
const BINARY_MARKER: &str = "$sio_binary";

impl Arg {
    /// Convert into a plain JSON value: JSON arguments are returned unchanged, binary
    /// arguments become `{ "$sio_binary": "<base64>" }`.
    pub fn into_value(self) -> Value {
        match self {
            Arg::Json(value) => value,
            Arg::Binary(bytes) => serde_json::json!({ BINARY_MARKER: STANDARD.encode(&bytes) }),
        }
    }

    /// Borrow the JSON value, if this argument is JSON.
    pub fn as_value(&self) -> Option<&Value> {
        match self {
            Arg::Json(value) => Some(value),
            Arg::Binary(_) => None,
        }
    }

    /// Borrow the binary payload, if this argument is binary.
    pub fn as_binary(&self) -> Option<&Bytes> {
        match self {
            Arg::Json(_) => None,
            Arg::Binary(bytes) => Some(bytes),
        }
    }

    /// Whether this is a binary argument.
    pub fn is_binary(&self) -> bool {
        matches!(self, Arg::Binary(_))
    }

    /// Whether this is a JSON string argument.
    pub(crate) fn is_string(&self) -> bool {
        matches!(self, Arg::Json(Value::String(_)))
    }
}

impl fmt::Display for Arg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Arg::Json(value) => write!(f, "{value}"),
            Arg::Binary(bytes) => write!(f, "<{} bytes>", bytes.len()),
        }
    }
}

impl Serialize for Arg {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Arg::Json(value) => value.serialize(serializer),
            Arg::Binary(bytes) => {
                let mut state = serializer.serialize_struct("Arg", 1)?;
                state.serialize_field(BINARY_MARKER, &STANDARD.encode(bytes))?;
                state.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for Arg {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        if let Value::Object(map) = &value
            && map.len() == 1
            && let Some(encoded) = map.get(BINARY_MARKER)
        {
            let encoded = encoded
                .as_str()
                .ok_or_else(|| de::Error::custom("binary argument must be a base64 string"))?;
            let bytes = STANDARD.decode(encoded).map_err(de::Error::custom)?;
            return Ok(Arg::Binary(Bytes::from(bytes)));
        }
        // Move the already-parsed JSON value instead of cloning the whole tree.
        Ok(Arg::Json(value))
    }
}

impl From<Value> for Arg {
    fn from(value: Value) -> Self {
        Arg::Json(value)
    }
}

impl From<&str> for Arg {
    fn from(value: &str) -> Self {
        Arg::Json(Value::String(value.to_owned()))
    }
}

impl From<String> for Arg {
    fn from(value: String) -> Self {
        Arg::Json(Value::String(value))
    }
}

impl From<&String> for Arg {
    fn from(value: &String) -> Self {
        Arg::Json(Value::String(value.clone()))
    }
}

impl From<bool> for Arg {
    fn from(value: bool) -> Self {
        Arg::Json(Value::Bool(value))
    }
}

macro_rules! arg_from_number {
    ($($ty:ty),* $(,)?) => {
        $(
            impl From<$ty> for Arg {
                fn from(value: $ty) -> Self {
                    Arg::Json(Value::from(value))
                }
            }
        )*
    };
}

arg_from_number!(i8, i16, i32, i64, u8, u16, u32, u64, f32, f64, usize, isize);

impl From<Bytes> for Arg {
    fn from(value: Bytes) -> Self {
        Arg::Binary(value)
    }
}

impl From<Vec<u8>> for Arg {
    fn from(value: Vec<u8>) -> Self {
        Arg::Binary(Bytes::from(value))
    }
}

impl From<&[u8]> for Arg {
    fn from(value: &[u8]) -> Self {
        Arg::Binary(Bytes::copy_from_slice(value))
    }
}

/// Converts a value into the argument list of an emitted event.
///
/// ```
/// use laravel_socketio::prelude::*;
/// use serde_json::json;
///
/// let single = json!({"hello": "world"}).into_args();
/// assert_eq!(single.len(), 1);
///
/// let several = ("hello", 1, true).into_args();
/// assert_eq!(several.len(), 3);
///
/// let none = ().into_args();
/// assert!(none.is_empty());
/// ```
pub trait IntoArgs {
    /// Convert into event arguments.
    fn into_args(self) -> Vec<Arg>;
}

impl IntoArgs for Arg {
    fn into_args(self) -> Vec<Arg> {
        vec![self]
    }
}

impl IntoArgs for Value {
    fn into_args(self) -> Vec<Arg> {
        vec![Arg::Json(self)]
    }
}

impl IntoArgs for &str {
    fn into_args(self) -> Vec<Arg> {
        vec![Arg::from(self)]
    }
}

impl IntoArgs for String {
    fn into_args(self) -> Vec<Arg> {
        vec![Arg::from(self)]
    }
}

impl IntoArgs for bool {
    fn into_args(self) -> Vec<Arg> {
        vec![Arg::from(self)]
    }
}

macro_rules! into_args_number {
    ($($ty:ty),* $(,)?) => {
        $(
            impl IntoArgs for $ty {
                fn into_args(self) -> Vec<Arg> {
                    vec![Arg::from(self)]
                }
            }
        )*
    };
}

into_args_number!(i32, i64, u32, u64, f32, f64, usize);

impl IntoArgs for Bytes {
    fn into_args(self) -> Vec<Arg> {
        vec![Arg::Binary(self)]
    }
}

impl IntoArgs for Vec<Arg> {
    fn into_args(self) -> Vec<Arg> {
        self
    }
}

impl<T: Into<Arg>, const N: usize> IntoArgs for [T; N] {
    fn into_args(self) -> Vec<Arg> {
        self.into_iter().map(Into::into).collect()
    }
}

impl IntoArgs for () {
    fn into_args(self) -> Vec<Arg> {
        Vec::new()
    }
}

macro_rules! into_args_tuple {
    ($($name:ident),+) => {
        impl<$($name: Into<Arg>),+> IntoArgs for ($($name,)+) {
            #[allow(non_snake_case)]
            fn into_args(self) -> Vec<Arg> {
                let ($($name,)+) = self;
                vec![$($name.into()),+]
            }
        }
    };
}

into_args_tuple!(A);
into_args_tuple!(A, B);
into_args_tuple!(A, B, C);
into_args_tuple!(A, B, C, D);
into_args_tuple!(A, B, C, D, E);
into_args_tuple!(A, B, C, D, E, F);
into_args_tuple!(A, B, C, D, E, F, G);
into_args_tuple!(A, B, C, D, E, F, G, H);

/// Converts a value into room names.
pub trait IntoRooms {
    /// Convert into room names.
    fn into_rooms(self) -> Vec<String>;
}

impl IntoRooms for &str {
    fn into_rooms(self) -> Vec<String> {
        vec![self.to_owned()]
    }
}

impl IntoRooms for String {
    fn into_rooms(self) -> Vec<String> {
        vec![self]
    }
}

impl IntoRooms for &String {
    fn into_rooms(self) -> Vec<String> {
        vec![self.clone()]
    }
}

impl IntoRooms for Vec<String> {
    fn into_rooms(self) -> Vec<String> {
        self
    }
}

impl IntoRooms for Vec<&str> {
    fn into_rooms(self) -> Vec<String> {
        self.into_iter().map(str::to_owned).collect()
    }
}

impl IntoRooms for &[String] {
    fn into_rooms(self) -> Vec<String> {
        self.to_vec()
    }
}

impl<const N: usize> IntoRooms for [&str; N] {
    fn into_rooms(self) -> Vec<String> {
        self.into_iter().map(str::to_owned).collect()
    }
}

impl<const N: usize> IntoRooms for [String; N] {
    fn into_rooms(self) -> Vec<String> {
        self.into_iter().collect()
    }
}

/// A one-shot acknowledgement callback.
///
/// The first call to [`Ack::send`] wins; later calls (and clones) are ignored. When the
/// receiving side never acknowledges, the sender's future resolves with
/// [`Error::AckTimeout`](crate::Error::AckTimeout).
enum AckTarget {
    Channel(oneshot::Sender<Vec<Arg>>),
    /// Delivers a client event acknowledgement directly: the socket and ack id are enough to
    /// encode and write the ACK frame when the handler replies (no boxed closure and no
    /// cloned namespace name per event).
    ClientEvent {
        socket: Weak<crate::socket::SocketInner>,
        id: u64,
    },
}

#[derive(Clone)]
pub struct Ack {
    inner: Arc<Mutex<Option<AckTarget>>>,
}

impl fmt::Debug for Ack {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ack")
            .field("sent", &self.is_sent())
            .finish()
    }
}

impl Ack {
    /// Create an acknowledgement and the receiver its response will arrive on.
    pub fn channel() -> (Ack, oneshot::Receiver<Vec<Arg>>) {
        let (tx, rx) = oneshot::channel();
        (
            Ack {
                inner: Arc::new(Mutex::new(Some(AckTarget::Channel(tx)))),
            },
            rx,
        )
    }

    /// Create an acknowledgement that answers a client EVENT directly when sent.
    pub(crate) fn for_client_event(socket: Weak<crate::socket::SocketInner>, id: u64) -> Ack {
        Ack {
            inner: Arc::new(Mutex::new(Some(AckTarget::ClientEvent { socket, id }))),
        }
    }

    /// Send the acknowledgement response.
    ///
    /// Returns `true` when this call sent the response, `false` when it was already sent
    /// or the other side stopped waiting.
    pub fn send(&self, args: impl IntoArgs) -> bool {
        self.send_raw(args.into_args())
    }

    /// Send an already-built argument list.
    pub fn send_raw(&self, args: Vec<Arg>) -> bool {
        let target = self.inner.lock().expect("ack mutex poisoned").take();
        match target {
            Some(AckTarget::Channel(sender)) => sender.send(args).is_ok(),
            Some(AckTarget::ClientEvent { socket, id }) => {
                if let Some(inner) = socket.upgrade() {
                    let socket = crate::socket::Socket { inner };
                    if let Some(encoded) =
                        crate::socket::EncodedPacket::encode_ack(socket.nsp(), id, args)
                    {
                        socket.deliver_encoded(&encoded);
                    }
                }
                true
            }
            None => false,
        }
    }

    /// Whether a response was already sent.
    pub fn is_sent(&self) -> bool {
        self.inner.lock().expect("ack mutex poisoned").is_none()
    }
}

/// The payload of a `CONNECT_ERROR` packet, also returned by connection middlewares.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ConnectError {
    /// Human readable reason, sent to the client as `err.message`.
    pub message: String,
    /// Optional structured details, sent to the client as `err.data`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl ConnectError {
    /// Create a connect error with a message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            data: None,
        }
    }

    /// Create a connect error with a message and extra data.
    pub fn with_data(message: impl Into<String>, data: Value) -> Self {
        Self {
            message: message.into(),
            data: Some(data),
        }
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ConnectError {}

impl From<&str> for ConnectError {
    fn from(message: &str) -> Self {
        ConnectError::new(message)
    }
}

impl From<String> for ConnectError {
    fn from(message: String) -> Self {
        ConnectError::new(message)
    }
}

/// Information about the HTTP request that opened the Engine.IO connection, exposed on
/// `socket.handshake`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Handshake {
    /// Request headers, with lowercase names.
    pub headers: Vec<(String, String)>,
    /// Query string parameters of the opening request (including `EIO`, `transport`, `t`,
    /// and any custom parameter the client added).
    pub query: HashMap<String, String>,
    /// The auth payload sent by the client in its `CONNECT` packet (`socket.auth`).
    #[serde(default)]
    pub auth: Value,
    /// The client's IP address, when known.
    #[serde(default)]
    pub address: String,
    /// Whether the opening request was made over HTTPS.
    #[serde(default)]
    pub secure: bool,
    /// The URL of the opening request.
    #[serde(default)]
    pub url: String,
    /// Unix timestamp in milliseconds when the connection was opened.
    #[serde(default)]
    pub issued: u64,
}

impl Handshake {
    /// Read a header by name (case-insensitive).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// Read a query string parameter.
    pub fn query(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn args_from_tuples_and_single_values() {
        assert_eq!(("a", 1, true).into_args().len(), 3);
        assert_eq!(json!({"a": 1}).into_args().len(), 1);
        assert!(().into_args().is_empty());
        let binary: Arg = vec![1u8, 2, 3].into();
        assert_eq!(binary.as_binary().unwrap().as_ref(), &[1, 2, 3]);
    }

    #[test]
    fn arg_serde_roundtrip() {
        let args = vec![
            Arg::Json(json!({"a": [1, 2]})),
            Arg::Binary(Bytes::from_static(&[9, 8, 7])),
        ];
        let encoded = serde_json::to_string(&args).unwrap();
        let decoded: Vec<Arg> = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded[0].as_value().unwrap(), &json!({"a": [1, 2]}));
        assert_eq!(decoded[1].as_binary().unwrap().as_ref(), &[9, 8, 7]);
    }

    #[test]
    fn ack_only_replies_once() {
        let (ack, mut rx) = Ack::channel();
        let clone = ack.clone();
        assert!(ack.send("first"));
        assert!(!clone.send("second"));
        let received = rx.try_recv().unwrap();
        assert_eq!(received[0].as_value().unwrap(), &json!("first"));
    }
}
