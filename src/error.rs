//! Error type shared by the protocol, engine, server and adapter layers.

use std::fmt;

use crate::arg::Arg;

/// Errors returned by `laravel-socketio`.
#[derive(Debug, Clone)]
pub enum Error {
    /// The peer sent a malformed Engine.IO or Socket.IO packet.
    Protocol(String),
    /// A polling payload exceeded `max_payload`.
    PayloadTooLarge,
    /// The Engine.IO session id is unknown or already closed.
    UnknownSession,
    /// The transport request was invalid (bad method, overlapping poll, ...).
    Transport(String),
    /// The cluster adapter failed.
    Adapter(String),
    /// The configuration is invalid.
    Config(String),
    /// The server is shutting down.
    Closed,
    /// One or more clients did not acknowledge an event in time.
    AckTimeout {
        /// Responses that did arrive before the timeout.
        responses: Vec<Vec<Arg>>,
        /// Socket ids that timed out.
        timed_out: Vec<String>,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Protocol(message) => write!(f, "protocol error: {message}"),
            Error::PayloadTooLarge => write!(f, "payload too large"),
            Error::UnknownSession => write!(f, "unknown session"),
            Error::Transport(message) => write!(f, "transport error: {message}"),
            Error::Adapter(message) => write!(f, "adapter error: {message}"),
            Error::Config(message) => write!(f, "configuration error: {message}"),
            Error::Closed => write!(f, "server is closed"),
            Error::AckTimeout { timed_out, .. } => {
                write!(f, "acknowledgement timeout ({} socket(s))", timed_out.len())
            }
        }
    }
}

impl std::error::Error for Error {}

impl From<serde_json::Error> for Error {
    fn from(error: serde_json::Error) -> Self {
        Error::Protocol(error.to_string())
    }
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Error::Transport(error.to_string())
    }
}
