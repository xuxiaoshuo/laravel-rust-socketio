//! HTTP entry point of the server: handles Engine.IO long-polling requests and WebSocket
//! upgrades, so the server can be mounted on any `axum` router.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{Message, Utf8Bytes, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Request as AxumRequest};
use axum::http::header::{self, HeaderValue};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;

use crate::arg::Handshake;
use crate::engine::now_millis;
use crate::engine::{
    EngineMessage, EngineSession, PollError, for_each_polling_message, parse_ws_binary_owned,
};
use crate::server::{HandshakeHeaders, Server};

/// Build the handshake description from the opening HTTP request.
///
/// The request itself is never retained; only the selected handshake snapshot is stored in
/// an `Arc` shared by the Engine.IO session and its namespace sockets.
pub(crate) fn build_handshake<B>(
    request: &axum::http::Request<B>,
    header_mode: HandshakeHeaders,
) -> Handshake {
    let headers: Vec<(String, String)> = match header_mode {
        HandshakeHeaders::None => Vec::new(),
        HandshakeHeaders::All => {
            let mut headers = Vec::with_capacity(request.headers().len());
            for (name, value) in request.headers() {
                // `HeaderName` is already stored lowercase by the http crate: no per-header
                // allocation/case fold needed.
                headers.push((
                    name.as_str().to_owned(),
                    value.to_str().unwrap_or("").to_owned(),
                ));
            }
            headers
        }
        HandshakeHeaders::Common => {
            let mut headers = Vec::new();
            for (name, value) in request.headers() {
                if header_mode.keeps(name.as_str()) {
                    headers.push((
                        name.as_str().to_owned(),
                        value.to_str().unwrap_or("").to_owned(),
                    ));
                }
            }
            headers
        }
    };
    let query: HashMap<String, String> = request
        .uri()
        .query()
        .map(|query| {
            let mut params =
                HashMap::with_capacity(query.bytes().filter(|byte| *byte == b'&').count() + 1);
            params.extend(form_urlencoded::parse(query.as_bytes()).into_owned());
            params
        })
        .unwrap_or_default();
    let address = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|info| info.0.to_string())
        .or_else(|| {
            request
                .headers()
                .get("x-forwarded-for")
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.split(',').next())
                .map(|value| value.trim().to_owned())
        })
        .unwrap_or_default();
    let secure = request
        .uri()
        .scheme_str()
        .is_some_and(|scheme| scheme == "https" || scheme == "wss")
        || request
            .headers()
            .get("x-forwarded-proto")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.eq_ignore_ascii_case("https"));
    let url = request
        .uri()
        .path_and_query()
        .map(|path| path.as_str().to_owned())
        .unwrap_or_else(|| "/socket.io/".to_owned());
    Handshake {
        headers,
        query,
        // The base auth is the empty JSON object, matching what Socket.IO clients send for
        // an unauthenticated CONNECT; namespace sockets can then reuse this shared handshake
        // `Arc` instead of cloning headers/query per socket.
        auth: json!({}),
        address,
        secure,
        url,
        issued: now_millis(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Transport {
    Polling,
    WebSocket,
    /// Missing or unsupported transport.
    Other,
}

/// The only query parameters the hot path needs (`transport`, `sid`, `EIO`). Parsed
/// directly from the raw query string so other parameters never allocate; a plain `sid`
/// is borrowed from the request URI instead of allocating a `String` per polling request.
struct RequestQuery<'a> {
    transport: Transport,
    sid: Option<Cow<'a, str>>,
    eio4: bool,
}

fn parse_request_query<'a>(query: Option<&'a str>) -> RequestQuery<'a> {
    let mut parsed = RequestQuery {
        transport: Transport::Other,
        sid: None,
        eio4: false,
    };
    let Some(query) = query else {
        return parsed;
    };
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "transport" => {
                parsed.transport = match value.as_ref() {
                    "polling" => Transport::Polling,
                    "websocket" => Transport::WebSocket,
                    _ => Transport::Other,
                };
            }
            "sid" => {
                if !value.is_empty() {
                    parsed.sid = Some(value);
                }
            }
            "EIO" => parsed.eio4 = value == "4",
            _ => {}
        }
    }
    parsed
}

impl Server {
    /// Handle one HTTP request addressed to the Socket.IO endpoint (long-polling `GET` /
    /// `POST`, WebSocket upgrade, or CORS preflight).
    ///
    /// Mount it on any axum route, for example:
    ///
    /// ```ignore
    /// Router::new()
    ///     .route("/socket.io", any(handler))
    ///     .route("/socket.io/{*rest}", any(handler))
    /// ```
    pub async fn handle_http(&self, request: AxumRequest) -> Response {
        let method = request.method().clone();
        if method == Method::OPTIONS {
            return self.preflight_response(&request);
        }
        // Resolve the session while the `sid` borrow of the request URI is live, then let the
        // borrow end before the request is moved into the transport handler. Plain sids stay
        // borrowed from the query string (no String allocation per polling GET/POST).
        let (transport, eio4, existing_session) = {
            let query = parse_request_query(request.uri().query());
            if query.transport == Transport::Other {
                return self.with_cors(engine_error(0, "Transport unknown"));
            }
            let existing_session = match query.sid.as_deref() {
                Some(sid) => match self.inner.engine_sessions.get(sid) {
                    Some(session) => Some(session),
                    None => return self.with_cors(engine_error(1, "Session ID unknown")),
                },
                None => None,
            };
            (query.transport, query.eio4, existing_session)
        };

        if let Some(session) = existing_session {
            if transport == Transport::WebSocket {
                return self.handle_ws(request, Some(session)).await;
            }
            return self.with_cors(self.handle_polling(session, &method, request).await);
        }

        // No sid: this is a handshake.
        if transport == Transport::WebSocket {
            if method != Method::GET {
                return self.with_cors(engine_error(2, "Bad handshake method"));
            }
            if !eio4 {
                return self.with_cors(engine_error(5, "Unsupported protocol version"));
            }
            return self.handle_ws(request, None).await;
        }
        if method != Method::GET {
            return self.with_cors(engine_error(2, "Bad handshake method"));
        }
        if !eio4 {
            return self.with_cors(engine_error(5, "Unsupported protocol version"));
        }
        // Polling handshake: create the session and answer the `open` packet.
        let handshake = build_handshake(&request, self.inner.opts.handshake_headers);
        if let Some(hook) = &self.inner.opts.allow_request
            && let Err(reason) = hook.check(&handshake).await
        {
            return self.with_cors(forbidden_handshake(reason));
        }
        let session = self.inner.create_engine_session(handshake);
        // Equivalent to `encode_payload(&[EnginePacket::Open(data)])` with a single allocation.
        let body = session.open_payload();
        self.with_cors(text_response(StatusCode::OK, body))
    }

    async fn handle_polling(
        &self,
        session: Arc<EngineSession>,
        method: &Method,
        request: AxumRequest,
    ) -> Response {
        if method == Method::GET {
            let compression_enabled =
                cfg!(feature = "http-compression") && self.inner.http_compression;
            let compression = if compression_enabled {
                polling_compression(request.headers())
            } else {
                None
            };
            return match session.poll_payload().await {
                Ok(payload) => {
                    polling_text_response(StatusCode::OK, payload, compression, compression_enabled)
                }
                Err(PollError::Overlap) => {
                    // Two concurrent GET requests for the same session are a protocol error.
                    session.close("transport error");
                    engine_error(3, "Bad request")
                }
                Err(PollError::Closed) => engine_error(1, "Session ID unknown"),
            };
        }
        if method == Method::POST {
            let limit = self.inner.opts.max_payload;
            let body = match axum::body::to_bytes(request.into_body(), limit).await {
                Ok(bytes) => bytes,
                Err(_) => return payload_too_large(limit),
            };
            if body.len() > limit {
                return payload_too_large(limit);
            }
            if !session.begin_post() {
                // A POST is already in flight for this session.
                session.close("transport error");
                return engine_error(3, "Bad request");
            }
            let text = String::from_utf8_lossy(&body);
            let outcome = for_each_polling_message(
                &text,
                limit,
                |message| session.client.on_engine_text(message),
                |packet| self.inner.on_engine_packet(&session, packet),
            );
            session.end_post();
            return match outcome {
                Ok(()) => text_response(StatusCode::OK, "ok"),
                Err(error) => {
                    tracing::warn!(%error, "invalid polling payload");
                    engine_error(3, "Bad request")
                }
            };
        }
        engine_error(2, "Bad handshake method")
    }

    async fn handle_ws(
        &self,
        request: AxumRequest,
        existing: Option<Arc<EngineSession>>,
    ) -> Response {
        // The handshake is only kept for new sessions; upgrading an existing one ignores it.
        let handshake = existing
            .is_none()
            .then(|| build_handshake(&request, self.inner.opts.handshake_headers));
        if let Some(hook) = &self.inner.opts.allow_request
            && let Some(handshake) = &handshake
            && let Err(reason) = hook.check(handshake).await
        {
            return self.with_cors(forbidden_handshake(reason));
        }
        let upgrade = match WebSocketUpgrade::from_request(request, &()).await {
            Ok(upgrade) => upgrade,
            Err(rejection) => return self.with_cors(rejection.into_response()),
        };
        let max_message_size = self.inner.opts.max_payload.max(64 * 1024) + 1024;
        let write_buffer_size = self.inner.ws_write_buffer_size.max(1);
        // Tungstenite requires `max_write_buffer_size > write_buffer_size`; allow a full
        // outbound packet plus headers so any frame accepted by the queue limit can be
        // buffered, while oversized slow-client backlogs still fail and close.
        let max_write_buffer_size = write_buffer_size
            .saturating_add(self.inner.max_outbound_bytes)
            .max(write_buffer_size.saturating_add(1));
        let upgrade = upgrade
            .read_buffer_size(self.inner.ws_read_buffer_size)
            .write_buffer_size(write_buffer_size)
            .max_write_buffer_size(max_write_buffer_size)
            .max_message_size(max_message_size)
            .max_frame_size(max_message_size);
        let server = self.clone();
        let response = upgrade.on_upgrade(move |socket| async move {
            server.run_websocket(socket, existing, handshake).await;
        });
        self.with_cors(response)
    }

    async fn run_websocket(
        &self,
        socket: WebSocket,
        existing: Option<Arc<EngineSession>>,
        handshake: Option<Handshake>,
    ) {
        let (session, conn, writer, is_upgrade) = match existing {
            Some(session) => {
                let Some((conn, writer)) = session.attach_upgrade_ws() else {
                    // The session already has a WebSocket, is already upgrading, or is closed.
                    let mut socket = socket;
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                };
                (session, conn, writer, true)
            }
            None => {
                let session = self
                    .inner
                    .create_engine_session(handshake.unwrap_or_default());
                let (conn, writer) = session.attach_ws();
                (session, conn, writer, false)
            }
        };

        let (mut sink, mut stream) = socket.split();
        if !is_upgrade {
            let open = Message::Text(Utf8Bytes::from(session.open_payload()));
            if sink.send(open).await.is_err() {
                session.on_ws_closed(&conn);
                return;
            }
        }
        let mut writer_handle = tokio::spawn(async move {
            // Reused across batches so the writer does not allocate a fresh Vec per flush.
            // Starts empty instead of pre-reserving 64 frames per connection: at ~40 bytes
            // per `EngineMessage` that reservation alone pinned ~2.5 KiB of idle RSS on every
            // WebSocket, even when the connection never received a burst.
            let mut batch = Vec::new();
            'write: loop {
                // The writer waits for a batch (up to 64 frames drained in one lock) and
                // feeds them to the sink before a single flush.
                let Some(count) = writer.next_batch(&mut batch).await else {
                    break;
                };
                // The Engine.IO close packet ends the WebSocket: flush it, then close the
                // sink so the client observes the close handshake.
                let close_at = batch[..count].iter().position(is_close_message);
                let last = close_at.unwrap_or(count - 1);
                let mut failed = false;
                for (index, message) in batch.drain(..count).enumerate() {
                    if sink.feed(into_ws_message(message)).await.is_err() {
                        failed = true;
                        break;
                    }
                    if index == last {
                        break;
                    }
                }
                if !failed && sink.flush().await.is_err() {
                    failed = true;
                }
                if failed || close_at.is_some() {
                    break 'write;
                }
            }
            let _ = sink.close().await;
        });

        while let Some(frame) = stream.next().await {
            match frame {
                Ok(Message::Text(text)) => match session.on_ws_text(&conn, text.as_str()) {
                    Ok(()) => {}
                    Err(error) => {
                        tracing::warn!(%error, "invalid WebSocket text frame");
                        session.close("transport error");
                        break;
                    }
                },
                Ok(Message::Binary(bytes)) => match parse_ws_binary_owned(bytes) {
                    Ok(packet) => session.on_ws_packet(&conn, packet),
                    Err(error) => {
                        tracing::warn!(%error, "invalid WebSocket binary frame");
                        session.close("transport error");
                        break;
                    }
                },
                Ok(Message::Close(_)) => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }
        session.on_ws_closed(&conn);
        // Let the writer flush the Engine.IO close packet before giving up on it.
        if tokio::time::timeout(Duration::from_millis(200), &mut writer_handle)
            .await
            .is_err()
        {
            writer_handle.abort();
        }
    }

    fn preflight_response(&self, request: &AxumRequest) -> Response {
        let Some(origin) = self.cors_origin_value() else {
            return Response::builder()
                .status(StatusCode::NO_CONTENT)
                .body(Body::empty())
                .expect("static response");
        };
        let mut builder = Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin.clone())
            .header(header::ACCESS_CONTROL_ALLOW_METHODS, "GET,POST,OPTIONS")
            .header(header::ACCESS_CONTROL_MAX_AGE, "86400");
        let requested_headers = request
            .headers()
            .get(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("*");
        builder = builder.header(header::ACCESS_CONTROL_ALLOW_HEADERS, requested_headers);
        if origin.as_bytes() != b"*" {
            builder = builder.header(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        }
        builder
            .body(Body::empty())
            .unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response())
    }

    fn cors_origin_value(&self) -> Option<HeaderValue> {
        self.inner.cors_header.clone()
    }

    fn with_cors(&self, mut response: Response) -> Response {
        if let Some(origin) = self.cors_origin_value() {
            let headers = response.headers_mut();
            let allow_credentials = origin.as_bytes() != b"*";
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
            if allow_credentials {
                headers.insert(
                    header::ACCESS_CONTROL_ALLOW_CREDENTIALS,
                    HeaderValue::from_static("true"),
                );
            }
            append_vary(headers, "Origin");
        }
        response
    }
}

/// Add a token to `Vary` without dropping tokens already present (for example
/// `Accept-Encoding` set by polling response compression).
fn append_vary(headers: &mut HeaderMap, token: &'static str) {
    match headers
        .get(header::VARY)
        .and_then(|value| value.to_str().ok())
    {
        Some(existing)
            if existing
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token)) => {}
        Some(existing) => {
            let merged = format!("{existing}, {token}");
            if let Ok(value) = HeaderValue::from_str(&merged) {
                headers.insert(header::VARY, value);
            }
        }
        None => {
            headers.insert(header::VARY, HeaderValue::from_static(token));
        }
    }
}

/// Whether the message is the Engine.IO close packet (`1`).
fn is_close_message(message: &EngineMessage) -> bool {
    matches!(message, EngineMessage::Text(text) if text.as_str() == "1")
}

/// Convert a queued frame into a WebSocket message; `Utf8Bytes` is already validated at
/// encode time, so no per-recipient UTF-8 pass is needed.
fn into_ws_message(message: EngineMessage) -> Message {
    match message {
        EngineMessage::Text(text) => Message::Text(text),
        EngineMessage::Binary(bytes) => Message::Binary(bytes),
    }
}

fn text_response(status: StatusCode, body: impl Into<Body>) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=UTF-8")
        .body(body.into())
        .unwrap_or_else(|_| status.into_response())
}

/// Content coding chosen for a long-polling response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(feature = "http-compression"), allow(dead_code))]
enum PollingCompression {
    Gzip,
    Deflate,
}

/// Responses smaller than this stay uncompressed: the gzip/zlib framing and altered
/// `Content-Length` cost more bytes and CPU than they save on tiny poll frames.
#[cfg(feature = "http-compression")]
const POLLING_COMPRESSION_MIN_BYTES: usize = 1024;

/// Negotiate gzip or deflate from `Accept-Encoding` (q-values and `*` respected).
#[cfg(feature = "http-compression")]
fn polling_compression(headers: &HeaderMap) -> Option<PollingCompression> {
    let header = headers.get(header::ACCEPT_ENCODING)?.to_str().ok()?;
    if encoding_quality(header, "gzip") > 0.0 {
        return Some(PollingCompression::Gzip);
    }
    if encoding_quality(header, "deflate") > 0.0 {
        return Some(PollingCompression::Deflate);
    }
    None
}

#[cfg(not(feature = "http-compression"))]
fn polling_compression(_headers: &HeaderMap) -> Option<PollingCompression> {
    None
}

/// Quality value for `target` in an `Accept-Encoding` header, preferring an explicit token
/// over `*`. Missing or malformed q-values default to 1.0.
#[cfg(feature = "http-compression")]
fn encoding_quality(header: &str, target: &str) -> f32 {
    let mut wildcard = None;
    for item in header.split(',') {
        let mut parts = item.split(';');
        let Some(name) = parts.next().map(str::trim) else {
            continue;
        };
        if name.is_empty() {
            continue;
        }
        let mut quality = 1.0f32;
        for parameter in parts {
            if let Some((key, value)) = parameter.trim().split_once('=')
                && key.trim().eq_ignore_ascii_case("q")
            {
                quality = value.trim().parse::<f32>().unwrap_or(1.0).clamp(0.0, 1.0);
            }
        }
        let explicit = name.eq_ignore_ascii_case(target)
            || (target.eq_ignore_ascii_case("gzip") && name.eq_ignore_ascii_case("x-gzip"));
        if explicit {
            return quality;
        }
        if name == "*" {
            wildcard = Some(quality);
        }
    }
    wildcard.unwrap_or(0.0)
}

#[cfg(feature = "http-compression")]
fn write_poll_payload<W: std::io::Write>(
    writer: &mut W,
    payload: &crate::engine::PollPayload,
) -> std::io::Result<()> {
    use crate::engine::PollPayload;
    match payload {
        PollPayload::Inline(text) => writer.write_all(text.as_bytes()),
        PollPayload::Single(bytes) => writer.write_all(bytes),
        PollPayload::Chunks(chunks) => {
            for chunk in chunks {
                writer.write_all(chunk)?;
            }
            Ok(())
        }
    }
}

#[cfg(feature = "http-compression")]
fn compress_poll_payload(
    payload: &crate::engine::PollPayload,
    kind: PollingCompression,
) -> Option<Vec<u8>> {
    use flate2::Compression;
    use flate2::write::{GzEncoder, ZlibEncoder};
    // Level 1 is plenty for JSON-heavy polling frames and keeps compression latency low.
    let level = Compression::fast();
    let compressed = match kind {
        PollingCompression::Gzip => {
            let mut encoder = GzEncoder::new(Vec::new(), level);
            write_poll_payload(&mut encoder, payload).ok()?;
            encoder.finish().ok()?
        }
        PollingCompression::Deflate => {
            let mut encoder = ZlibEncoder::new(Vec::new(), level);
            write_poll_payload(&mut encoder, payload).ok()?;
            encoder.finish().ok()?
        }
    };
    (compressed.len() < payload.content_length()).then_some(compressed)
}

/// Build the long-polling `GET` response directly from shared/chunked payload bytes,
/// optionally compressing large bodies with gzip/deflate when the `http-compression`
/// feature is enabled.
fn polling_text_response(
    status: StatusCode,
    payload: crate::engine::PollPayload,
    compression: Option<PollingCompression>,
    compression_enabled: bool,
) -> Response {
    #[cfg(not(feature = "http-compression"))]
    let _ = compression;
    use crate::engine::PollPayload;
    let content_length = payload.content_length();
    #[cfg(feature = "http-compression")]
    if let Some(kind) = compression
        && content_length >= POLLING_COMPRESSION_MIN_BYTES
        && let Some(compressed) = compress_poll_payload(&payload, kind)
    {
        let compressed_length = compressed.len();
        let mut response = text_response(status, Body::from(bytes::Bytes::from(compressed)));
        let headers = response.headers_mut();
        if let Ok(value) = HeaderValue::from_str(&compressed_length.to_string()) {
            headers.insert(header::CONTENT_LENGTH, value);
        }
        headers.insert(
            header::CONTENT_ENCODING,
            HeaderValue::from_static(match kind {
                PollingCompression::Gzip => "gzip",
                PollingCompression::Deflate => "deflate",
            }),
        );
        headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
        return response;
    }
    let body = match payload {
        PollPayload::Inline(text) => Body::from(text),
        PollPayload::Single(bytes) => Body::from(bytes),
        PollPayload::Chunks(chunks) => {
            let stream = futures_util::stream::iter(
                chunks.into_iter().map(Ok::<bytes::Bytes, std::io::Error>),
            );
            Body::from_stream(stream)
        }
    };
    let mut response = text_response(status, body);
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&content_length.to_string()) {
        headers.insert(header::CONTENT_LENGTH, value);
    }
    if compression_enabled && cfg!(feature = "http-compression") {
        headers.insert(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    }
    response
}

/// Pre-built bodies for the fixed Engine.IO error codes; avoids building a `serde_json::Value`
/// map and formatting on every bad request.
fn static_engine_error_body(code: u16) -> Option<&'static str> {
    match code {
        0 => Some(r#"{"code":0,"message":"Transport unknown"}"#),
        1 => Some(r#"{"code":1,"message":"Session ID unknown"}"#),
        2 => Some(r#"{"code":2,"message":"Bad handshake method"}"#),
        3 => Some(r#"{"code":3,"message":"Bad request"}"#),
        5 => Some(r#"{"code":5,"message":"Unsupported protocol version"}"#),
        _ => None,
    }
}

fn engine_error(code: u16, message: &str) -> Response {
    let body: Body = match static_engine_error_body(code) {
        Some(body) => Body::from(body),
        None => Body::from(json!({ "code": code, "message": message }).to_string()),
    };
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .unwrap_or_else(|_| StatusCode::BAD_REQUEST.into_response())
}

fn payload_too_large(limit: usize) -> Response {
    let body = json!({
        "code": 3,
        "message": format!("Payload too large (maxPayload={limit} bytes)"),
    })
    .to_string();
    Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::PAYLOAD_TOO_LARGE.into_response())
}

/// Engine.IO `FORBIDDEN` handshake rejection (code 4), used by the `allow_request` hook.
fn forbidden_handshake(reason: String) -> Response {
    let message = if reason.is_empty() {
        "Forbidden".to_owned()
    } else {
        reason
    };
    let body = json!({ "code": 4, "message": message }).to_string();
    Response::builder()
        .status(StatusCode::FORBIDDEN)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
        .unwrap_or_else(|_| StatusCode::FORBIDDEN.into_response())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_query_borrows_plain_sid_and_decodes_escaped_sid() {
        let parsed = parse_request_query(Some("EIO=4&transport=polling&sid=plainSid"));
        assert_eq!(parsed.transport, Transport::Polling);
        assert!(parsed.eio4);
        assert!(matches!(parsed.sid, Some(Cow::Borrowed("plainSid"))));

        let parsed = parse_request_query(Some("EIO=4&transport=websocket&sid=a%2Fb"));
        assert_eq!(parsed.transport, Transport::WebSocket);
        assert_eq!(parsed.sid.as_deref(), Some("a/b"));
        assert!(matches!(parsed.sid, Some(Cow::Owned(_))));

        let parsed = parse_request_query(Some("transport=polling&sid="));
        assert_eq!(parsed.sid, None);
        assert!(!parsed.eio4);
    }

    #[test]
    fn handshake_header_policy_filters_unused_headers() {
        let request = axum::http::Request::builder()
            .uri("https://example.test/socket.io/?EIO=4&transport=polling&token=abc")
            .header("host", "example.test")
            .header("user-agent", "unit-test")
            .header("sec-websocket-key", "secret-handshake-key")
            .header("x-forwarded-for", "203.0.113.7, 10.0.0.1")
            .header("x-forwarded-proto", "https")
            .body(())
            .unwrap();

        let all = build_handshake(&request, HandshakeHeaders::All);
        assert_eq!(
            all.header("sec-websocket-key"),
            Some("secret-handshake-key")
        );
        assert_eq!(all.query("token"), Some("abc"));
        assert_eq!(all.address, "203.0.113.7");
        assert!(all.secure);

        let common = build_handshake(&request, HandshakeHeaders::Common);
        assert_eq!(common.header("host"), Some("example.test"));
        assert_eq!(common.header("user-agent"), Some("unit-test"));
        assert_eq!(
            common.header("x-forwarded-for"),
            Some("203.0.113.7, 10.0.0.1")
        );
        assert_eq!(common.header("sec-websocket-key"), None);
        // Address/url/query extraction still works from the request itself.
        assert_eq!(common.address, "203.0.113.7");
        assert_eq!(common.query("token"), Some("abc"));

        let none = build_handshake(&request, HandshakeHeaders::None);
        assert!(none.headers.is_empty());
        assert_eq!(none.header("host"), None);
        assert_eq!(none.url, "/socket.io/?EIO=4&transport=polling&token=abc");

        assert_eq!(
            HandshakeHeaders::parse(" Common "),
            Some(HandshakeHeaders::Common)
        );
        assert_eq!(
            HandshakeHeaders::parse("NONE"),
            Some(HandshakeHeaders::None)
        );
        assert_eq!(HandshakeHeaders::parse("bogus"), None);
    }

    fn polling_request(uri: &str) -> AxumRequest {
        axum::http::Request::builder()
            .method(Method::GET)
            .uri(uri)
            .header("host", "example.test")
            .body(Body::empty())
            .unwrap()
    }

    #[tokio::test]
    async fn allow_request_rejects_polling_and_websocket_handshakes_without_allocating_sessions() {
        let server = Server::builder()
            .allow_request(|handshake: &Handshake| {
                let token = handshake.query("token").map(str::to_owned);
                async move {
                    tokio::task::yield_now().await;
                    match token.as_deref() {
                        Some("secret") => Ok(()),
                        Some("banned") => Err("banned by policy"),
                        _ => Err(""),
                    }
                }
            })
            .build()
            .await;

        // Rejected polling handshake: HTTP 403 JSON code 4 and no Engine.IO session created.
        let response = server
            .handle_http(polling_request(
                "/socket.io/?EIO=4&transport=polling&token=banned",
            ))
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let cors = response
            .headers()
            .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
            .cloned();
        assert!(cors.is_some());
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json, json!({"code": 4, "message": "banned by policy"}));
        assert_eq!(server.engine_session_count(), 0);

        // Empty reason falls back to "Forbidden".
        let response = server
            .handle_http(polling_request("/socket.io/?EIO=4&transport=polling"))
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json, json!({"code": 4, "message": "Forbidden"}));
        assert_eq!(server.engine_session_count(), 0);

        // Rejected WebSocket opening handshake (before the protocol upgrade happens).
        let ws_request = axum::http::Request::builder()
            .method(Method::GET)
            .uri("/socket.io/?EIO=4&transport=websocket&token=bad")
            .header("host", "example.test")
            .header("connection", "Upgrade")
            .header("upgrade", "websocket")
            .header("sec-websocket-version", "13")
            .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
            .body(Body::empty())
            .unwrap();
        let response = server.handle_http(ws_request).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(server.engine_session_count(), 0);

        // Admitted polling handshake creates the session and returns the `open` packet.
        let request = polling_request("/socket.io/?EIO=4&transport=polling&token=secret");
        let response = server.handle_http(request).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.starts_with("0{"));
        let open: serde_json::Value = serde_json::from_str(&text[1..]).unwrap();
        let sid = open["sid"].as_str().expect("open packet sid").to_owned();
        assert_eq!(server.engine_session_count(), 1);

        // A rejected new handshake never evicts existing sessions, and follow-up requests that
        // carry a valid sid bypass the admission hook.
        let response = server
            .handle_http(polling_request(
                "/socket.io/?EIO=4&transport=polling&token=bad",
            ))
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(server.engine_session_count(), 1);
        let post = axum::http::Request::builder()
            .method(Method::POST)
            .uri(format!(
                "/socket.io/?EIO=4&transport=polling&sid={sid}&token=bad"
            ))
            .header("host", "example.test")
            .body(Body::from("2[\"ping\"]"))
            .unwrap();
        let response = server.handle_http(post).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(server.engine_session_count(), 1);
        server.close().await;
    }
    #[tokio::test]
    async fn chunked_polling_response_sets_exact_content_length() {
        use crate::engine::PollPayload;
        let first = bytes::Bytes::from_static(b"42[\"a\",1]\x1e");
        let second = bytes::Bytes::from_static(b"2\x1e1");
        let expected_len = first.len() + second.len();
        let response = polling_text_response(
            StatusCode::OK,
            PollPayload::Chunks(vec![first, second]),
            None,
            false,
        );
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok()),
            Some(expected_len.to_string().as_str())
        );
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(body.len(), expected_len);
        assert_eq!(body.as_ref(), b"42[\"a\",1]\x1e2\x1e1");
    }

    #[cfg(feature = "http-compression")]
    #[test]
    fn accept_encoding_quality_handles_qvalues_wildcard_and_x_gzip() {
        assert_eq!(encoding_quality("gzip, deflate, br", "gzip"), 1.0);
        assert_eq!(encoding_quality("gzip;q=0, deflate;q=0.5", "gzip"), 0.0);
        assert_eq!(encoding_quality("gzip;q=0, deflate;q=0.5", "deflate"), 0.5);
        assert_eq!(encoding_quality("*;q=0.2", "deflate"), 0.2);
        assert_eq!(encoding_quality("x-gzip", "gzip"), 1.0);
        assert_eq!(encoding_quality("identity", "gzip"), 0.0);
    }

    #[cfg(feature = "http-compression")]
    #[tokio::test]
    async fn large_polling_payload_negotiates_gzip_and_roundtrips() {
        use crate::engine::PollPayload;
        use flate2::read::GzDecoder;
        use std::io::Read;

        let text = format!("42[\"event\",\"{}\"]\x1e", "hello".repeat(400));
        let expected = text.clone().into_bytes();
        let response = polling_text_response(
            StatusCode::OK,
            PollPayload::Inline(text),
            Some(PollingCompression::Gzip),
            true,
        );
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_ENCODING)
                .and_then(|value| value.to_str().ok()),
            Some("gzip")
        );
        assert!(
            response
                .headers()
                .get(header::VARY)
                .and_then(|value| value.to_str().ok())
                .is_some_and(|value| value.contains("Accept-Encoding"))
        );
        let declared_len: usize = response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.parse().ok())
            .expect("compressed content-length");
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        assert_eq!(declared_len, body.len());
        assert!(body.len() < expected.len());
        let mut decoder = GzDecoder::new(body.as_ref());
        let mut decoded = Vec::new();
        decoder.read_to_end(&mut decoded).unwrap();
        assert_eq!(decoded, expected);
    }

    #[tokio::test]
    async fn small_polling_payload_stays_identity_even_when_compression_is_offered() {
        use crate::engine::PollPayload;
        let response = polling_text_response(
            StatusCode::OK,
            PollPayload::Inline("42[\"a\"]\x1e".to_owned()),
            None,
            true,
        );
        assert!(response.headers().get(header::CONTENT_ENCODING).is_none());
        let body = axum::body::to_bytes(response.into_body(), 1024)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"42[\"a\"]\x1e");
    }
}
