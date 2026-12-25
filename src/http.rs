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
            return match session.poll_payload().await {
                Ok(payload) => {
                    // Small poll frames skip parsing `Accept-Encoding` entirely: they are
                    // never compressed even when the client offers gzip/deflate.
                    let compression = if compression_enabled
                        && should_negotiate_compression(payload.content_length())
                    {
                        polling_compression(request.headers())
                    } else {
                        None
                    };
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
    let present = headers.get_all(header::VARY).iter().any(|value| {
        value.to_str().ok().is_some_and(|existing| {
            existing
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    });
    if !present {
        // Multiple `Vary` field lines are valid HTTP and equivalent to a comma-joined list;
        // appending a static token avoids formatting and re-parsing a header value.
        headers.append(header::VARY, HeaderValue::from_static(token));
    }
}

/// Render a `Content-Length` header value from a stack buffer, avoiding a heap `String`
/// allocation from `usize::to_string()` on every response.
fn content_length_value(length: usize) -> HeaderValue {
    let mut digits = [0u8; 20];
    let mut index = digits.len();
    let mut value = length;
    loop {
        index -= 1;
        digits[index] = b'0' + (value % 10) as u8;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    // ASCII digits are always a valid header value byte sequence.
    HeaderValue::from_bytes(&digits[index..]).expect("decimal digits are a valid header value")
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

/// Whether a polling response of `length` bytes is large enough to negotiate compression.
fn should_negotiate_compression(length: usize) -> bool {
    #[cfg(feature = "http-compression")]
    {
        length >= POLLING_COMPRESSION_MIN_BYTES
    }
    #[cfg(not(feature = "http-compression"))]
    {
        let _ = length;
        false
    }
}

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

/// Reusable per-thread zlib state for polling response compression. Reusing the
/// `flate2::Compress` streams (level 1, raw deflate for gzip + zlib for deflate) and the
/// output buffer avoids allocating a fresh compressor state and growing a new output Vec
/// on every compressed poll response.
#[cfg(feature = "http-compression")]
struct PollCompressScratch {
    gzip: flate2::Compress,
    deflate: flate2::Compress,
    out: Vec<u8>,
}

#[cfg(feature = "http-compression")]
thread_local! {
    static POLL_COMPRESS_SCRATCH: std::cell::RefCell<Option<PollCompressScratch>> =
        const { std::cell::RefCell::new(None) };
}

/// Feed `input` through `compressor` into `output`, looping until every input byte has been
/// consumed (and, when `finish` is true, until the stream reaches `StreamEnd`). The output
/// vector is reserved up front because `compress_vec` writes only into spare capacity.
#[cfg(feature = "http-compression")]
fn compress_into(
    compressor: &mut flate2::Compress,
    mut input: &[u8],
    output: &mut Vec<u8>,
    finish: bool,
) -> Option<()> {
    use flate2::{FlushCompress, Status};
    loop {
        output.reserve(
            input
                .len()
                .saturating_add(input.len() / 8)
                .saturating_add(128),
        );
        let before_in = compressor.total_in();
        let before_out = compressor.total_out();
        let flush = if finish && input.is_empty() {
            FlushCompress::Finish
        } else {
            FlushCompress::None
        };
        let status = compressor.compress_vec(input, output, flush).ok()?;
        let consumed = (compressor.total_in() - before_in) as usize;
        input = &input[consumed..];
        if input.is_empty() && (!finish || status == Status::StreamEnd) {
            return Some(());
        }
        if consumed == 0 && compressor.total_out() == before_out {
            // Reserved space should always make progress; bail out instead of spinning.
            return None;
        }
    }
}

#[cfg(feature = "http-compression")]
fn for_each_poll_chunk(
    payload: &crate::engine::PollPayload,
    mut consume: impl FnMut(&[u8]) -> Option<()>,
) -> Option<()> {
    use crate::engine::PollPayload;
    match payload {
        PollPayload::Inline(text) => consume(text.as_bytes()),
        PollPayload::Single(bytes) => consume(bytes),
        PollPayload::Chunks(chunks) => {
            for chunk in chunks {
                consume(chunk)?;
            }
            Some(())
        }
    }
}

#[cfg(feature = "http-compression")]
fn compress_poll_payload_with(
    scratch: &mut PollCompressScratch,
    payload: &crate::engine::PollPayload,
    kind: PollingCompression,
) -> Option<Vec<u8>> {
    use flate2::Crc;
    scratch.out.clear();
    let payload_len = payload.content_length();
    let result = (|| -> Option<()> {
        match kind {
            PollingCompression::Gzip => {
                scratch.gzip.reset();
                // Standard gzip header: magic, deflate method, no flags/mtime, OS unknown.
                scratch
                    .out
                    .extend_from_slice(&[0x1f, 0x8b, 0x08, 0, 0, 0, 0, 0, 0, 0xff]);
                let mut crc = Crc::new();
                for_each_poll_chunk(payload, |chunk| {
                    crc.update(chunk);
                    compress_into(&mut scratch.gzip, chunk, &mut scratch.out, false)
                })?;
                compress_into(&mut scratch.gzip, &[], &mut scratch.out, true)?;
                scratch.out.extend_from_slice(&crc.sum().to_le_bytes());
                scratch
                    .out
                    .extend_from_slice(&(payload_len as u32).to_le_bytes());
                Some(())
            }
            PollingCompression::Deflate => {
                scratch.deflate.reset();
                for_each_poll_chunk(payload, |chunk| {
                    compress_into(&mut scratch.deflate, chunk, &mut scratch.out, false)
                })?;
                compress_into(&mut scratch.deflate, &[], &mut scratch.out, true)?;
                Some(())
            }
        }
    })();
    if result.is_none() {
        scratch.out.clear();
        return None;
    }
    let compressed_len = scratch.out.len();
    if compressed_len >= payload_len {
        scratch.out.clear();
        return None;
    }
    let compressed = scratch.out[..compressed_len].to_vec();
    scratch.out.clear();
    Some(compressed)
}

#[cfg(feature = "http-compression")]
fn compress_poll_payload(
    payload: &crate::engine::PollPayload,
    kind: PollingCompression,
) -> Option<Vec<u8>> {
    POLL_COMPRESS_SCRATCH.with(|cell| {
        let mut slot = cell.try_borrow_mut().ok()?;
        let scratch = slot.get_or_insert_with(|| PollCompressScratch {
            // Level 1 is plenty for JSON-heavy polling frames and keeps compression latency low.
            gzip: flate2::Compress::new(flate2::Compression::fast(), false),
            deflate: flate2::Compress::new(flate2::Compression::fast(), true),
            out: Vec::new(),
        });
        compress_poll_payload_with(scratch, payload, kind)
    })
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
        headers.insert(
            header::CONTENT_LENGTH,
            content_length_value(compressed_length),
        );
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
    headers.insert(header::CONTENT_LENGTH, content_length_value(content_length));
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

    #[cfg(feature = "http-compression")]
    #[test]
    fn deflate_roundtrips_and_reuses_thread_local_scratch() {
        use crate::engine::PollPayload;
        use flate2::read::ZlibDecoder;
        use std::io::Read;

        for (round, repeat) in [("first", 300usize), ("second", 700usize)] {
            let text = format!(
                "42[\"event\",\"{}\"]\x1e",
                format!("{round}-").repeat(repeat)
            );
            let expected = text.clone().into_bytes();
            let compressed =
                compress_poll_payload(&PollPayload::Inline(text), PollingCompression::Deflate)
                    .expect("compressible payload");
            let mut decoder = ZlibDecoder::new(compressed.as_slice());
            let mut decoded = Vec::new();
            decoder.read_to_end(&mut decoded).unwrap();
            assert_eq!(decoded, expected);
        }
    }

    #[cfg(feature = "http-compression")]
    #[tokio::test]
    async fn chunked_polling_payload_compresses_with_gzip_and_deflate() {
        use crate::engine::PollPayload;
        use bytes::Bytes;
        use flate2::read::{GzDecoder, ZlibDecoder};
        use std::io::Read;

        let chunks = vec![
            Bytes::from(format!("42[\"chunk\",\"{}\"]\x1e", "aaaa".repeat(200))),
            Bytes::from(format!("42[\"chunk\",\"{}\"]\x1e", "bbbb".repeat(200))),
        ];
        let expected: Vec<u8> = chunks
            .iter()
            .flat_map(|chunk| chunk.iter().copied())
            .collect();
        for (kind, encoding) in [
            (PollingCompression::Gzip, "gzip"),
            (PollingCompression::Deflate, "deflate"),
        ] {
            let response = polling_text_response(
                StatusCode::OK,
                PollPayload::Chunks(chunks.clone()),
                Some(kind),
                true,
            );
            assert_eq!(
                response
                    .headers()
                    .get(header::CONTENT_ENCODING)
                    .and_then(|value| value.to_str().ok()),
                Some(encoding)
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
            let mut decoded = Vec::new();
            match kind {
                PollingCompression::Gzip => GzDecoder::new(body.as_ref())
                    .read_to_end(&mut decoded)
                    .unwrap(),
                PollingCompression::Deflate => ZlibDecoder::new(body.as_ref())
                    .read_to_end(&mut decoded)
                    .unwrap(),
            };
            assert_eq!(decoded, expected);
        }
    }

    #[test]
    fn content_length_value_formats_boundaries() {
        for length in [0usize, 1, 9, 10, 99, 1024, usize::MAX] {
            assert_eq!(
                content_length_value(length).to_str().ok(),
                Some(length.to_string().as_str())
            );
        }
    }

    #[test]
    fn append_vary_keeps_existing_tokens_without_duplicates() {
        let mut headers = HeaderMap::new();
        append_vary(&mut headers, "Origin");
        assert_eq!(
            headers
                .get(header::VARY)
                .and_then(|value| value.to_str().ok()),
            Some("Origin")
        );
        append_vary(&mut headers, "Accept-Encoding");
        headers.append(header::VARY, HeaderValue::from_static("X-Custom"));
        append_vary(&mut headers, "Accept-Encoding");
        let combined: Vec<&str> = headers
            .get_all(header::VARY)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .collect();
        assert_eq!(combined, vec!["Origin", "Accept-Encoding", "X-Custom"]);
    }

    fn request_with(
        method: Method,
        uri: &str,
        headers: &[(&str, &str)],
        body: &str,
    ) -> AxumRequest {
        let mut builder = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("host", "example.test");
        for (name, value) in headers {
            builder = builder.header(*name, *value);
        }
        builder.body(Body::from(body.to_owned())).unwrap()
    }

    fn header_str(headers: &HeaderMap, name: header::HeaderName) -> Option<String> {
        headers
            .get(name)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
    }

    async fn read_json(response: Response) -> (StatusCode, HeaderMap, serde_json::Value) {
        let status = response.status();
        let headers = response.headers().clone();
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let json = serde_json::from_slice(&body).unwrap_or_else(|_| {
            panic!(
                "expected JSON body, got {:?}",
                String::from_utf8_lossy(&body)
            )
        });
        (status, headers, json)
    }

    async fn polling_handshake(server: &Server, headers: &[(&str, &str)]) -> String {
        let response = server
            .handle_http(request_with(
                Method::GET,
                "/socket.io/?EIO=4&transport=polling",
                headers,
                "",
            ))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        let open: serde_json::Value =
            serde_json::from_str(text.strip_prefix('0').expect("open packet")).unwrap();
        open["sid"].as_str().expect("session id").to_owned()
    }

    #[tokio::test]
    async fn http_routing_rejects_bad_transport_sid_method_and_protocol_version() {
        let server = Server::builder().max_payload(16).build().await;

        // Missing or unknown transport: code 0, no session created.
        for uri in [
            "/socket.io/?EIO=4",
            "/socket.io/?EIO=4&transport=unknown",
            "/socket.io/?EIO=4&transport=POLLING",
        ] {
            let (status, headers, body) = read_json(
                server
                    .handle_http(request_with(Method::GET, uri, &[], ""))
                    .await,
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(
                header_str(&headers, header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
                Some("*")
            );
            assert_eq!(body, json!({"code": 0, "message": "Transport unknown"}));
        }
        assert_eq!(server.engine_session_count(), 0);

        // Handshake without a sid must be a GET with EIO=4.
        let (status, _, body) = read_json(
            server
                .handle_http(request_with(
                    Method::POST,
                    "/socket.io/?EIO=4&transport=polling",
                    &[],
                    "4hello",
                ))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"code": 2, "message": "Bad handshake method"}));

        for uri in [
            "/socket.io/?EIO=3&transport=polling",
            "/socket.io/?transport=polling",
        ] {
            let (status, _, body) = read_json(
                server
                    .handle_http(request_with(Method::GET, uri, &[], ""))
                    .await,
            )
            .await;
            assert_eq!(status, StatusCode::BAD_REQUEST);
            assert_eq!(
                body,
                json!({"code": 5, "message": "Unsupported protocol version"})
            );
        }
        assert_eq!(server.engine_session_count(), 0);

        // A sid that does not exist never falls through to a fresh handshake.
        let (status, _, body) = read_json(
            server
                .handle_http(request_with(
                    Method::GET,
                    "/socket.io/?EIO=4&transport=polling&sid=missing-sid",
                    &[],
                    "",
                ))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"code": 1, "message": "Session ID unknown"}));
        assert_eq!(server.engine_session_count(), 0);

        // Create a real session, then verify unsupported methods on an existing sid.
        let response = server
            .handle_http(request_with(
                Method::GET,
                "/socket.io/?EIO=4&transport=polling",
                &[],
                "",
            ))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let text = String::from_utf8(body.to_vec()).unwrap();
        let sid = serde_json::from_str::<serde_json::Value>(&text[1..]).unwrap()["sid"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(server.engine_session_count(), 1);

        let (status, _, body) = read_json(
            server
                .handle_http(request_with(
                    Method::PUT,
                    &format!("/socket.io/?EIO=4&transport=polling&sid={sid}"),
                    &[],
                    "",
                ))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"code": 2, "message": "Bad handshake method"}));

        // Once the session is closed, polling requests with its sid report unknown session.
        let session = server.inner.engine_sessions.get(&sid).unwrap().clone();
        session.close("transport close");
        let (status, _, body) = read_json(
            server
                .handle_http(request_with(
                    Method::GET,
                    &format!("/socket.io/?EIO=4&transport=polling&sid={sid}"),
                    &[],
                    "",
                ))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"code": 1, "message": "Session ID unknown"}));
        assert_eq!(server.engine_session_count(), 0);
        server.close().await;
    }

    #[tokio::test]
    async fn cors_preflight_and_responses_handle_wildcard_explicit_and_disabled_origins() {
        // Default wildcard: no credentials, preflight echoes requested headers.
        let wildcard = Server::builder().build().await;
        let preflight = wildcard
            .handle_http(request_with(
                Method::OPTIONS,
                "/socket.io/?EIO=4&transport=polling",
                &[
                    ("origin", "https://app.example"),
                    ("access-control-request-headers", "X-Custom, Authorization"),
                ],
                "",
            ))
            .await;
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
            Some("*")
        );
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_ALLOW_METHODS).as_deref(),
            Some("GET,POST,OPTIONS")
        );
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_MAX_AGE).as_deref(),
            Some("86400")
        );
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_ALLOW_HEADERS).as_deref(),
            Some("X-Custom, Authorization")
        );
        assert!(
            preflight
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_CREDENTIALS)
                .is_none()
        );
        assert_eq!(wildcard.engine_session_count(), 0);
        wildcard.close().await;

        // Explicit origin: credentials are enabled and normal responses carry Vary: Origin.
        let explicit = Server::builder()
            .cors_origin(Some("https://app.example".to_owned()))
            .build()
            .await;
        let preflight = explicit
            .handle_http(request_with(
                Method::OPTIONS,
                "/socket.io/?EIO=4&transport=polling",
                &[("origin", "https://other.example")],
                "",
            ))
            .await;
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
            Some("https://app.example")
        );
        assert_eq!(
            header_str(
                preflight.headers(),
                header::ACCESS_CONTROL_ALLOW_CREDENTIALS
            )
            .as_deref(),
            Some("true")
        );
        assert_eq!(
            header_str(preflight.headers(), header::ACCESS_CONTROL_ALLOW_HEADERS).as_deref(),
            Some("*")
        );
        let normal = explicit
            .handle_http(request_with(
                Method::GET,
                "/socket.io/?EIO=4&transport=polling",
                &[("origin", "https://other.example")],
                "",
            ))
            .await;
        assert_eq!(normal.status(), StatusCode::OK);
        assert_eq!(
            header_str(normal.headers(), header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
            Some("https://app.example")
        );
        assert_eq!(
            header_str(normal.headers(), header::ACCESS_CONTROL_ALLOW_CREDENTIALS).as_deref(),
            Some("true")
        );
        assert!(
            normal
                .headers()
                .get_all(header::VARY)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .any(|value| value.eq_ignore_ascii_case("Origin"))
        );
        // Error responses also carry CORS headers.
        let (_, headers, _) = read_json(
            explicit
                .handle_http(request_with(
                    Method::GET,
                    "/socket.io/?EIO=4&transport=bogus",
                    &[("origin", "https://other.example")],
                    "",
                ))
                .await,
        )
        .await;
        assert_eq!(
            header_str(&headers, header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
            Some("https://app.example")
        );
        assert!(
            headers
                .get_all(header::VARY)
                .iter()
                .filter_map(|value| value.to_str().ok())
                .any(|value| value.eq_ignore_ascii_case("Origin"))
        );
        explicit.close().await;

        // Disabled CORS: preflight is still 204 but no CORS headers are emitted anywhere.
        let disabled = Server::builder().cors_origin(None::<String>).build().await;
        let preflight = disabled
            .handle_http(request_with(
                Method::OPTIONS,
                "/socket.io/?EIO=4&transport=polling",
                &[("origin", "https://app.example")],
                "",
            ))
            .await;
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert!(
            preflight
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        let normal = disabled
            .handle_http(request_with(
                Method::GET,
                "/socket.io/?EIO=4&transport=polling",
                &[("origin", "https://app.example")],
                "",
            ))
            .await;
        assert_eq!(normal.status(), StatusCode::OK);
        assert!(
            normal
                .headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .is_none()
        );
        assert!(normal.headers().get(header::VARY).is_none());
        disabled.close().await;
    }

    #[tokio::test]
    async fn polling_post_enforces_payload_limit_and_rejects_malformed_payloads() {
        let server = Server::builder().max_payload(8).build().await;
        let sid = polling_handshake(&server, &[]).await;
        let uri = format!("/socket.io/?EIO=4&transport=polling&sid={sid}");

        // Exactly at the limit is accepted (Engine.IO NOOP works for both parsers).
        let response = server
            .handle_http(request_with(Method::POST, &uri, &[], "66666666"))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), 64)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"ok");

        // One byte over the limit: 413 with code 3 and the limit in the message.
        let (status, headers, body) = read_json(
            server
                .handle_http(request_with(Method::POST, &uri, &[], "666666667"))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            header_str(&headers, header::CONTENT_TYPE).as_deref(),
            Some("application/json")
        );
        assert_eq!(
            body,
            json!({"code": 3, "message": "Payload too large (maxPayload=8 bytes)"})
        );

        // A much larger body streaming past the axum limit returns the same 413 response.
        let (status, _, body) = read_json(
            server
                .handle_http(request_with(Method::POST, &uri, &[], &"a".repeat(128)))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            body,
            json!({"code": 3, "message": "Payload too large (maxPayload=8 bytes)"})
        );

        // Malformed payload within the limit returns 400 code 3 but keeps the session usable.
        let (status, _, body) = read_json(
            server
                .handle_http(request_with(Method::POST, &uri, &[], "9bad"))
                .await,
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert_eq!(body, json!({"code": 3, "message": "Bad request"}));
        assert_eq!(server.engine_session_count(), 1);
        let response = server
            .handle_http(request_with(Method::POST, &uri, &[], "6"))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(server.engine_session_count(), 1);
        server.close().await;
    }

    #[test]
    fn compression_negotiation_handles_thresholds_preference_wildcard_and_malformed_q() {
        #[cfg(feature = "http-compression")]
        {
            let headers = |value: &str| {
                let mut headers = HeaderMap::new();
                headers.insert(
                    header::ACCEPT_ENCODING,
                    HeaderValue::from_str(value).unwrap(),
                );
                headers
            };
            assert!(!should_negotiate_compression(1023));
            assert!(should_negotiate_compression(1024));
            assert_eq!(
                polling_compression(&headers("gzip, deflate, br")),
                Some(PollingCompression::Gzip)
            );
            assert_eq!(
                polling_compression(&headers("deflate")),
                Some(PollingCompression::Deflate)
            );
            assert_eq!(
                polling_compression(&headers("gzip;q=0, deflate;q=0.5")),
                Some(PollingCompression::Deflate)
            );
            assert_eq!(polling_compression(&headers("gzip;q=0, deflate;q=0")), None);
            assert_eq!(polling_compression(&headers("br")), None);
            assert_eq!(polling_compression(&headers("*;q=0")), None);
            assert_eq!(
                polling_compression(&headers("br, *;q=0.4")),
                Some(PollingCompression::Gzip)
            );
            // gzip is preferred whenever it is allowed, regardless of a higher deflate q-value.
            assert_eq!(
                polling_compression(&headers("deflate;q=0.9, gzip;q=0.1")),
                Some(PollingCompression::Gzip)
            );
            assert_eq!(
                polling_compression(&headers("X-GZIP")),
                Some(PollingCompression::Gzip)
            );
            // Missing or malformed q-values default to 1.0; out-of-range values clamp.
            assert_eq!(
                polling_compression(&headers("gzip;q=bogus, deflate;q=0")),
                Some(PollingCompression::Gzip)
            );
            assert_eq!(encoding_quality("deflate;q=2", "deflate"), 1.0);
            assert_eq!(encoding_quality("deflate;q=-1", "deflate"), 0.0);
            assert_eq!(encoding_quality("gzip;q=0, *;q=1", "gzip"), 0.0);
            assert_eq!(encoding_quality("def late;q=1", "deflate"), 0.0);
            assert_eq!(polling_compression(&HeaderMap::new()), None);

            let mut invalid = HeaderMap::new();
            invalid.insert(
                header::ACCEPT_ENCODING,
                HeaderValue::from_bytes(&[0xff, 0xfe]).unwrap(),
            );
            assert_eq!(polling_compression(&invalid), None);
        }
        #[cfg(not(feature = "http-compression"))]
        {
            assert!(!should_negotiate_compression(0));
            assert!(!should_negotiate_compression(usize::MAX));
            let mut headers = HeaderMap::new();
            headers.insert(
                header::ACCEPT_ENCODING,
                HeaderValue::from_static("gzip, deflate"),
            );
            assert_eq!(polling_compression(&headers), None);
        }
    }

    #[cfg(feature = "http-compression")]
    #[tokio::test]
    async fn cors_and_polling_compression_vary_tokens_coexist() {
        use flate2::read::GzDecoder;
        use std::io::Read;

        let server = Server::builder()
            .cors_origin(Some("https://app.example".to_owned()))
            .http_compression(true)
            .build()
            .await;
        let sid = polling_handshake(&server, &[("origin", "https://app.example")]).await;
        let session = server.inner.engine_sessions.get(&sid).unwrap().clone();
        let big = "a".repeat(1500);
        session.send(crate::engine::EnginePacket::Message(format!(
            "2[\"big\",\"{big}\"]"
        )));
        let response = server
            .handle_http(request_with(
                Method::GET,
                &format!("/socket.io/?EIO=4&transport=polling&sid={sid}"),
                &[
                    ("origin", "https://app.example"),
                    ("accept-encoding", "gzip, deflate"),
                ],
                "",
            ))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            header_str(response.headers(), header::CONTENT_ENCODING).as_deref(),
            Some("gzip")
        );
        assert_eq!(
            header_str(response.headers(), header::ACCESS_CONTROL_ALLOW_ORIGIN).as_deref(),
            Some("https://app.example")
        );
        assert_eq!(
            header_str(response.headers(), header::ACCESS_CONTROL_ALLOW_CREDENTIALS).as_deref(),
            Some("true")
        );
        let vary: Vec<String> = response
            .headers()
            .get_all(header::VARY)
            .iter()
            .filter_map(|value| value.to_str().ok())
            .flat_map(|value| value.split(',').map(|part| part.trim().to_owned()))
            .collect();
        assert!(
            vary.iter()
                .any(|token| token.eq_ignore_ascii_case("Accept-Encoding"))
        );
        assert!(
            vary.iter()
                .any(|token| token.eq_ignore_ascii_case("Origin"))
        );
        let body = axum::body::to_bytes(response.into_body(), 64 * 1024)
            .await
            .unwrap();
        let mut decoded = String::new();
        GzDecoder::new(body.as_ref())
            .read_to_string(&mut decoded)
            .unwrap();
        assert!(decoded.starts_with("42[\"big\",\"aaaa"), "{decoded:.40}");
        server.close().await;
    }
}
