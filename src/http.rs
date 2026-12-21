//! HTTP entry point of the server: handles Engine.IO long-polling requests and WebSocket
//! upgrades, so the server can be mounted on any `axum` router.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{FromRequest, Request as AxumRequest};
use axum::http::header::{self, HeaderValue};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Response};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio::sync::mpsc;

use crate::arg::Handshake;
use crate::engine::{
    EngineMessage, EnginePacket, PollError, decode_payload, encode_payload, parse_ws_binary, parse_ws_text,
};
use crate::engine::now_millis;
use crate::engine::EngineSession;
use crate::server::Server;

/// Build the handshake description from the opening HTTP request.
pub(crate) fn build_handshake<B>(request: &axum::http::Request<B>, sid: &str) -> Handshake {
    let _ = sid;
    let headers: Vec<(String, String)> = request
        .headers()
        .iter()
        .map(|(name, value)| (name.as_str().to_ascii_lowercase(), value.to_str().unwrap_or("").to_owned()))
        .collect();
    let query: HashMap<String, String> = request
        .uri()
        .query()
        .map(|query| form_urlencoded::parse(query.as_bytes()).into_owned().collect())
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
        auth: serde_json::Value::Null,
        address,
        secure,
        url,
        issued: now_millis(),
    }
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
        let query: HashMap<String, String> = request
            .uri()
            .query()
            .map(|query| form_urlencoded::parse(query.as_bytes()).into_owned().collect())
            .unwrap_or_default();
        let transport = query.get("transport").map(String::as_str).unwrap_or("");
        if transport != "polling" && transport != "websocket" {
            return self.with_cors(engine_error(0, "Transport unknown"));
        }
        let sid = query.get("sid").cloned().filter(|sid| !sid.is_empty());

        if let Some(sid) = sid {
            let session = self
                .inner
                .engine_sessions
                .read()
                .expect("engine sessions poisoned")
                .get(&sid)
                .cloned();
            let Some(session) = session else {
                return self.with_cors(engine_error(1, "Session ID unknown"));
            };
            if transport == "websocket" {
                return self.handle_ws(request, Some(session)).await;
            }
            return self.with_cors(self.handle_polling(session, &method, request).await);
        }

        // No sid: this is a handshake.
        if transport == "websocket" {
            if method != Method::GET {
                return self.with_cors(engine_error(2, "Bad handshake method"));
            }
            if query.get("EIO").map(String::as_str) != Some("4") {
                return self.with_cors(engine_error(5, "Unsupported protocol version"));
            }
            return self.handle_ws(request, None).await;
        }
        if method != Method::GET {
            return self.with_cors(engine_error(2, "Bad handshake method"));
        }
        if query.get("EIO").map(String::as_str) != Some("4") {
            return self.with_cors(engine_error(5, "Unsupported protocol version"));
        }
        // Polling handshake: create the session and answer the `open` packet.
        let handshake = build_handshake(&request, "");
        let session = self.inner.create_engine_session(handshake);
        {
            let mut stored = session.handshake.lock().expect("handshake poisoned");
            *stored = build_handshake(&request, &session.sid);
        }
        let body = encode_payload(&[EnginePacket::Open(session.open_data())]);
        self.with_cors(text_response(StatusCode::OK, body))
    }

    async fn handle_polling(&self, session: Arc<EngineSession>, method: &Method, request: AxumRequest) -> Response {
        if method == Method::GET {
            return match session.poll().await {
                Ok(body) => text_response(StatusCode::OK, body),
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
            let outcome = match decode_payload(&text, limit) {
                Ok(packets) => {
                    for packet in packets {
                        self.inner.on_engine_packet(&session, packet);
                    }
                    Ok(())
                }
                Err(error) => Err(error),
            };
            session.end_post();
            return match outcome {
                Ok(()) => text_response(StatusCode::OK, "ok".to_owned()),
                Err(error) => {
                    tracing::warn!(%error, "invalid polling payload");
                    engine_error(3, "Bad request")
                }
            };
        }
        engine_error(2, "Bad handshake method")
    }

    async fn handle_ws(&self, request: AxumRequest, existing: Option<Arc<EngineSession>>) -> Response {
        let handshake = build_handshake(&request, "");
        let upgrade = match WebSocketUpgrade::from_request(request, &()).await {
            Ok(upgrade) => upgrade,
            Err(rejection) => return self.with_cors(rejection.into_response()),
        };
        let max_message_size = self.inner.opts.max_payload.max(64 * 1024) + 1024;
        let upgrade = upgrade.max_message_size(max_message_size).max_frame_size(max_message_size);
        let server = self.clone();
        let response = upgrade.on_upgrade(move |socket| async move {
            server.run_websocket(socket, existing, handshake).await;
        });
        self.with_cors(response)
    }

    async fn run_websocket(&self, socket: WebSocket, existing: Option<Arc<EngineSession>>, handshake: Handshake) {
        let (session, conn, rx, is_upgrade) = match existing {
            Some(session) => {
                let Some((conn, rx)) = session.attach_upgrade_ws() else {
                    // The session already has a WebSocket, is already upgrading, or is closed.
                    let mut socket = socket;
                    let _ = socket.send(Message::Close(None)).await;
                    return;
                };
                (session, conn, rx, true)
            }
            None => {
                let session = self.inner.create_engine_session(handshake);
                let (conn, rx) = session.attach_ws();
                (session, conn, rx, false)
            }
        };

        let (mut sink, mut stream) = socket.split();
        if !is_upgrade {
            let open = EnginePacket::Open(session.open_data()).encode_ws();
            if send_ws_message(&mut sink, open).await.is_err() {
                session.on_ws_closed(&conn);
                return;
            }
        }
        let mut writer = tokio::spawn(async move {
            let mut rx: mpsc::UnboundedReceiver<EngineMessage> = rx;
            while let Some(message) = rx.recv().await {
                // The Engine.IO close packet ends the WebSocket: flush it, then close the
                // sink so the client observes the close handshake.
                let is_close = matches!(&message, EngineMessage::Text(text) if text == "1");
                if send_ws_message(&mut sink, message).await.is_err() {
                    break;
                }
                if is_close {
                    break;
                }
            }
            let _ = sink.close().await;
        });

        while let Some(frame) = stream.next().await {
            match frame {
                Ok(Message::Text(text)) => match parse_ws_text(text.as_str()) {
                    Ok(packet) => session.on_ws_packet(&conn, packet),
                    Err(error) => {
                        tracing::warn!(%error, "invalid WebSocket text frame");
                        session.close("transport error");
                        break;
                    }
                },
                Ok(Message::Binary(bytes)) => match parse_ws_binary(&bytes) {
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
        if tokio::time::timeout(Duration::from_millis(200), &mut writer).await.is_err() {
            writer.abort();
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
            .map(|value| value.to_owned())
            .unwrap_or_else(|| "*".to_owned());
        builder = builder.header(header::ACCESS_CONTROL_ALLOW_HEADERS, requested_headers);
        if origin.as_bytes() != b"*" {
            builder = builder.header(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, "true");
        }
        builder.body(Body::empty()).unwrap_or_else(|_| StatusCode::NO_CONTENT.into_response())
    }

    fn cors_origin_value(&self) -> Option<HeaderValue> {
        self.inner
            .opts
            .cors_origin
            .as_deref()
            .and_then(|origin| HeaderValue::from_str(origin).ok())
    }

    fn with_cors(&self, mut response: Response) -> Response {
        if let Some(origin) = self.cors_origin_value() {
            let headers = response.headers_mut();
            let allow_credentials = origin.as_bytes() != b"*";
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, origin);
            if allow_credentials {
                headers.insert(header::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
            }
            headers.insert(header::VARY, HeaderValue::from_static("Origin"));
        }
        response
    }
}

async fn send_ws_message(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    message: EngineMessage,
) -> Result<(), axum::Error> {
    match message {
        EngineMessage::Text(text) => sink.send(Message::Text(text.into())).await,
        EngineMessage::Binary(bytes) => sink.send(Message::Binary(bytes.into())).await,
    }
}

fn text_response(status: StatusCode, body: String) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "text/plain; charset=UTF-8")
        .body(Body::from(body))
        .unwrap_or_else(|_| status.into_response())
}

fn engine_error(code: u16, message: &str) -> Response {
    let body = json!({ "code": code, "message": message }).to_string();
    Response::builder()
        .status(StatusCode::BAD_REQUEST)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(body))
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

