# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.2] - 2026-12-21

### Added

- **Redis Streams resilience.** `RedisStreamAdapter::connect` is now lazy: nodes start even when
  Redis is down, and the heartbeat, stream consumer and reply consumer loops reconnect with capped
  exponential backoff plus jitter instead of exiting permanently. Cluster operations return errors
  while Redis is unavailable and recover automatically when it returns. New `redis_errors` and
  `redis_reconnects` counters in `MetricsSnapshot` and Prometheus output.
- **Socket.IO 4.x parity APIs.** `Socket::on_any` (`onAny`, 4/3/2-argument handlers) and
  `Socket::on_any_outgoing` (`onAnyOutgoing`, 3/2-argument handlers) run catch-all listeners with a
  lock-free fast path when none are registered. `Namespace::all_sockets` / `Server::all_sockets`
  return the cluster-wide `HashSet<String>` of socket ids (`allSockets()`).
- **Real-browser e2e.** `tests/e2e/browser.mjs` drives Chromium with Playwright and the official
  browser `socket.io-client` bundle: polling-only, WebSocket-only, polling → WebSocket upgrade,
  `ArrayBuffer` + `Blob` binary round trips and connection state recovery after a transport drop.
- **Chaos, soak and fuzz coverage.** `tests/e2e/chaos.mjs` kills and restarts Redis under live
  traffic; `tests/e2e/soak.mjs` measures sustained multi-node fan-out, latency percentiles and
  slow-client backpressure; `fuzz/` ships five cargo-fuzz targets and
  `tests/fuzz_regression.rs` runs deterministic parser regression on stable Rust in CI.
- **Release and documentation engineering.** `CHANGELOG.md`, `SECURITY.md`, README badges, docs.rs
  `all-features` metadata, MSRV / rustfmt / clippy / semver-checks CI gates and a tag-triggered
  release workflow (GitHub release, optional crates.io publish).
- `chat_server` example: `GET /admin/metrics`, and `HEARTBEAT_MS`, `NODE_TTL_MS`,
  `REQUEST_TIMEOUT_MS`, `MAX_INBOUND_QUEUE`, `MAX_OUTBOUND_QUEUE` environment knobs.
- Public `laravel_socketio::packet::decode_msgpack` (with the `msgpack` feature) for direct
  MessagePack packet decoding and fuzzing.

### Changed

- `RedisStreamAdapter` disables the Redis `ConnectionManager` internal retry loop so connection
  failures surface immediately as errors and are counted by `redis_errors` / `redis_reconnects`
  instead of being silently retried inside the client library.
- Formatting normalized with `rustfmt`; clippy passes with `-D warnings` for default and all
  features.
- `cargo package` excludes `fuzz/` and temporary e2e Redis directories.

### Fixed

- Heartbeat failures retry with capped exponential backoff (100 ms up to `heartbeat_interval`)
  instead of sleeping a full heartbeat interval, so nodes started while Redis is still booting
  register promptly and cross-node operations work without waiting for the next interval.
- `RedisStreamAdapter::close` bounds its `ZREM` cleanup with a timeout so shutting down a node does
  not hang when Redis is unreachable.
- `clippy` cleanups across `client`, `engine`, `namespace`, `packet`, `server` and `adapter`
  (collapsed conditionals, `div_ceil`, redundant returns/guards).

## [0.1.1] - 2026-12-21

### Added

- `ServerBuilder::allow_request` pre-session admission hook (Engine.IO `allowRequest` semantics,
  HTTP 403 `{"code":4,"message":...}`), covering both HTTP long-polling and WebSocket opening
  requests.
- MessagePack real-client e2e suite (`tests/e2e/msgpack.mjs`) using the official `socket.io-client`
  with `socket.io-msgpack-parser` v3, including notepack.io `undefined` / ext-type-0 compatibility.
- GitHub Actions CI (feature matrix, single-node and Redis cluster e2e, MessagePack e2e, release
  build, `cargo package`, warning-free rustdoc).
- Decoder hardening: 1024 binary-attachment cap, JSON nesting limit, MessagePack structural
  pre-validation before allocation, and randomized malformed-input smoke tests.

### Fixed

- MessagePack decoding compatibility with notepack.io `fixext1` type 0 (`undefined`) and ext-type-0
  binary arguments used by browsers.

## [0.1.0] - 2026-12-21

### Added

- Initial release: Engine.IO v4 (HTTP long-polling, WebSocket, upgrade) and Socket.IO protocol v5
  server for Rust / `axum` with Laravel for Rust integration.
- Namespaces (static and regex/dynamic with reclamation), rooms, middlewares, acks, binary
  attachments, broadcast flags (`to`/`in`, `except`, `local`, `volatile`, `timeout`), `fetchSockets`,
  `socketsJoin`/`socketsLeave`/`disconnectSockets`, `serverSideEmit`(+Ack), connection state
  recovery, and `MetricsSnapshot` with Prometheus output.
- `LocalAdapter` and `RedisStreamAdapter` (Redis Streams only, namespace-sharded streams, compact
  metadata, optional plaintext-only entries), plus optional `msgpack` and `laravel` features.
- Bounded inbound/outbound queues, per-socket ordered inbound processing, broadcast pre-encoding and
  fan-out optimizations, and e2e suites driven by the official `socket.io-client` v4.

[0.1.2]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/xuxiaoshuo/laravel-rust-socketio/releases/tag/v0.1.0