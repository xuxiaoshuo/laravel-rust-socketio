# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- **Production benchmark matrix.** `tests/e2e/matrix.mjs` (`npm run test:matrix`) adds seven
  configurable scenarios (`idle`, `broadcast`, `rooms`, `binary`, `slow`, `cluster`, `reconnect`)
  with `smoke`/`full` profiles, JSON reporting and server RSS/CPU sampling. The `chat_server`
  example's `/admin/metrics` now also exposes the v0.1.3 counters (`pending_acks`,
  `pending_cluster_requests`, `outbound_queue_bytes`, broadcast/event-handler durations,
  `recovery_*`, `redis_stream_lag`). CI runs the smoke matrix.
- **Benchmark documentation.** `docs/benchmarks.md` records methodology, measured results and the
  evaluation of chunked large-room broadcast fan-out (not enabled; ordering caveat documented).

## [0.1.3] - 2026-12-22

### Added

- **Queue byte limits and pending-ACK backpressure.** `ServerBuilder::max_inbound_bytes` (default
  8 MiB) caps the logical size of one socket's queued inbound events, and
  `ServerBuilder::max_outbound_bytes` (default 8 MiB) caps the logical size of one connection's
  outbound WebSocket/polling queue (broadcast `Bytes` count once per queued recipient frame).
  `ServerBuilder::max_pending_acks` (default 256) rejects new `emit_with_ack` calls beyond the
  limit instead of growing the pending map without bound. The Laravel integration reads
  `SOCKETIO_MAX_INBOUND_BYTES`, `SOCKETIO_MAX_OUTBOUND_BYTES` and `SOCKETIO_MAX_PENDING_ACKS`
  from the environment, and the `chat_server` example exposes `MAX_INBOUND_BYTES`,
  `MAX_OUTBOUND_BYTES` and `MAX_PENDING_ACKS`.
- **Observability.** New `MetricsSnapshot` fields and Prometheus metrics: `pending_acks`,
  `pending_cluster_requests`, `outbound_queue_bytes`, `redis_stream_lag` (milliseconds between
  the newest consumed stream entry and now), `recovery_success`, `recovery_missed_packets`, plus
  `broadcast_duration_seconds` and `event_handler_duration_seconds` summaries.
- **Split Redis timeouts.** Ordinary Redis commands use a 2 s response timeout, recovery
  `XRANGE` scans use 5 s, and blocking `XREAD` consumer connections use `block_ms + 5 s`.
  Background stream/reply consumers now connect through `connect_manager_with_retry` so a
  consumer that cannot connect at startup retries with capped backoff instead of exiting.

### Fixed

- **Redis Streams consumer cursor.** `XREAD` now advances to the raw batch's last stream id even
  when every entry in the batch was filtered out (this node's own broadcasts or unknown ops).
  Previously the cursor stayed on the last accepted entry, re-reading the same filtered batch and
  stalling the shard.
- **Connection state recovery.** Recovery scans advance by the raw `XRANGE` last id and no longer
  stop early when a page contains only other namespaces/non-broadcast ops; omitted broadcast flags
  (used by the compact default-broadcast encoding) are decoded as `BroadcastFlags::default()` so
  default broadcasts are replayed instead of skipped.
- **Cancelled ACK/RPC leaks.** `emit_with_ack`, `emit_packet_with_ack` and cluster
  `Inner::request` futures now remove their pending entry via RAII drop guards, so cancelling by
  an outer `tokio::time::timeout` / `select!` / task abort no longer leaks entries; drop also
  keeps the `pending_acks` / `pending_cluster_requests` gauges accurate.
- **Room index consistency.** Per-socket `room_ops` serialization covers `join`, `leave`,
  `mark_connected`, `close_socket` and `Namespace::add_socket`/`remove_socket`, so concurrent
  joins/leaves and disconnect cleanup cannot leave the socket room set and namespace room index
  disagreeing.
- **Documentation** updated for the new limits, timeouts, metrics and reliability behavior.

### Tests

- New regression tests cover filtered batch raw cursors, recovery default flags, cancelled ACK
  cleanup, pending-ACK limits, cancelled cluster request cleanup, concurrent join/leave
  consistency, inbound byte limits, polling/WebSocket outbound byte limits and stream-id lag
  parsing.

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

[0.1.3]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/xuxiaoshuo/laravel-rust-socketio/releases/tag/v0.1.0