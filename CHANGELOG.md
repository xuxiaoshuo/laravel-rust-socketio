# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [0.1.13] - 2026-12-25

### Tests

- **Recovery and cursor coverage.** Added unit tests for `Client::fail_connect` (root close vs
  child namespace keep-alive and `ConnectError` data), reserved event-name classification,
  recovery reconnect success (restored sid/pid/rooms/data, ordered CONNECT + missed replay,
  metrics), replay-budget rejection falling back without touching metrics, and local broadcast
  delivery with shared, distinct and missing recovery cursors through both event and packet paths.
- **Engine.IO and HTTP edge cases.** Added tests for upgrade probe `3probe` waking a pending poll
  with NOOP, retrying after a probe WebSocket closes, duplicate upgrade rejection, polling backlog
  transfer, WebSocket graceful-close flushing queued frames plus `Close` when the queue is full,
  HTTP routing error codes (unknown transport/sid, bad handshake method, unsupported protocol
  version, closed session), CORS preflight/wildcard/explicit/disabled behavior, POST payload limits
  and malformed payloads, compression negotiation thresholds/q-values/wildcards, and coexistence of
  `Vary: Origin` with `Vary: Accept-Encoding` on compressed polling responses.
- **Cluster and room-index blind spots.** Direct Redis Streams `handle_stream_entry` tests cover
  recovery-offset stamping only when recovery is enabled and an entry id exists, own-node/unknown-op
  /missing-namespace/invalid-metadata filtering, unbound adapters and recovery-disabled delivery.
  Added `RoomIndex` canonical-key reuse, last-member recreation and seed-key tests, plus connected
  socket re-keying after room recreation and protection of the socket's own room.
- **Parser differential coverage and broadcast builder tests.** Added generated valid EVENT/ACK
  frames comparing the plain fast parsers against the full decoder, randomized malformed frames
  through both fast parsers without panics, and `Broadcast` builder tests for shared default flags,
  clone detachment, accumulated targets/flags, and `.local()` join/fetch/leave/emit/disconnect flows.
- Fixed a default-feature dead-code warning by gating `ServerInner::local_has_targets` behind the
  `redis-stream` feature.
- Feature matrix: `default` 123, `http-compression` 128, `msgpack` 106, `redis-stream` 146,
  `redis-stream,msgpack,http-compression` 132, plus 3 fuzz regression tests; all pass. Clippy
  `-D warnings` passes with default features and with
  `redis-stream,msgpack,http-compression,laravel`; rustdoc (`-D warnings`) and `cargo package`
  verification pass. Local Windows GNU notes are unchanged from 0.1.12.

## [0.1.12] - 2026-12-25

### Changed

- **Single-pass lazy local broadcasts.** With connection state recovery disabled, `LocalAdapter`
  no longer pre-scans the namespace with `local_has_targets` and then walks the targets again to
  deliver. `ServerInner::local_broadcast_encoded_lazy` collects recipients once and invokes the
  frame encoder only when at least one socket matches, so broadcasts to empty rooms/namespaces do
  no sequence-offset or JSON work. Recovery-enabled broadcasts still encode the offset once and
  share it between local fan-out and history.
- **Borrowed recovery cursors on hot paths.** `Socket::last_recovery_offset_guard` returns an
  `arc_swap::Guard` instead of cloning the shared `Arc<String>`; `Socket::emit`,
  `shared_recovery_cursor` and `deliver_broadcast_targets_preserving_cursor` compare through the
  guard and only clone when storing a cursor in the payload/offset cache.
- **Redis Streams skips entry-id `Arc` allocation without recovery.** The consumer determines
  recovery mode once per batch; non-recovery entries pass `None` to `handle_stream_entry` and use
  the stream id only in warning logs, while recovery mode still allocates one shared
  `Arc<String>` for offset stamping and history.
- **Direct JSON string fast path.** `write_event_or_ack_frame` writes event names, string-valued
  `Arg::Json` arguments and recovery offsets straight into the frame buffer when the string needs
  no escaping (falling back to `serde_json` for quotes, backslashes and control characters),
  avoiding the generic serializer overhead on the common path.
- **Lazy WebSocket encoding and lock-free batch preparation.** `EngineSession::send` encodes an
  `EnginePacket` only on the WebSocket path, so long-polling sends no longer build an unused
  WebSocket frame; the rare upgrade-race branch encodes under the session lock to preserve frame
  order. `WsSender::push_packets` encodes all packets before taking the queue mutex and then
  moves the prebuilt frames into the queue in one lock hold.
- **Canonical room-name `Arc<str>` sharing.** `RoomIndex::insert_member` / `insert_member_str`
  return the canonical room key stored in the namespace index; member insertion uses a single
  `Entry::Vacant` hash lookup. Connected `Socket::join_many` stores the index's canonical
  `Arc<str>` in the socket's room set, and `Namespace::add_socket` re-keys pre-connect room
  joins to that same allocation, so sockets in a shared room no longer each allocate their own
  copy of the room name.
- **`laravel-rust` 0.5 integration.** Updated the optional `laravel-rust` dependency from `0.4`
  to `0.5` (latest crates.io release, 2026-12-22). The service provider, `SocketIoConfig`
  environment parsing, routes and axum extractors remain source-compatible with 0.5; verified by
  `cargo check` / clippy / rustdoc with the `laravel` feature enabled. No queue or mail APIs
  affected by the 0.5 breaking changes are used.

### Tests

- Feature matrix: `default` 101, `http-compression` 105, `msgpack` 95, `redis-stream` 122,
  `redis-stream,msgpack,http-compression` 120, plus 3 fuzz regression tests; all pass. Clippy
  `-D warnings` (`--all-targets --features "redis-stream,msgpack,http-compression,laravel"`),
  warning-free rustdoc with the same features, and `cargo package` verification pass. E2E suites
  pass (`run.mjs` 21/21, `cluster.mjs` 16/16, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs`).
- Added unit tests for JSON fast-string escaping fallbacks, polling/WS batch send ordering,
  canonical room-name `Arc<str>` sharing across `join_many`, pre-connect `add_socket` and the
  room index, and lazy local broadcasts skipping encoding when no target matches.
- Local Windows GNU notes are unchanged from 0.1.11: the `laravel` test binary links a prebuilt
  `aws-lc-sys` that needs `nanosleep64` from the WinLibs UCRT runtime (compile/clippy/rustdoc
  checks for `laravel` pass); `mimalloc` needs a C compiler that is not installed on this machine.

## [0.1.11] - 2026-12-23

### Changed

- **Shared broadcast flags on the `emit` hot path.** `Broadcast` now stores its flags behind an
  `Arc<BroadcastFlags>` (with a process-wide shared default for plain `emit()`), and
  `Adapter` gains default `broadcast_shared` / `broadcast_event_shared` methods so built-in
  adapters avoid deep-cloning room and `except` lists on every broadcast while custom adapters
  keep working through the cloning fallback. Local recovery history shares the same `Arc` flags.
- **Inline small event names.** Inbound event names (`FastEvent`, deferred binary headers,
  MessagePack direct decode and queued `InboundEvent`s) use `compact_str::CompactString`, keeping
  typical Socket.IO event names (up to 24 bytes on 64-bit) on the stack with no heap allocation
  per inbound event. Public catch-all handlers still receive owned `String`s.
- **Empty-target local broadcast fast path.** With connection state recovery disabled,
  `LocalAdapter` checks whether any local socket matches the broadcast before allocating a
  sequence offset or encoding the JSON frame, and returns immediately for empty rooms or
  namespaces.
- **Root-namespace guard fast path.** Root namespace events and ACKs load an
  `ArcSwapOption::load()` borrow guard instead of `load_full()`, avoiding atomic refcount
  operations per packet; the socket is only materialised when the lazy inbound drain task is
  spawned, and `complete_ack` runs directly on `SocketInner`.
- **Redis Streams local-first publish without recovery.** When connection state recovery is
  disabled, the Redis adapter encodes the frame, fans it out to local clients, and then awaits
  `XADD` using the same frame, so local delivery no longer waits for the Redis round-trip while
  the local writer overlaps it. With recovery enabled the existing `XADD` → stream-id offset
  splice → local delivery order is preserved.
- **Long-polling compression micro-optimizations.** `Accept-Encoding` is only parsed when the
  polling payload is at least 1 KiB; `append_vary` appends static header values instead of
  formatting and re-parsing a combined string; `Content-Length` is formatted into a stack
  buffer; and the `http-compression` path reuses a thread-local pair of `flate2::Compress`
  states (raw deflate with a manual gzip header/CRC32/ISIZE trailer, and zlib-wrapped deflate)
  plus a reusable output buffer, copying only the final exact-size compressed body. Output
  shrinks are still required for compressed delivery, otherwise responses fall back to identity.
- **Sharded recovery page cache.** The Redis Streams `XRangeCache` is split into 16
  independently locked shards (8 entries / 512 KiB each, keeping the aggregate 128 entries /
  8 MiB bound), with the key hash computed once per lookup/insert. `LocalAdapter` recovery
  history rows now share the namespace's `Arc<str>` instead of allocating a namespace string
  per recorded broadcast.

### Tests

- Feature matrix: `default` 97, `http-compression` 101, `msgpack` 92, `redis-stream` 118,
  `redis-stream,msgpack,http-compression` 117, plus 3 fuzz regression tests; all pass. Clippy
  `-D warnings` (`--all-targets --features "redis-stream,msgpack,http-compression,laravel"`),
  warning-free rustdoc with the same features, and `cargo package` verification pass. E2E suites
  pass (`run.mjs` 21/21, `cluster.mjs` 16/16, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs`).
- Added unit tests for deflate compression and thread-local scratch reuse, gzip/deflate over
  chunked polling payloads, stack `Content-Length` formatting, non-duplicating `Vary` appends,
  and per-shard `XRangeCache` limits/eviction.
- Local Windows GNU notes are unchanged from 0.1.10: the `laravel` test binary links a prebuilt
  `aws-lc-sys` that needs `nanosleep64` from the WinLibs UCRT runtime (compile/clippy checks for
  `laravel` pass); `mimalloc` needs a C compiler that is not installed on this machine.

## [0.1.10] - 2026-12-23

### Added

- **Optional long-polling HTTP compression (`http-compression` feature).** Compiles a gzip/deflate
  response path for HTTP long-polling bodies of at least 1 KiB (`flate2` with the pure-Rust
  backend, fast compression level). Negotiation honors `Accept-Encoding` q-values, `*`, `x-gzip`
  and prefers gzip over deflate; incompressible responses fall back to identity. Compressed
  responses carry an exact `Content-Length`, `Content-Encoding` and `Vary: Accept-Encoding`, with
  `with_cors` preserving existing `Vary` values. `ServerBuilder::http_compression(bool)` and
  Laravel's `SOCKETIO_HTTP_COMPRESSION` (default `true` when the feature is compiled) toggle the
  path at runtime.
- **Optional `mimalloc` feature and deployment knobs.** The bundled `chat_server` example uses
  `mimalloc::MiMalloc` as its global allocator when built with `--features mimalloc`, and reads
  `WS_WRITE_BUFFER_SIZE` (default 8 KiB) and `HTTP_COMPRESSION` (default enabled; `0`/`false`/`off`
  disables). README and `docs/benchmarks.md` document release-profile LTO/codegen-units, allocator
  choices, `SOCKETIO_HANDSHAKE_HEADERS=common/none`, the 4 KiB write-buffer recommendation,
  `SOCKETIO_HTTP_COMPRESSION`, and avoiding double compression behind a reverse proxy.

### Changed

- **Lazy WebSocket writer batch allocation.** Each connection's writer batch starts as an empty
  `Vec` instead of reserving 64 frames (about 2.5 KiB) up front, so idle WebSocket connections no
  longer pay for unused batch capacity.
- **Long-polling drain and send precomputation outside the session lock.** A polling `GET` now
  swaps the queue and byte counter out under the session mutex, then releases the lock before
  updating metrics and encoding the payload. `send_encoded_with` computes polling attachment/
  binary base64 views and byte counts before taking the lock (re-checking `ws_tx` inside), so
  base64 encoding and payload assembly no longer block concurrent sends or a draining `GET`.
- **`except` broadcasts filter through a room-index exclusion set.** `Namespace` builds one
  thread-local set of excluded socket pointers by walking the `except` rooms in `RoomIndex`,
  instead of taking every candidate socket's rooms lock and scanning the except list per socket;
  no-`except` broadcasts keep the existing fast path, and `except_socket` string matching is
  unchanged.
- **Connect and root-socket allocation hygiene.** Root sockets are stored directly as
  `ArcSwapOption<SocketInner>` (no double `Arc`), namespace names are shared `Arc<str>` across
  namespace/socket/client-map keys, and socket creation reuses that shared name instead of
  allocating a copy. The Engine.IO `open` payload is assembled in one pre-sized allocation using
  a server-wide precomputed suffix, and the JSON `CONNECT` frame writes simple `[A-Za-z0-9_-]`
  sid/pid tokens directly while retaining `serde_json` escaping for special characters.
- **Redis Streams lock and allocation cleanup.** `redis_stream_lag` uses 32 cache-line-padded
  atomic slots with a rare overflow list, so lag updates and snapshots are lock-free for up to 32
  shards. The recovery `XRangeCache` is bucketed by a 64-bit FNV-1a hash and compares borrowed
  `(stream, nsp, offset)` fields in place, allocating cache keys only on insertion. Filtered batch
  parsing only pre-reserves a bounded 16 entries for the first/empty batch.
- **Redis Streams ordered prefetch pipeline.** Each stream shard's reader task performs `XREAD`,
  parsing, cursor advancement and lag sampling, then sends parsed batches (including empty batches
  that reset lag) over a bounded capacity-2 channel to a single FIFO worker that applies
  `handle_stream_entry` and updates `cluster_received`/lag. Reader and local fan-out overlap while
  preserving per-shard ordering and bounded backpressure; closing the adapter closes the channel
  and joins the worker.
- **Unreleased test coverage.** Added unit tests for `Accept-Encoding` negotiation (q-values,
  wildcard, `x-gzip`), large-payload gzip roundtrip with `Content-Length`/`Vary`, identity fallback
  for small payloads, and fixed-slot plus overflow `redis_stream_lag` accounting.

### Tests

- Feature matrix: `default` 95, `http-compression` 97, `msgpack` 90, `redis-stream` 115,
  `redis-stream,msgpack,http-compression` 112, plus 3 fuzz regression tests; all pass. Clippy
  `-D warnings` (`--all-targets --features "redis-stream,msgpack,http-compression,laravel"`),
  warning-free rustdoc with the same features, and `cargo package` verification pass. E2E suites
  pass (`run.mjs` 21/21, `cluster.mjs` 16/16, `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs`).
- Local Windows GNU notes: the `laravel` library test binary links a prebuilt `aws-lc-sys` that
  references `nanosleep64` from the WinLibs UCRT runtime, which fails to link against rustup's
  bundled MinGW libraries (compile/clippy checks for `laravel` pass); `mimalloc` needs a C compiler
  that is not installed on this machine, so it was not built locally.

## [0.1.9] - 2026-12-22

### Changed

- **Long-polling chunk aggregation and `Content-Length`.** Large multi-packet polling payloads
  now aggregate small protocol prefixes, `\x1e` separators, cached binary entries and small
  frames into ~16 KiB owned chunks instead of emitting 2–3 tiny chunks per packet, while large
  `EncodedMessage` frames and `EncodedBinary` `Arc<str>` payloads stay as shared zero-copy
  chunks. `PollPayload` exposes its exact body length and the polling response sets
  `Content-Length`, avoiding chunked transfer framing for streamed payloads.
- **Sharded pending-operation gauges.** `pending_acks` and `pending_cluster_requests` are now
  16-shard padded gauges: every connection owns one ACK shard for its whole lifetime and every
  cluster request owns one round-robin shard stored in its RAII guard, so increments and
  saturating decrements hit the same cache line without cross-core contention.
- **Bounded JSON capacity hints.** Default-JSON `Value` size estimation is capped at depth 4 and
  128 nodes: shallow large strings keep accurate pre-allocation, while huge/deep argument trees
  stop early instead of recursively walking every node before encoding (encoding correctness is
  unchanged).
- **Ping heap compaction.** The shared ping driver rebuilds its deadline heap when stale entries
  from closed sessions exceed twice the live entries plus 1,024, bounding memory after sustained
  connection churn while preserving live deadlines and generations.
- **Shared `Arc<str>` socket ids and room names.** `SocketInner.id`, socket room sets, namespace
  socket maps and `RoomIndex` room/member keys share one `Arc<str>` per socket id; the default
  own-id room no longer allocates separate copies across the socket, namespace map, room set and
  room index (public `Socket::id() -> &str` / `Socket::rooms() -> HashSet<String>` unchanged).
- **Single-pass local recovery restore.** `LocalAdapter::restore_session` scans history once,
  collects matching row references while enforcing the replay byte budget, then wraps them with
  an exact-capacity allocation instead of scanning and re-matching the history twice.
- **Zero-copy WebSocket binary upgrade flush.** `EnginePacket::EncodedBinary` conversion for the
  WebSocket path wraps the existing `Arc<str>` via `Bytes::from_owner` + `Utf8Bytes::try_from`
  (validation only) instead of copying into a new `String`.
- **Shared Redis `XRANGE` recovery page cache.** Simultaneous reconnects often request the same
  stream offset: Redis Streams nodes now keep a short-lived (750 ms, max 128 entries / 8 MiB)
  parsed first-page cache and coalesce concurrent misses for the same `(stream, nsp, offset)`
  through sharded async locks. Cached pages share offset-stamped `EncodedPacket` frames across
  sessions while room/session filtering stays per reconnect. Cache hits pipeline `GET`, an
  exact-offset anchor probe and a delta `XRANGE` from the cached cursor in one round trip, so
  newly appended entries after the cache was built are never missed; the session is still read
  and claimed atomically per reconnect.

### Tests

- Added unit coverage for aggregated polling chunks / shared large frames / exact
  `Content-Length`, zero-copy `EncodedBinary` WebSocket conversion, ping heap compaction,
  sharded pending gauges with per-shard saturation, bounded JSON size hints, `Arc<str>` socket-id
  sharing across the room index, and shared parsed `XRANGE` page reuse/expiry/budget checks.
  Feature matrix passes (`default` 93, `msgpack` 88, `redis-stream` 113, `laravel` 113,
  `all-features` 108, each plus 3 fuzz regression tests), along with clippy `-D warnings`
  (default, all-features and `redis-stream,msgpack,laravel`), rustdoc, cargo-semver-checks
  (208 checks: 208 pass, 71 skip) and package validation. The cluster e2e suite adds a
  simultaneous same-offset reconnect case; e2e pass (`run.mjs` 21/21, `cluster.mjs` 16/16,
  `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed).

## [0.1.8] - 2026-12-22

### Changed

- **Zero-copy and chunked long-polling responses.** Polling GET payloads now return a single
  pre-encoded frame as shared `Bytes` (no copy into a joined `String`), share a large cached
  binary packet's `Arc<str>` owner via `Bytes::from_owner`, and stream large multi-packet
  payloads as a `Vec<Bytes>` body of per-packet shared buffers with static `\x1e` separators
  and `b` prefixes instead of allocating one large joined payload string. Small payloads keep
  the existing compact inline string path; upgrade/close flushes share the same drain logic.
- **WebSocket write buffering and batching backpressure.** Added configurable
  `ws_write_buffer_size` (default 8 KiB) and `ws_write_batch_bytes` (default 64 KiB; env
  `SOCKETIO_WS_WRITE_BUFFER_SIZE` / `SOCKETIO_WS_WRITE_BATCH_BYTES`). Tungstenite's write buffer
  is tuned per connection with a max write buffer sized to the outbound queue limit, and writer
  batches now stop after the logical byte budget (while still sending an oversized frame alone)
  in addition to the 64-frame cap.
- **JSON encoder capacity hints.** Default JSON packet, event, ACK and binary-frame encoders
  pre-size output buffers from a bounded recursive `Value` size hint including binary attachment
  headroom, reducing repeated reallocation for large payloads.
- **Sharded hot-path metrics.** Connection events, broadcasts, cluster traffic and
  broadcast/event-handler duration accumulators are split across 16 cache-line-padded shards
  (thread-local shard selection) to remove cross-core cache-line contention; snapshot and
  Prometheus output are unchanged.
- **Default-JSON binary event/ACK fast path.** `BINARY_EVENT` (5) and `BINARY_ACK` (6) headers
  are parsed in one pass with deferred top-level placeholder slots, skipping the intermediate
  `Value` tree for arguments and resolving attachments directly into `Arg::Binary` while
  preserving nested placeholder objects, last-wins duplicate keys, namespace/id/attachment-count
  validation and out-of-range placeholder fallback. Public `Decoder::decode_text` /
  `decode_binary` packet semantics are unchanged.
- **Single broadcast-ACK deadline.** `local_broadcast_with_ack` registers all target ACK waits
  and races them through one `FuturesUnordered` against a single deadline timer; responses and
  timed-out socket ids keep target order, and timeout/cancel cleans pending ACK entries through
  the existing RAII guard.
- **Redis Streams EVALSHA and deferred allocations.** Redis scripts use cached `redis::Script`
  handles (`EVALSHA`, with `NOSCRIPT` fallback), stream entry ids and default `"{}"` payloads
  are only converted to `String` after acceptance filtering, and recovery offsets share entry
  ids through `Arc<String>` on broadcast/recovery hot paths.
- **Per-connection memory slimming.** The client non-root namespace map is now an
  `ArcSwapOption` that stays empty for root-only connections (no map allocation until a
  non-root namespace connects), and `on_any` / `on_any_outgoing` handler lists allocate lazily
  on first registration instead of eagerly per socket.

### Tests

- Added unit coverage for zero-copy single/chunked polling payloads, WebSocket batch byte
  budgets, JSON size hints, sharded metrics across threads, default-JSON binary event/ACK fast
  parsing (multiple attachments, reversed keys, nested/out-of-range placeholders and malformed
  headers), broadcast ACK partial completion + timeout cleanup, lazy catch-all allocation and
  root-only socket map omission. All feature combinations pass (`default` 88,
  `msgpack` 83, `redis-stream` 107, `laravel` 107, `all-features` 102, each plus 3 fuzz
  regression tests), along with clippy `-D warnings`, rustdoc, cargo-semver-checks (208 checks:
  208 pass, 71 skip) and package validation; e2e pass (`run.mjs` 21/21, `cluster.mjs` 15/15,
  `msgpack.mjs` 6/6, `chaos.mjs` 5/5, `soak.mjs` passed).

## [0.1.7] - 2026-12-22

### Changed

- **MessagePack inbound direct decoder with zero-copy binaries.** MessagePack EVENT and ACK
  packets now go through a single-pass parser that validates structure and builds the event/ack
  arguments directly, skipping the intermediate `WireValue` tree, `Packet` and `Value` cloning
  used previously. When a frame arrives as owned `Bytes`, top-level binary arguments are
  `Bytes::slice` views into the frame instead of copied vectors; nested binary values keep their
  JSON placeholder semantics and attachment indices. Envelope fields are matched without
  allocating (unknown fields are structurally skipped), duplicate map keys keep last-value
  semantics, `undefined`/depth/attachment-count/trailing-byte rules and malformed-frame
  validation are preserved in the same pass. Fast EVENT packets use the raw frame length for
  inbound byte accounting instead of walking the parsed arguments again. The public
  `decode_msgpack` function still returns a full `Packet`.
- **Default JSON binary events reuse wire byte counts.** `Decoder` records the text header and
  binary attachment lengths while reassembling frames, so `BINARY_EVENT`/`BINARY_ACK` events
  reach the socket queue through `enqueue_event_with_bytes` without re-walking their `Value`
  tree for `event_bytes`.
- **Broadcast-with-ack ACK template.** `local_broadcast_with_ack` encodes the packet payload
  once into a template and each target only stamps its decimal acknowledgement id (JSON and
  MessagePack), instead of re-serializing the same payload for every socket. Target socket ids
  are cloned only for timed-out recipients.
- **Encoder-side cursor and `.local()` common-cursor fast path.** `Socket::emit` appends the
  recovery cursor directly in the encoder instead of allocating a temporary `Arg::String` and
  possibly growing the argument vector. `.local()` event/packet broadcasts encode inside the
  target closure (empty rooms do no work), and when every target shares the same recovery cursor
  the frame is encoded once with that cursor rather than copying a pre-encoded base frame per
  recipient; mixed cursors keep the cached stamped-copy path.
- **Shared attachment slices in encoded frames.** `EncodedFrame::Text.attachments` is now
  `Arc<[Bytes]>`, so cloning encoded frames for history, replay and fan-out shares one slice
  allocation instead of cloning a `Vec<Bytes>`.
- **MessagePack encoder capacity and range allocation.** Packet/event/ACK encoders reserve based
  on top-level string/binary sizes to avoid repeated growth copies, skip placeholder probing when
  no attachments exist, and `append_offset` keeps the common single-`data` range inline instead
  of allocating a `Vec`.
- **Lock-free non-root client namespace lookups.** The client's namespace map is now a
  copy-on-write `ArcSwap<FastHashMap<_>>` snapshot: EVENT/ACK dispatch for every namespace reads
  without locking the map; connect/disconnect/close clone the small map under a short write lock
  and publish it. Root namespace keeps its dedicated `ArcSwapOption` mirror.
- **`on_any` ownership for the last handler.** The final catch-all inbound listener receives
  the original argument allocation when no event-specific listeners exist; earlier catch-all
  listeners and the specific-listener case retain cloning semantics.
- **Redis Streams attachment collection.** Consumer entry parsing stores `a*` fields directly
  into a `Vec<Bytes>` (eliminating the intermediate `Vec<Option<Value>>` and second collection),
  and the producer matches `a0`..`a7` statically instead of formatting each field name.
- **Polling binary zero-copy assessment.** `encode_polling_binary` still copies its base64 text
  into the shared `Arc<str>` because the public `EnginePacket::EncodedBinary(Arc<str>)` variant
  would need a breaking type change (`Utf8Bytes`/`Arc<String>`) to avoid that copy; deferred to
  the 0.2 API window rather than breaking 0.1.x semver.

### Tests

- Added unit coverage for MessagePack fast decoding (borrowed namespace, zero-copy binary slices
  inside the owned frame, binary ACK, nested placeholder semantics, non-event fallback and
  trailing-byte rejection), measured decoder header+attachment byte accounting, and ACK templates
  matching full packet encoding across id widths, namespaces and binary attachments. All feature
  combinations pass (`all-features` 96 + 3 fuzz regression; default 78; msgpack 77; redis-stream
  97), along with clippy `-D warnings`, rustdoc, cargo-semver-checks (208 checks) and the e2e
  suites (single-node 21/21, cluster 15/15, MessagePack 6/6, chaos 5/5, soak passed).

## [0.1.6] - 2026-12-22

### Changed

- **LocalAdapter recovery offset index, preallocation and generation-safe claims.**
  `HistoryState` now maintains an offset index (updated in O(1) on append, eviction and clear, with
  the previous newest-128 scan as a self-healing fallback), so `restore_session` finds its anchor
  without scanning history under the mutex. The two-pass restore counts and validates the byte
  budget first, then builds the missed vector with an exact capacity and no repeated growth.
  Stored sessions are shared via `Arc` with a monotonic generation; a successful restore checks
  the generation before claiming, so a stale restore task cannot delete a newer session persisted
  under the same private id. When the restored session is uniquely owned after the claim, its
  fields are moved instead of cloned.
- **Redis recovery pipeline and bounded dynamic replay scan.** The first `restore_session` round
  pipelines `GET` of the session and the first `XRANGE ... COUNT page+1` into one round trip,
  validates that the first raw stream id equals the requested offset (missing/mismatched offsets
  use the compare-and-delete cleanup), skips the anchor row, and advances pages by raw stream ids.
  The page size is clamped to 500..=2000 entries and the page budget now derives from the
  configured history `max_len` plus headroom instead of a fixed 200 rounds; an exhausted budget
  performs a one-entry probe and only succeeds if the stream is confirmed exhausted, never
  returning a truncated replay.
- **Redis default broadcast metadata fast path.** Default broadcast metadata is the static `"{}"`
  payload, written without serializing a struct and decoded straight to `BroadcastFlags::default()`
  on the consumer path; non-default flags still use the compact JSON encoding.
- **MessagePack encoder writes wire bytes directly.** `msgpack` no longer depends on `rmpv` in
  production (`rmpv` remains a dev-dependency for malformed-input/parity tests). Packet, event,
  ack and connect encoders write MessagePack primitives straight into the output buffer, and
  recovery offset splicing copies/rewrites the top-level map and `data` array bytes in place
  (including fixarray to array16/32 promotion) instead of building a decode tree.
- **Sharded `outbound_queue_bytes` accounting.** The gauge is split across 16 cache-line-padded
  atomic shards assigned per connection; queue byte updates no longer contend on a single cache
  line, while `MetricsSnapshot` still reports the exact sum under the same field name.
- **Lock-free root namespace lookup on the client.** The root (`"/"`) socket is mirrored in an
  `ArcSwapOption` updated atomically with connect/disconnect, so root `socket()`, `has_socket()`,
  fast events and fast acks skip the namespace map mutex.
- **Broadcast cursor caching avoids map allocation.** Fan-out with a single distinct cursor keeps
  its pre-encoded packet inline; the per-offset map is allocated lazily only when a second cursor
  appears.
- **Inbound fast events skip the `event_bytes` traversal.** The plain-frame parser passes the raw
  frame length through to the socket queue, avoiding a second argument walk for byte accounting.

### Fixed

- **Stale LocalAdapter restore claims** can no longer remove a newly persisted session with the
  same private id, and the Redis recovery scan no longer rejects a valid replay merely because it
  needs more than the old fixed 200 pages.

### Tests

- New unit coverage for the LocalAdapter offset index across eviction/clear and generation-guarded
  stale claims, Redis first-page anchor skipping/raw cursor reporting and default metadata fast
  path, sharded `outbound_queue_bytes` sum/subtract, and MessagePack fixarray-to-array16 header
  rewriting plus trailing-byte rejection. All feature combinations, clippy, rustdoc and
  cargo-semver-checks pass; e2e suites pass (single-node 21/21, cluster 15/15 with one and two
  streams, MessagePack 6/6, chaos 5/5, soak).

## [0.1.5] - 2026-12-22

### Added

- **Recovery replay packet budget and atomic queue admission.** `ServerBuilder::max_recovery_replay_packets`
  (default 1024, clamped to at least 1; Laravel env `SOCKETIO_MAX_RECOVERY_REPLAY_PACKETS`, example env
  `MAX_RECOVERY_REPLAY_PACKETS`) caps the complete replay bundle: the recovered `CONNECT` frame,
  every missed event frame, and every binary attachment frame. Before any frame is queued,
  `EngineSession::enqueue_recovery_replay` checks that frame total and the current connection's
  remaining outbound frame/byte capacity in one queue lock (`WsSender::push_recovery_bundle` for
  WebSocket; polling counts frame bytes plus Base64-expanded attachment bytes). If the bundle does
  not fit, nothing is enqueued, the connection is not closed and `dropped_outbound` is not
  incremented; the client falls back to a fresh normal connection. `recovery_success` and
  `recovery_missed_packets` increment only after the whole bundle is enqueued, fixing the case
  where 1,025 small missed messages passed the 8 MiB byte budget, overflowed the 1,024-frame
  outbound queue, disconnected the client, yet were reported as recovered.
- **Redis reply-stream lifecycle.** `RedisStreamAdapter::connect_with_reply_stream_ttl` (default
  60 s in `connect`; `Duration::ZERO` disables expiry; Laravel env
  `SOCKETIO_REDIS_REPLY_STREAM_TTL_MS`, example env `REPLY_STREAM_TTL_MS`) refreshes
  `{stream}:replies:{node_id}` with `PEXPIRE` on every reply in the same Lua script as
  `XADD MAXLEN ~ 1000`; `RedisStreamAdapter::close` deletes this node's reply stream and removes
  it from `{stream}:nodes` during its bounded shutdown cleanup. Orphaned reply streams from
  crashed nodes/rolling deploys are reclaimed by the TTL.
- **Example shutdown hook.** `POST /admin/shutdown` closes the example server and its adapter so
  the cluster e2e can verify graceful reply-stream and node-registry cleanup.

### Changed

- **String-trailing events preserve the recovery cursor.** The official `socket.io-client` sets
  `_lastOffset` to the last argument whenever the wire event array ends in a string — including a
  payload like `"已读"` and events with no payload, where the event name is the trailing element.
  Direct `socket.emit` events and Redis `.local()` events (structured packets included) are not in
  recovery history; when recovery is enabled and the recipient socket knows a valid cursor, the
  server now appends that cursor as an extra trailing argument to such events. Numeric, object
  and binary trailing payloads are untouched; `emit_with_ack`/ACK events are not stamped because
  the client's ack callback occupies the trailing slot; `LocalAdapter` `.local()` broadcasts keep
  their real history offsets. Restored sockets seed their cursor from the last replayed packet (or
  the auth offset when nothing was missed), and live fan-out only advances a socket's cursor when
  the write actually entered its queue (volatile drops leave the cursor unchanged).
- **Redis RPC replies are deduplicated by node and kind.** `PendingRequest` accepts a reply only
  when `req` matches, `from` is an expected live node, `kind` is allowed for that request and the
  node has not answered yet. Duplicate, wrong-kind and unknown-node replies are discarded before
  the bounded reply channel, so a duplicate from Node A can no longer satisfy the reply count
  while Node C's valid reply is missed.
- **LocalAdapter recovery lookup probes the newest 128 entries first.** Short reconnects now find
  the anchor in the tail of the 10,000-entry history instead of scanning from the oldest entry
  while holding the history mutex; older anchors use a fallback scan over the remaining prefix.
  `HistoryEntry` stores its offset in an `Arc<String>` shared with replayed `EncodedPacket`
  metadata, avoiding a per-missed-row string allocation. Release microbenchmark: 0 missed
  14.239 µs → 0.347 µs (41×), 10 missed 14.312 µs → 0.691 µs (20.7×), 100 missed 15.039 µs →
  2.612 µs (5.8×); 5,000/9,999 missed are 24%/14% slower in memory because replayed packets now
  carry shared cursor metadata (measured in `docs/benchmarks.md`).
- **Redis missing-offset cleanup uses compare-and-delete.** When `restore_session` sees that the
  anchor offset is no longer in the stream, it deletes the stale session through the existing
  `CLAIM_SESSION_SCRIPT` (compare raw session bytes, then delete) instead of an unconditional
  `DEL`, avoiding deletion of a session concurrently updated by another reconnect.

### Fixed

- **Cluster `.local()` recovery test timing race.** `tests/e2e/cluster.mjs` disables official
  client auto-reconnect for the `.local()` recovery scenario and calls `socket.connect()` only
  after all offline broadcasts are sent, eliminating random backoff reconnects that occasionally
  delivered "offline" broadcasts while the client was already online (first-run 12/13 flake).
- **False recovery success metrics.** Over-budget replay falls back cleanly and no longer leaves
  `recovery_success` / `recovery_missed_packets` ahead of the actual enqueued replay.

### Tests

- New unit tests cover recent-window/old-anchor/boundary LocalAdapter lookups with shared offset
  metadata, all-or-nothing polling/WebSocket recovery bundles (frame budget, queue headroom,
  Base64 byte accounting, CONNECT frame inclusion, no close/drop on rejection), direct
  string/no-arg/numeric cursor stamping under both JSON and MessagePack framing, `PendingRequest`
  per-node/kind deduplication, reply-stream TTL defaults/Lua script assertions, and builder
  default/clamp limits.
- `tests/e2e/run.mjs` is 21/21: adds cursor preservation for Local `.local()`/direct events,
  10-message long-polling replay with metrics deltas, and the 1,025-message long-polling
  over-budget fallback (fresh connection stays online, no partial replay, no false metrics).
- `tests/e2e/cluster.mjs` is 15/15: adds cluster `.local()`/direct string and no-argument cursor
  preservation plus deterministic offline recovery, and reply-stream TTL expiry plus
  graceful-shutdown `DEL`/`ZREM` checks against real Redis.
- Verified Rust feature matrix (`default`, `redis-stream,msgpack`, `laravel`, all features) plus
  single-node e2e, Redis cluster (single and sharded streams), chaos, soak, msgpack, and benchmark
  matrix smoke.

### Upgrade notes

- Direct `socket.emit` and Redis `.local()` events that end in a string (or have no payload) may
  now carry one extra trailing recovery-offset argument when recovery is enabled and a valid
  cursor exists. Listeners that require exact payload arity should use object payloads
  (`{"text": "..."}`) or ignore the trailing offset; ACK events are unchanged.

## [0.1.4] - 2026-12-22

### Added

- **8 KiB WebSocket read buffer by default.** `ServerBuilder::ws_read_buffer_size` (default
  8192 bytes) configures `WebSocketUpgrade::read_buffer_size` per connection instead of
  tungstenite's 128 KiB default; it is independent of `max_payload`/`max_frame_size`, so large
  messages still work. In macOS ARM64 release runs this cut idle RSS from 145.2 MiB to 27.8 MiB
  at 1,000 connections (-80.9%) and from 692.1 / 574.8 MiB to 206.7 / 172.3 MiB at 10,000
  connections (~-70%). The Laravel integration reads `SOCKETIO_WS_READ_BUFFER_SIZE` and the
  `chat_server` example exposes `WS_READ_BUFFER_SIZE`.
- **Recovery history and replay byte budgets.** The local adapter bounds its recovery history by
  entries and logical bytes (`max_recovery_history_entries` default 10,000,
  `max_recovery_history_bytes` default 128 MiB), and `max_recovery_replay_bytes` (default 8 MiB)
  bounds the missed packets replayed to one recovered session across local and cluster adapters.
  Over-budget replays are rejected as a whole (normal reconnect, no partial replay) and do not
  consume the stored session. Laravel env: `SOCKETIO_MAX_RECOVERY_HISTORY_ENTRIES`,
  `SOCKETIO_MAX_RECOVERY_HISTORY_BYTES`, `SOCKETIO_MAX_RECOVERY_REPLAY_BYTES`.
- **Redis RPC backpressure.** Cluster request reply channels are bounded to the expected reply
  count, overflow/duplicate replies are dropped with `try_send`, and
  `ServerBuilder::max_pending_cluster_requests` (default 1024, Laravel env
  `SOCKETIO_MAX_PENDING_CLUSTER_REQUESTS`) rejects new requests beyond the pending limit instead
  of growing the request table without bound.
- **Per-shard stream lag.** `redis_stream_lag` is tracked per `consume_stream` shard and reported
  as the maximum across shards, so a lagging shard is not hidden by a caught-up one.
- **Production benchmark matrix and recovery scenario.** `tests/e2e/matrix.mjs`
  (`npm run test:matrix`) adds eight configurable scenarios (`idle`, `broadcast`, `rooms`,
  `binary`, `slow`, `cluster`, `reconnect`, `recovery`) with `smoke`/`full` profiles, JSON
  reporting and server RSS/CPU sampling. The `recovery` scenario drops clients, alternates
  normal and `.local()` broadcasts while they are offline, reconnects them to the other Redis
  node and verifies recovery, order/completeness, no duplicate/offline-local replay, restored
  rooms and metrics deltas; a replay-budget overflow subcase verifies fallback to fresh
  sessions. CI runs the smoke matrix.
- **Documentation.** `docs/benchmarks.md` records methodology, measured results and the
  evaluation of chunked large-room broadcast fan-out (not enabled; ordering caveat documented).

### Changed

- **`.local()` broadcasts and recovery cursors.** `.local()` now goes through the adapter instead
  of a synthetic `local-<millis>-<seq>` offset: `LocalAdapter` records `.local()` broadcasts in
  its real history and replays them with a valid offset; `RedisStreamAdapter` delivers `.local()`
  broadcasts only to currently connected local sockets without appending an offset, preserving
  the client's last valid cluster recovery cursor (they are not persisted in the stream and are
  not replayed).
- **Broadcast scratch releases sockets.** The thread-local broadcast target buffers are cleared
  after fan-out, releasing `Socket` references immediately for disconnected sockets while
  keeping the `Vec` allocation for reuse.
- **Redis recovery is non-destructive until validated.** Session restore reads with `GET`,
  validates the offset, scans the full replay and enforces the replay byte budget before claiming
  the session with an atomic compare-and-delete Lua script; the 200-page scan limit is verified
  for completeness (one extra probe) instead of reporting a truncated replay as success.

### Fixed

- **Benchmark matrix macOS CPU accounting.** `processStats` now reduces `ps -o time=` fields in
  base 60, so macOS `MM:SS.ss` output such as `0:00.14` is no longer parsed as 8.4 seconds.
- **Reconnect storm test coverage.** The matrix reconnect/recovery tests now exercise offline
  message replay with normal and `.local()` broadcasts and cross-node reconnects instead of
  only checking reconnect counts with zero missed packets.

### Tests

- New regression tests cover local history byte eviction, oversized single entries, replay
  budget rejection that preserves the session, `.local()` history replay, invalid offsets leaving
  the session intact, broadcast scratch releasing 100 socket weak references, new builder limits,
  bounded pending cluster requests with cancellation cleanup, and raw `XRANGE` entry counts.
- Single-node e2e (`tests/e2e/run.mjs`) and Redis cluster e2e (`tests/e2e/cluster.mjs`) add
  `.local()` broadcast recovery scenarios (18 and 13 scenarios respectively).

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

[0.1.6]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.5...v0.1.6
[0.1.3]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.2...v0.1.3
[0.1.2]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.1...v0.1.2
[0.1.1]: https://github.com/xuxiaoshuo/laravel-rust-socketio/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/xuxiaoshuo/laravel-rust-socketio/releases/tag/v0.1.0