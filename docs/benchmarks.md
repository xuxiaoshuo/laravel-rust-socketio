# Benchmark matrix

`tests/e2e/matrix.mjs` is the production-style load matrix for `laravel-socketio`. It uses the
same release `chat_server` example and official `socket.io-client` as the other e2e suites, writes
a machine-readable JSON report (default `tests/e2e/.matrix-results.json`) and exits non-zero on
any lost/duplicate/cross-room delivery, bad binary payload, failed recovery or unconsumed slow
client.

## Profiles and scenarios

| Scenario | What it measures | `smoke` defaults | `full` defaults |
| --- | --- | --- | --- |
| `idle` | Idle WebSocket connections, connect rate, RSS per connection | 200, 1000 | 10,000, 50,000, 100,000 |
| `broadcast` | Single-room fan-out, per-broadcast server duration, delivery p50/p99 | 500 clients × 5 rounds | 50,000 × 20 |
| `rooms` | Many rooms × clients per room, cross-talk check | 100 rooms × 10 clients × 2 rounds | 10,000 × 10 × 5 |
| `binary` | Binary broadcasts with payload integrity check | 20 clients × 3 rounds × 1 KiB/64 KiB/1 MiB | 100 × 5 × same sizes |
| `slow` | Long-polling clients that never poll hit `MAX_OUTBOUND_BYTES` while healthy WebSocket clients keep receiving | 90 healthy + 9 slow, 120 × 1 KiB messages, 64 KiB outbound cap | 900 + 90, 500 × 1 KiB, 64 KiB cap |
| `cluster` | Redis Streams cluster fan-out, stream lag and healthy-consumer behavior | 2/4 nodes × 25 clients × 3 rounds | 2/4/8 nodes × 500 clients × 10 rounds |
| `reconnect` | Simultaneous transport drop via `/admin/engine-close` + connection state recovery storm | 200 clients | 10,000 clients |
| `recovery` | Two Redis nodes: drop all clients, alternate normal and `.local()` broadcasts offline, reconnect to the other node and verify recovery, order, completeness, no duplicate/offline-local replay, room restoration and metrics; plus a replay-budget overflow subcase | 40 clients × 10 offline broadcasts; overflow: 10 clients × 12 × 512 B vs 4 KiB budget | 1,000 clients × 100 offline broadcasts; overflow: 40 clients × 30 × 512 B vs 4 KiB budget |

The harness records server RSS and CPU from the child process, WebSocket connect time, throughput,
one-way client delivery latency percentiles (high-resolution monotonic clock in the Node process,
because `Date.now()` on Windows is quantized to ~15 ms), per-round latency, server-side
`broadcast_duration_seconds` averages and the new v0.1.3 counters (`recovery_success`,
`recovery_missed_packets`, `outbound_queue_bytes`, `redis_stream_lag`, `dropped_outbound`, ...).

```bash
cargo build --release --features redis-stream --example chat_server
cd tests/e2e
npm install
npm run test:matrix                  # smoke profile, all eight scenarios
MATRIX_PROFILE=full npm run test:matrix
MATRIX_SCENARIOS=idle,broadcast MATRIX_IDLE_COUNTS=10000 MATRIX_BROADCAST_CLIENTS=5000 MATRIX_BROADCAST_ROUNDS=10 npm run test:matrix
```

Useful environment knobs: `MATRIX_PROFILE=smoke|full`, `MATRIX_SCENARIOS=...`, `MATRIX_OUTPUT`,
`MATRIX_PORT_BASE`, `MATRIX_CONNECT_CONCURRENCY`, `MATRIX_CONNECT_TIMEOUT_MS`, `CHAT_SERVER`,
`REDIS_SERVER`; plus the per-scenario variables listed in the script header
(`MATRIX_IDLE_COUNTS`, `MATRIX_BROADCAST_*`, `MATRIX_ROOMS`, `MATRIX_ROOM_*`, `MATRIX_BINARY_*`,
`MATRIX_SLOW_*`, `MATRIX_CLUSTER_*`, `MATRIX_RECONNECT_CLIENTS`, `MATRIX_RECOVERY_CLIENTS`,
`MATRIX_RECOVERY_OFFLINE_BROADCASTS`, `MATRIX_RECOVERY_BUDGET_CLIENTS`,
`MATRIX_RECOVERY_BUDGET_MESSAGES`, `MATRIX_RECOVERY_BUDGET_PAYLOAD_BYTES`,
`MATRIX_RECOVERY_REPLAY_BUDGET_BYTES`).

CPU time parsing on macOS uses base-60 reduction over `ps -o time=` fields, so values like
`0:00.14` are accounted as 0.14 s (not 8.4 s) alongside Linux `[HH:]MM:SS` output.

The `full` profile intentionally targets 100k connections / 10k rooms × 10 and should run on a
dedicated load-generator host (raise Node's old-space heap and file-descriptor limits). A single
Node process acting as both client generator and collector is the bottleneck long before the
server is at the scales measured below; the server-side `server_broadcast_avg_ms`, RSS and CPU
columns are the useful server numbers, while client delivery p99 is a lower bound on capacity.

## Results — Windows desktop, 2026-12-22 (v0.1.3)

Environment: Windows desktop, 12 logical CPUs, 32 GB RAM, Node v22.23.2, cargo 1.100.1, release
`chat_server`, Redis 5.0.14.1 (Laragon) for cluster scenarios, loopback network, single Node load
generator. Absolute values are machine-dependent. The v0.1.3 smoke profile passed 7/7 scenarios
(seven scenarios existed before `recovery` was added); all targeted runs below passed with 0
missing and 0 duplicate deliveries.

### Idle connections

| Connections | Connect rate | Server RSS | RSS / connection | Result |
| ---: | ---: | ---: | ---: | --- |
| 200 | 612/s | 40.3 MiB | 206.4 KiB | 200 active |
| 1,000 | 722/s | 151.9 MiB | 155.5 KiB | 1,000 active |
| 2,000 | 665/s | 290.7 MiB | 148.8 KiB | 2,000 active |
| 5,000 | 639/s | 707.4 MiB | 144.9 KiB | 5,000 active |
| 10,000 | 446/s | 1,400.6 MiB | 143.4 KiB | 10,000 active |

Connect rate declines at 10k because the single Node process spends most of its time in client
handshakes; server CPU was 5.7 s over the 22 s connect window.

### Single-room broadcast

| Clients × rounds | Server fan-out avg | Delivery p50 / p99 | Client-observed throughput | Server RSS |
| --- | ---: | ---: | ---: | ---: |
| 500 × 5 | 0.268 ms | 12.7 / 31.6 ms | 21,548 deliveries/s | 83.4 MiB |
| 5,000 × 10 | 5.850 ms | 142.3 / 272.0 ms | 18,862 deliveries/s | 711.3 MiB |
| 10,000 × 5 | 10.321 ms | 554.7 / 1,068.1 ms | 9,278 deliveries/s | 1,400.1 MiB |

At 10,000 clients the server-side fan-out loop is ~10.3 ms (about 1.0 µs per targeted socket) for
50,000 total deliveries; the 1.07 s p99 is the single Node process consuming 10k sockets, not the
Rust fan-out path.

### Many rooms

1,000 rooms × 10 clients × 2 rounds: 20,000 expected/delivered, 0 missing, 0 duplicates, 0
cross-room deliveries. Server per-room broadcast average was 0.008 ms; client delivery p99 was
172 ms; server RSS 1,400 MiB. Round wall time was 1.81 s because the admin HTTP driver posts 1,000
broadcast requests per round; that is test-harness overhead, not fan-out cost.

### Binary payloads

100 clients × 5 rounds per size, 500 deliveries each, payload verified at first/last byte:

| Payload | Delivered | Bad payloads | Throughput (client-observed) | Delivery p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 500 | 0 | 3.69 MiB/s | 23.1 ms |
| 64 KiB | 500 | 0 | 158.74 MiB/s | 37.1 ms |
| 1 MiB | 500 | 0 | 703.09 MiB/s | 171.6 ms |

`outbound_queue_bytes` returned to 0 and no sockets were dropped.

### Slow clients

900 healthy WebSocket clients + 90 raw long-polling clients that never poll; 500 messages × 1 KiB;
`MAX_OUTBOUND_BYTES=65536`:

- 450,000/450,000 healthy deliveries, 0 missing, 0 duplicates, delivery p99 30.4 ms.
- `dropped_outbound` +90 (exactly one drop per slow client), 90 slow sockets closed, healthy
  sockets unaffected, `outbound_queue_bytes` back to 0.
- Elapsed 10.3 s, server RSS 143.8 MiB.

### Redis Streams cluster

| Nodes | Clients | Rounds | Delivered | Delivery p99 | Round p99 | `cluster_received` | Redis lag max | Redis errors |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 400 | 5 | 2,000 | 28.5 ms | 46.4 ms | 5 | 0 ms | 0 |
| 4 | 800 | 5 | 4,000 | 44.2 ms | 62.6 ms | 15 | 1 ms | 0 |
| 8 | 1,600 | 5 | 8,000 | 64.0 ms | 68.1 ms | 35 | 6 ms | 0 |

`cluster_received` matches `rounds × (nodes − 1)` for every topology, confirming every remote
consumer saw the stream entries and that the default broadcast path works across 8 nodes.
`node_events_emitted_delta` matched expected deliveries on every run.

Existing `chaos.mjs` remains the outage test (Redis killed/restarted under traffic); matrix covers
healthy multi-node fan-out only.

### Reconnect / connection-state recovery storm

All clients are dropped simultaneously via `POST /admin/engine-close`, then reconnect with the
official client's recovery state; `RECOVERY_MS=60000`, reconnect delay 500–1000 ms.

| Clients | Wall time to all reconnected | Recovered | `recovery_success` | Missed packets |
| ---: | ---: | ---: | ---: | ---: |
| 200 | 0.92 s | 200/200 | +200 | 0 |
| 5,000 | 14.54 s | 5,000/5,000 | +5,000 | 0 |
| 10,000 | 47.08 s | 10,000/10,000 | +10,000 | 0 |

`reconnect_ms` includes issuing 10k sequential-in-batches admin HTTP close requests and the 500 ms
client reconnect delay, so it is an end-to-end storm measurement rather than pure server restore
latency. Server RSS stayed at 1,508 MiB after the 10k storm.

## Results — macOS ARM64, 2026-12-22 (v0.1.4)

Environment: macOS ARM64, 16 GB RAM, Node v22.23.2, cargo 1.100.0, release `chat_server`,
Redis 7.4.12 (Docker `redis:7-alpine`) for cluster/recovery scenarios, loopback, single Node load
generator. The read-buffer comparison (first table) was run in an isolated temporary copy before
the option was landed; the rest uses the final v0.1.4 build.

### WebSocket read buffer: 8 KiB vs tungstenite default 128 KiB

Idle connections measured with `matrix.mjs` (`idle` scenario), two runs per size:

| Idle connections | Default RSS (128 KiB buffer) | 8 KiB buffer RSS | Reduction |
| ---: | ---: | ---: | ---: |
| 1,000 (run 1) | 145.2 MiB | 27.8 MiB | 80.9% |
| 1,000 (run 2) | 145.3 MiB | 27.3 MiB | 81.2% |
| 10,000 (run 1) | 692.1 MiB | 206.7 MiB | 70.1% |
| 10,000 (run 2) | 574.8 MiB | 172.3 MiB | 70.0% |

Binary echo round-trip latency (client uploads a binary message, server reverses and returns it)
showed no regression: 1 KiB 0.111 → 0.086 ms p50, 64 KiB 0.242 → 0.234 ms p50, 960 KiB
1.573 → 1.643 ms p50, with byte-for-byte payload verification.

In the final v0.1.4 macOS release smoke run, idle RSS was 13.3 MiB for 200 connections
(68.1 KiB/connection incl. fixed process overhead) and 29.1 MiB for 1,000 connections
(29.8 KiB/connection), with server CPU 0.03 s / 0.11 s for the connect phases (after the base-60
`ps` CPU parsing fix).

### Cross-node offline replay (`recovery`, `full` profile)

Two Redis nodes, 1,000 official clients, all dropped via `/admin/engine-close`, then 100 offline
broadcasts alternating normal cluster broadcasts (50) and `.local()` (50), reconnecting every
client to the other node with the same client instance and recovery credentials:

| Metric | Result |
| --- | ---: |
| Clients recovered | 1,000 / 1,000 (`recovery_success` +1,000) |
| Missed packets replayed | 50,000 (`recovery_missed_packets` +50,000 = 1,000 × 50 normal) |
| Delivered offline messages / missing / duplicates | 50,000 / 0 / 0 |
| Offline `.local()` broadcasts replayed | 0 (correct: only online local delivery of 1 per node) |
| Room membership restored | yes (post-recovery room broadcast reached all 1,000) |
| `reconnect_and_replay_ms` (manual reconnect + replay) | 910.3 ms |
| Scenario elapsed | 4.99 s |

Replay-budget overflow subcase (40 clients, 30 × 512 B offline broadcasts, 4 KiB replay budget):
0 recovered, 40 fallback normal reconnects, 0 partial replay delivered, room not restored,
`recovery_success` / `recovery_missed_packets` deltas 0.

### Smoke profile (all 8 scenarios)

8/8 scenarios passed with 0 missing/duplicate deliveries. Selected results:

| Scenario | Result |
| --- | --- |
| `broadcast` | 500 clients × 5 rounds: 2,500/2,500 delivered, server fan-out avg 0.264 ms, delivery p99 6.1 ms, RSS 19.7 MiB |
| `rooms` | 100 rooms × 10 clients × 2 rounds: 2,000/2,000 delivered, 0 cross-talk, server avg 0.009 ms, p99 17.4 ms, RSS 31.1 MiB |
| `binary` | 20 clients × 3 rounds × 1 KiB/64 KiB/1 MiB: 0 bad payloads, p99 3.1 / 4.7 / 22.3 ms, RSS 41.5 MiB |
| `slow` | 90 healthy + 9 slow, 120 × 1 KiB: 10,800/10,800 healthy deliveries, 9/9 slow sockets dropped, p99 3.7 ms, RSS 10.8 MiB |
| `cluster` | 2 nodes × 50 clients: 150/150 delivered, Redis lag max 2 ms; 4 nodes × 100 clients: 300/300 delivered, lag max 2 ms, 0 Redis errors |
| `reconnect` | 200/200 recovered, `recovery_success` +200, missed packets 0, 0.80 s, RSS 17.7 MiB, CPU 0.09 s |
| `recovery` (smoke) | 40 clients × 10 offline broadcasts: 200/200 delivered, 0 missing/duplicates, 40 recovered, room restored, 251 ms; budget overflow: 0 recovered, 10 fallback normal reconnects |

## Results — macOS ARM64, 2026-12-22 (v0.1.5)

Environment: macOS ARM64, Node v22.23.2, cargo 1.100.0, release `chat_server`, loopback.
The v0.1.5 performance target was the LocalAdapter recovery offset lookup: `restore_session` used
to scan the entire history from the oldest entry while holding the history mutex, even when a
short disconnect only missed the tail. The lookup now probes the newest 128 entries backwards
first and falls back to the older prefix for anchors outside that window. In addition, each
`HistoryEntry` keeps its offset in a shared `Arc<String>` so replayed `EncodedPacket`s share the
offset metadata without allocating a new string per missed row.

Microbenchmark method matches the v0.1.4 review: history fixed at 10,000 entries, each batch
persists an in-memory session, restores it, checks the missed count and releases the result;
5 batches per scenario, median of per-batch average latency reported in microseconds. Baseline
numbers are from the review's Release run on commit `b01f79f` (the same logic before the 128-entry
probe); v0.1.5 numbers were measured with the release test on the final implementation (including
per-packet recovery-offset metadata needed to advance the restored client cursor).

| Missed offline messages | Baseline b01f79f | v0.1.5 | Change |
| ---: | ---: | ---: | ---: |
| 0 | 14.239 µs | 0.347 µs | 41.0× faster |
| 10 | 14.312 µs | 0.691 µs | 20.7× faster |
| 100 | 15.039 µs | 2.612 µs | 5.8× faster |
| 5,000 | 67.679 µs | 88.998 µs | 24% slower |
| 9,999 | 167.121 µs | 194.048 µs | 14% slower |

Short reconnects — the overwhelmingly common case, where the client missed only the tail — avoid
almost the entire scan and restore in sub-microsecond to low-microsecond time in memory. Long
replays pay a few nanoseconds per missed packet for the shared offset metadata (without the
`Arc<String>` sharing the same benchmark measured ~211 µs at 5,000 missed, so sharing removes
most of that allocation cost); total wall time for replaying 5,000 messages is dominated by
encoding/network delivery, not this lookup.

Recovery reliability coverage added in v0.1.5 (see `tests/e2e/run.mjs` and
`tests/e2e/cluster.mjs`): string/no-argument trailing payloads on direct `socket.emit` and Redis
`.local()` events preserve the official client's cursor; 10 missed messages replay on
long-polling with exact `recovery_success` / `recovery_missed_packets` deltas; 1,025 small missed
messages (which fit the 8 MiB byte budget but exceed the 1,024-frame replay/outbound budget)
fall back to a fresh normal connection with zero `dropped_outbound`, zero false
`recovery_success`, and a healthy connection afterwards; Redis reply streams carry a refreshed
TTL, expire when abandoned, and are deleted on graceful shutdown.

## Large-room broadcast chunking evaluation

The review proposed chunking large room fan-out in 1,024-socket batches with
`tokio::task::yield_now().await` between chunks. Measured server-side fan-out is 10.3 ms for 10k
targets (linear estimate ~50 ms at 50k, ~100 ms at 100k), while the end-to-end client bottleneck
is already ~1 s p99 at 10k from a single Node generator. Chunked yielding would not reduce total
fan-out work and has a correctness cost: yielding mid-broadcast lets another concurrent broadcast
on the same worker interleave and deliver to some sockets before the first broadcast finishes,
breaking consistent per-socket ordering unless broadcasts are additionally serialized through a
dedicated ordered dispatcher. Based on the current data this is **not enabled in v0.1.4**; the
synchronous fast path stays unchanged. Revisit it only when a dedicated multi-generator load test
shows sustained 50k+ single-room fan-out and worker starvation in production traces.

## Not covered by this laptop run

- `full` profile at 50k/100k idle connections, 50k single-room broadcast, and 10k rooms × 10
  (=100k sockets): the single Node generator runs out of event-loop headroom and ephemeral ports
  before the Rust server is saturated. Use the existing `full` profile knobs on a dedicated load
  generator.
- 24-hour continuous soak: `tests/e2e/soak.mjs` is the repeatable soak harness; matrix is a
  multi-scenario benchmark matrix intended for pre-release runs.
- Real Redis outage recovery under matrix load: covered separately by `tests/e2e/chaos.mjs`.
- Multi-node reconnect-storm behavior with the v0.1.9 shared first-page `XRANGE` cache is not
  separately benchmarked in this laptop matrix (unit tests cover cache reuse, expiry and budget
  enforcement, and the cluster e2e suite exercises recovery); re-run the full-profile recovery
  scenario when validating much larger multi-node reconnect storms.
- The v0.1.10 optional `http-compression` long-polling path, the `mimalloc` feature and
  `ws_write_buffer_size=4KiB` are not benchmarked in this laptop run; the measurements above use
  the default system allocator and default 8 KiB write buffer.

## Deployment and runtime tuning (v0.1.10)

These settings are production levers rather than benchmark results, chosen from the measurements
in this document and the per-connection memory profile:

| Lever | Recommendation | Effect |
| --- | --- | --- |
| Release profile | `lto = "thin"`, `codegen-units = 1` | Lets the encoder, packet parser and fan-out paths inline across crates; expect a slower link for a modest throughput gain. `lto = "fat"` if build time is not a concern. |
| Allocator | `mimalloc` feature + `#[global_allocator]` (or `tikv-jemallocator`) | Reduces allocator contention on many-core hosts with high connect/disconnect and broadcast rates. The crate defaults to the system allocator. |
| Handshake headers | `SOCKETIO_HANDSHAKE_HEADERS=common` or `none` | Drops unused header copies per handshake/socket; `all` is the default. |
| WebSocket write buffer | `SOCKETIO_WS_WRITE_BUFFER_SIZE=4096` | The default is 8 KiB; 4 KiB matches the small/medium frame working set while large frames still grow as needed. Keep the read buffer at its 8 KiB default unless frames are consistently large. |
| Long-polling compression | `http-compression` feature, `SOCKETIO_HTTP_COMPRESSION=true` (default when compiled) | Gzip/deflate bodies ≥ 1 KiB at the fast level after `Accept-Encoding` negotiation. Since v0.1.11 negotiation is skipped for smaller frames and the compressor streams/output buffer are reused per thread. Use exactly one compression layer: disable `SOCKETIO_HTTP_COMPRESSION` when a reverse proxy/CDN already gzips `/socket.io` polling, or disable proxy gzip for that path. |
| Redis Streams | Default ordered prefetch (`STREAM_PREFETCH_BATCHES = 2`) | Reader and local fan-out overlap while preserving per-shard order; no tuning required. Keep `stream_count > 1` when one namespace would dominate a single stream. |

WebSocket frames are not compressed by the crate (tungstenite does not enable
`permessage-deflate`); enable compression at the proxy only when the client/server CPU budget
allows it.
