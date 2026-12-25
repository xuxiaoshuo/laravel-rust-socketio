# Redis Streams cluster adapter

`RedisStreamAdapter` makes several `laravel-socketio` nodes behave as one Socket.IO cluster.
Everything that crosses a node boundary goes through **Redis Streams** — there is no Redis
Pub/Sub, no keyspace notifications and no client-side sharding logic.

## Why Redis Streams

- **One ordered log that is also the recovery history.** Every cluster broadcast is an entry
  in a single stream; its entry id (`<ms>-<seq>`) is used as the connection-state-recovery
  offset, so `restore_session` can replay missed broadcasts with a plain `XRANGE`.
- **Consumer cursor per node.** Each node remembers the last entry id it processed, so a
  short Redis outage does not lose broadcasts: the node resumes from where it stopped.
- **No pub/sub semantics needed.** Fan-out is just "every node reads the same stream".
- Works with Redis 5.0 (no `GETDEL`, no exclusive `XRANGE` ranges, only `XADD`, `XREAD`,
  `XRANGE`, `ZADD`/`ZREMRANGEBYSCORE`/`ZRANGEBYSCORE`, `SET ... PX`, `TIME`, `MULTI/EXEC` and
  `EVAL` Lua scripts).

## Redis key layout

| Key | Type | Purpose |
| --- | --- | --- |
| `{stream}` (or `{stream}-0` … `{stream}-{N-1}` when `stream_count > 1`) | Stream | Cluster log. Every node `XADD … MAXLEN ~ {max_len} * op <op> u <uid> [nsp <nsp>] [f <frame> \| fb <msgpack bytes>] [a0 <bytes> a1 <bytes> …] m <json>` and every node consumes each shard with `XREAD COUNT … BLOCK … STREAMS {shard} <last_id>`. Namespaces are assigned to a shard by FNV-1a hash (`stream_for_nsp`); with `stream_count = 1` the original `stream_name` is used unchanged. Each shard has its own `consume_stream` task. Broadcasts carry the pre-encoded Engine.IO text frame (including the leading `4`) in the raw `f` field (MessagePack builds write binary frames to `fb`) and binary attachments as raw `a0`, `a1`… bytes; `m` holds only small routing metadata (`{"flags":…}`, `{}` for default flags) and is written **last** so consumers can reject an entry from the fields before ever reading `m`. `op`, `u` and `nsp` let consumers drop their own broadcasts, their own `se`/`sea` emits and unknown operations without converting or parsing anything. With `only_plaintext = true`, `a*` attachment fields are not written and binary broadcasts are rejected. |
| `{stream}:replies:{node_id}` | Stream | Per-node reply stream for request/response operations. Replies carry `req` (request id), `from` (node id), `kind` (`ack`, `fetch`, `server_ack`, `server_timeout`) and payload. Trimmed with `MAXLEN ~ 1000` and refreshed with `PEXPIRE` (reply-stream TTL, default 60 s via `connect_with_reply_stream_ttl`; `Duration::ZERO` disables expiry) on every write through one `EVAL XADD` Lua round trip. Graceful `close()` deletes the stream and removes the node from `{stream}:nodes`; the TTL reclaims streams left behind by crashed nodes (frequent deploys/container rollouts). |
| `{stream}:nodes` | Sorted set | Live node registry: member = node id, score = last heartbeat in Redis server time (ms). A node with `score < now - node_ttl` is considered gone; the heartbeat task refreshes it every `heartbeat_interval`. |
| `{session_key_prefix}{pid}` | String + TTL | Connection-state-recovery session (`StoredSession { sid, rooms, data }`, raw JSON bytes, no base64), written with `SET … PX <max_disconnection_duration>`. Reading also accepts the legacy base64 format. Restore pipelines `GET` with the first `XRANGE` page (or serves a short-lived shared parsed first page and pipelines `GET` + anchor probe + delta `XRANGE`), validates the anchor row and replays before claiming the session with a compare-and-delete `EVAL` Lua script, so a transient scan failure or an over-budget replay does not consume the session and concurrent restores still claim it only once. |

`node_id` is a random 12-character id generated when the adapter connects.

## Message format

Stream entry fields for a new broadcast (`op = "b"`):

```text
op b
u <publishing node id>
nsp /
f 42["room-message",{"text":"hi"},"1700000000000-0"]   # only for op = b: pre-encoded Engine.IO text frame
a0 <raw bytes>                                         # optional binary attachments, raw bytes (no base64)
m {"flags":{"rooms":["room 1"]}}                        # small routing metadata only; {} when all flags are default
```

With the `msgpack` feature the frame field is `fb` instead of `f` and holds the raw
MessagePack packet bytes (attachments are embedded in the MessagePack payload, so no `a*`
fields are written). Consumers accept both `f` and `fb` regardless of the build feature so mixed
deployments keep working during a rolling upgrade.

The frame in `f` is the complete Engine.IO text frame that clients receive (Socket.IO packet
serialized in place from the `Arg` values, with the leading Engine.IO `4`, and the recovery
offset appended at encode time). Attachments in `a0`, `a1`… stay raw bytes and are re-attached
without decoding. `BroadcastWireRef` serializes only `{"flags": …}`: `uid`, `op` and `nsp` are
not duplicated, default flags serialize to `{}`, and `local: false` / `volatile: false` are
omitted. The publishing node delivers the same encoded frame locally right after `XADD`
(splicing the stream entry id into the frame when recovery is enabled) and ignores its own entry
on the consumer loop.

`ClusterMessage` (the compact JSON in `m`) is still used for request/response operations and
for pre-frame legacy broadcasts:

```json
{
  "uid": "<publishing node id>",
  "op": "ba | f | j | l | d | se | sea",
  "nsp": "/",
  "req": "<request id, for request/response ops>",
  "flags": { "rooms": ["room-1"], "except": [], "except_socket": null, "local": false, "volatile": false, "timeout_ms": null },
  "packet": { "t": 2, "nsp": "/", "data": ["event", "arg"], "id": null, "bin": 0 },
  "rooms": ["vip"],
  "close": false,
  "event": "cluster-ping",
  "args": ["hello"],
  "timeout_ms": 5000
}
```

`packet.bin` is the number of binary attachments; the attachments themselves live in the entry's
`a0`, `a1`… fields and are only re-attached when the packet is decoded (`into_packet` validates
that the count matches). `packet` is omitted for new `op = "b"` entries; `ba` still carries it
because each node must deliver the packet locally with an acknowledgement id.

### Consumer parsing and legacy compatibility

Producer entries use `ClusterMessageRef` / `WirePacketRef` for request/response operations so
the packet's JSON tree is not cloned.

On the consumer side, `parse_entries_filtered` reads the fields of each entry keeping the raw
`redis::Value`s for `op`, `nsp`, `u`, `m`, `f` and `a*`. Field names are matched as bytes
(`b"m"`, `b"op"`, `b"nsp"`, `b"u"`, `b"f"`, `b"a0"`…), so no temporary `String` is allocated
per field and field order does not matter. A predicate runs on the routing fields before any
payload materialization; accepted entries also keep `op`/`uid`/`nsp` as raw values (borrowed
as `&str` only through accessors) so routing fields are never converted to owned `String`s:

- the cluster consumer uses `stream_accepts`: entries with `op = "b"` and `u = <own node id>`
  are dropped (already delivered locally right after `XADD`), `se`/`sea` published by this node
  are dropped, and unknown ops are logged at debug level and ignored;
- recovery replay uses `meta.op == "b" && meta.nsp == <nsp>`, so unrelated operations and other
  namespaces are discarded before `f`/`m`/attachments are converted or parsed.

Rejected entries never run UTF-8 conversion on `m`/`f` and never copy attachments into `Bytes`.
Because `m` is the last field, a rejected entry typically stops mattering after the first few
fields rather than hashing/reading its whole payload. For accepted `op = "b"` entries carrying
`f`, the consumer decodes only `BroadcastMeta { flags }` from `m` (ignoring `uid`, `op`, `nsp`,
`packet`, `args`, …) and takes routing fields from the stream entry itself; the full
`ClusterMessage` is parsed only for request/response operations and pre-frame legacy broadcasts.
The stream consumer also moves each entry id into `last_id` instead of cloning it per message,
reserves capacity for the entries in each XREAD reply before collecting them,
and `a0`/`a1` attachment field names use static strings (only `a2+` format a name).

Backward compatibility: entries written by older versions (structured `packet` in `m`, no `f`,
any field order, optionally no `u`) are still consumed through a fallback path on the consumer
and during recovery. Mixed-version rolling upgrades should be done by upgrading nodes promptly:
an older binary cannot apply new `f`-only broadcasts because it expects `packet` inside `m`.

| `op` | Issued by | Handling on every node (including the publisher) |
| --- | --- | --- |
| `b` broadcast | `emit` | Apply locally to matching sockets. The publishing node `XADD`s the pre-encoded frame in `f` and applies it **directly right after `XADD`** (with the new entry id spliced into the frame as recovery offset when recovery is enabled) instead of waiting for its own consumer loop, which skips entries whose `uid` equals its own node id. Other nodes hand the `f` frame straight to their local fan-out and splice the entry id into it when recovery is enabled; no JSON payload parsing or `Packet` rebuild happens on this path. |
| `ba` broadcast with ack | `emit_with_ack` | Deliver to local matching sockets, wait for their acks (up to `timeout_ms`), send one reply (`ack: AckResponses`) to `{stream}:replies:{uid}`. The requester expects one reply from every live node (from `{stream}:nodes`, including itself). Runs in its own task, so a slow client acknowledgement never stalls the stream consumer. If the node has **no** matching local target (checked without encoding the packet), it replies immediately with an empty `AckResponses` — useful when most nodes do not host any member of the target room. |
| `f` fetchSockets | `fetch_sockets` | Reply with the local matching sockets (`id`, `rooms`, `data`, `handshake`). The reply (`XADD` to the requester's reply stream) is sent from a detached task so the consumer loop never blocks on Redis. |
| `j` socketsJoin / `l` socketsLeave | `sockets_join` / `sockets_leave` | Apply to local matching sockets. |
| `d` disconnectSockets | `disconnect_sockets` | Disconnect local matching sockets (`close` closes the Engine.IO connection as well). Each socket is disconnected concurrently (recovery persistence may mean one Redis round trip per socket) in a detached task, so the consumer loop is not blocked. |
| `se` serverSideEmit | `server_side_emit` | Run local `on_server_event` listeners — skipped on the publishing node (`uid`), because `serverSideEmit` targets *other* nodes. |
| `sea` serverSideEmitWithAck | `server_side_emit_with_ack` | Other nodes run their listeners with an `Ack`, reply with `server_ack` (response args) or `server_timeout` after `timeout_ms`. The requester expects one reply per other live node. |

`flags.local` operations never touch Redis: they are applied to the local node only. When
connection state recovery is enabled, local broadcasts have no entry in the shared stream/history
and are not replayed after reconnect. They **do not append a fake/synthetic offset** (that would
make the next restore fail). Instead, for events whose wire payload ends in a string — including
no-argument events, where the event name is the last element of the wire array — each local
recipient's own last valid cluster recovery offset is appended as an extra trailing argument
(`ServerInner::local_broadcast_event_in` / `local_broadcast_packet` stamp per-socket copies and
share copies between sockets at the same cursor). Numeric, object and binary trailing payloads
are left untouched, and events with an ACK id are not stamped because the official client appends
its ack callback as the trailing argument. This keeps the official `socket.io-client`'s
`socket._lastOffset` from being overwritten by user payloads (for example a chat message
`"已读"`) while still never persisting local events. Direct `socket.emit(...)` applies the same
rule when the socket has a valid cursor; local delivery is also skipped when the socket's outbound
queue is volatile and busy, so the cursor only advances for events actually enqueued.

### Request / response flow

1. The requester registers an in-memory `pending[req] = PendingRequest` holding a bounded
   `mpsc::Sender` (capacity = expected node count), the expected node-id set, the allowed reply
   kinds and an `answered` set. New requests beyond
   `ServerBuilder::max_pending_cluster_requests` (default 1024) fail immediately with an adapter
   error.
2. It `XADD`s the message to `{stream}` and waits until it has one **valid** reply from every
   expected live node, or the timeout (`timeout + 2s` for ack-based ops) expires. A reply is
   accepted only when `req` matches, `from` is one of the expected nodes, `kind` is allowed for
   that request (`ack`, `fetch`, or `server_ack`/`server_timeout`) and that node has not answered
   yet. Duplicate replies, wrong-kind replies and unknown-node replies are dropped before entering
   the bounded channel (`try_send`), so a duplicate from Node A can no longer satisfy the count
   and cause Node C's normal reply to be missed.
3. Each node's reply consumer reads its own `{stream}:replies:{node_id}` stream with
   `XREAD BLOCK`, parses the `ReplyMessage` and calls `PendingRequest::accept` under the pending
   table lock if the request is still pending (late replies are dropped). The stream is written
   with `XADD MAXLEN ~ 1000` and `PEXPIRE` (configured reply-stream TTL) in one Lua call, refreshed on each
   reply; `close()` deletes it eagerly and the TTL handles crashed nodes.
4. Nodes that did not answer within the window are reported as timed-out:
   `Error::AckTimeout { responses, timed_out }` for broadcast-with-ack and
   `serverSideEmitWithAck`; `fetchSockets` returns the replies it got and logs a warning.

## Connection state recovery across nodes

- On a recoverable disconnect (`transport close`, `ping timeout`) the node that owned the socket
  stores `StoredSession` under `{session_key_prefix}{pid}` with a TTL equal to
  `max_disconnection_duration`.
- A reconnecting client may land on **any** node: `restore_session(pid, offset, nsp)` reads
  the session and the first stream page in one pipeline (`GET` + `XRANGE {stream} <offset> +
  COUNT page+1`) without deleting the session yet, and requires the first raw stream id to equal
  the requested offset (the stream is trimmed approximately, so old offsets can disappear). A
  missing or mismatched offset cleans up the stale session with the same compare-and-delete
  `CLAIM_SESSION_SCRIPT` used for a successful restore instead of an unconditional `DEL`, so a
  concurrent restore/update of that session cannot be deleted out from under another reconnect.
  The anchor row itself is skipped and the missed replay covers every subsequent
  `op = "b"` entry for the same namespace whose broadcast flags match the restored rooms
  (`recovery_matches`, which scans the small restored room slice directly without cloning it
  into a temporary set). Entries are pre-filtered on the raw `op` / `nsp` fields
  (`parse_entries_filtered`) so other operations, other namespaces and their attachments are
  never materialized. New entries decode only the broadcast flags (`BroadcastMeta`) from `m`,
  replay the `f` frame directly with the stream id spliced in (`append_offset_to_frame`, no JSON
  decoding or rebuild) and their raw `a*` attachments; legacy entries fall back to decoding the
  structured packet from `m` and encoding it with the entry id. Missing `flags` (the compact
  encoding for default broadcasts) are treated as `BroadcastFlags::default()`, so default
  broadcasts replay just like live delivery. Scan pages advance by the raw `XRANGE` last id and
  never stop early when a page contains only other namespaces or non-broadcast ops; the raw
  entry count (`ParsedBatch::raw_entries`) also detects the end of the stream without an extra
  round trip. Each replayed packet is an `EncodedPacket` that is delivered straight to the
  restored session. Only after the full replay is validated within budget is the session
  claimed with an atomic compare-and-delete Lua script (`CLAIM_SESSION_SCRIPT`), preserving
  single-use semantics across concurrent reconnect attempts. The node registry key and this
  node's reply stream key are formatted once at connect.
- Replay pages are `read_count.clamp(500, 2_000)` entries and the page budget is derived from
  the configured history `max_len` plus guard pages instead of a fixed 200-page ceiling. If the
  budget runs out, the adapter probes one more entry at the raw cursor and only succeeds when the
  stream is confirmed exhausted; otherwise recovery returns `None` rather than a truncated replay.
  Replay is also bounded by logical bytes (`ServerBuilder::max_recovery_replay_bytes`, default
  8 MiB); when the missed replay exceeds the budget, recovery returns `None` so the client falls
  back to a normal reconnect. The session is only consumed after a complete, within-budget replay
  was built.
- **Shared first-page cache for reconnect storms.** The adapter keeps a bounded short-lived
  (750 ms TTL, at most 128 entries / 8 MiB payload bytes) cache of parsed first recovery pages
  keyed by `(stream, nsp, offset)`. Concurrent cache misses for the same key coalesce behind a
  sharded async lock (64 shards): one leader runs the `GET` + first-page `XRANGE` pipeline,
  parses/stamps the page once and publishes it, while waiters re-check the cache instead of
  issuing duplicate heavy `XRANGE` reads. Cached entries store offset-stamped `EncodedPacket`
  handles shared across reconnects; each session still filters them by its own restored rooms
  and session id (`recovery_matches`) and enforces its own replay byte budget. Cache hits run
  `GET` + `XRANGE stream <offset> <offset> COUNT 1` (anchor existence probe) + `XRANGE stream
  <cached cursor> + COUNT page` in one pipeline, so entries appended after the page was cached
  are always fetched and trimmed anchors still reject stale sessions. Session reading and the
  final compare-and-delete claim remain per-request and atomic.
- After the adapter returns the restored session, the server preflights the complete replay
  bundle (`CONNECT` + missed frames + binary attachments) against
  `ServerBuilder::max_recovery_replay_packets` (default 1024) and the connection's remaining
  outbound frame/byte capacity in one queue lock (`EngineSession::enqueue_recovery_replay`,
  polling bytes counted after Base64 expansion). If it does not fit, no frame is queued, the
  connection is not closed and `dropped_outbound` is not incremented; the client falls back to a
  fresh normal connection. Because the adapter has already claimed the stored session at this
  point, the fallback starts a new session with a new `pid`. `recovery_success` and
  `recovery_missed_packets` are only incremented after the whole bundle is enqueued.

## Background tasks (per node)

| Task | What it does |
| --- | --- |
| `heartbeat` | Single `EVAL` script: `TIME` → `ZADD {stream}:nodes <now_ms> <node_id>` → `ZREMRANGEBYSCORE {stream}:nodes -inf <now_ms - node_ttl>`, every `heartbeat_interval`. Started immediately on `bind`. Live-node queries (`alive_nodes`) are also a single `EVAL` (`TIME` + `ZRANGEBYSCORE`), so a heartbeat or discovery costs one round trip instead of three. |
| `consume_stream` | One task per stream shard runs `XREAD COUNT read_count BLOCK block_ms STREAMS {shard} <last_id>`, filtering entries via `parse_batch_filtered`/`stream_accepts`, then hands the parsed batch to one ordered FIFO worker over a bounded channel (capacity 2) so parsing/XREAD can run up to two batches ahead while local fan-out stays strictly in order. The reader task still advances the cursor to the **raw** batch's last entry id (`ParsedBatch::last_id`), even when every entry was filtered out (own broadcasts or unknown ops), and records the lag sample with each batch; the worker applies `handle_stream_entry` and updates `cluster_received` / the shard's lag slot. Backpressure is the bounded channel; on shutdown/close the channel closes and both tasks exit. Starts at `$` (only entries published after the node joined). Entries that only touch local state (broadcast, socketsJoin/Leave, serverSideEmit) are applied inline through a synchronous handler (no async state machine per entry); operations that wait on clients, disconnect sockets (per-socket recovery persistence) or write a reply stream entry (`ba` including its empty-target fast path, `f`, `d`, `sea`) are spawned so they never block later entries. After each `XREAD` the lag is recorded per shard (milliseconds between the newest raw stream id and now; 0 when the read was empty); `MetricsSnapshot::redis_stream_lag` and Prometheus output report the maximum across shards so a lagging shard is not hidden by a caught-up one. |
| `consume_replies` | `XREAD COUNT 100 BLOCK block_ms STREAMS {stream}:replies:{node_id} <last_id>`, starting at `0-0` (old replies are harmless and dropped). Accepted replies are filtered per request by request id, expected node and allowed kind, with at most one reply per node. |

Redis timeouts are split by operation instead of using a single global value:

| Connection | Used for | Response timeout |
| --- | --- | --- |
| `manager` (ordinary commands) | `XADD`, `GET`/`SET`, `EVAL`, `ZREM`, reply publish | 2 s |
| `range_manager` | recovery `XRANGE` anchor and page scans | 5 s |
| blocking consumer managers | stream `XREAD BLOCK` and reply `XREAD BLOCK` | `block_ms + 5 s` |

Connection attempts time out after 5 s and the `ConnectionManager` internal retry loop is
disabled, so a dead Redis surfaces as an error handled by the background retry loops (or returned
to foreground callers) instead of silently sleeping inside the client. Background stream/reply
consumers are created with `connect_manager_with_retry` (capped exponential backoff + jitter);
a consumer that cannot connect keeps retrying while the adapter is open instead of exiting.

## Redis outages and reconnection

`RedisStreamAdapter::connect` builds a lazy `ConnectionManager`: construction performs no network
I/O and succeeds for a valid Redis URL even when Redis is down (invalid URLs/options still return
an error immediately). The stream and reply consumer tasks call
`connect_manager_with_retry`, which keeps retrying with exponential backoff from 100 ms up to 5 s
with up to 25% jitter until the connection succeeds or the adapter closes. The consumer loops
also retry `XREAD` after 500 ms on error instead of exiting. The heartbeat loop retries a failed
`EVAL` with the same capped backoff (bounded by `heartbeat_interval`), so a node started while
Redis is still booting registers as soon as Redis accepts connections instead of sleeping a full
heartbeat interval.

While Redis is unavailable:

- local Engine.IO connections, local rooms/broadcasts (`.local()`) and direct `socket.emit` keep
  working;
- foreground cluster operations (`broadcast` to other nodes, `broadcast_with_ack`, `fetchSockets`,
  `serverSideEmit`, recovery session persist/restore) return an adapter error promptly — the
  Redis `ConnectionManager` internal retry loop is disabled so failures are visible and counted;
- `Server::metrics()` counts failures in `redis_errors` and successful recoveries in
  `redis_reconnects` (also exported as `laravel_socketio_redis_errors_total` and
  `laravel_socketio_redis_reconnects_total` in Prometheus text);
- when Redis returns, the heartbeat re-registers the node, stream consumers resume from their last
  id, pending reply consumers reconnect, and cluster broadcasts / broadcast acks / fetchSockets /
  connection state recovery resume automatically;
- `Adapter::close` removes this node's reply stream (`DEL`) and node registration (`ZREM`) and
  bounds its Redis cleanup with a one-second timeout so a node does not hang on shutdown while
  Redis is unreachable; reply streams of nodes that crash before calling `close()` expire
  through the configured reply-stream TTL (`connect_with_reply_stream_ttl`, default 60 s).

`tests/e2e/chaos.mjs` covers starting both nodes with Redis down, starting Redis later, killing
Redis under live two-node traffic and restarting it (verifying local traffic during the outage and
cluster recovery afterwards).

## Limitations and operational notes

- **At-least-once delivery to nodes, not to sockets.** A node that restarts loses its cursor and
  resumes at `$`; broadcasts published while it was down are not delivered to it (but can still
  be replayed to a recovering client from the stream).
- **`MAXLEN ~` trimming.** `XADD MAXLEN ~ max_len` trims approximately. Recovery offsets whose
  entry has been trimmed are rejected (the client gets a fresh session instead of recovery).
- **Dead nodes during a request window.** `broadcast_with_ack`, `fetchSockets` and
  `serverSideEmitWithAck` wait for one reply from every live node. A node that dies inside the
  request window simply never replies, so the call finishes at its timeout and reports the node
  as timed out (`AckTimeout`). `node_ttl` / `heartbeat_interval` bound how long a dead node
  keeps being counted.
- **Requests are broadcast to all nodes.** There is no per-room routing: every node reads every
  cluster message and filters by its local rooms. This keeps the adapter simple and correct,
  at the cost of each node processing every message.
- **Pending cluster requests and ACKs are bounded.** Cancelled `serverSideEmit`/`fetchSockets`/
  broadcast-ack futures remove their reply-routing entry immediately via a drop guard, and
  `Socket::emit_with_ack` does the same for pending ACKs (bounded per socket by
  `ServerBuilder::max_pending_acks`, default 256). The cluster request table is bounded by
  `ServerBuilder::max_pending_cluster_requests` (default 1024); requests beyond the limit fail
  fast instead of accumulating unbounded reply channels.
- **Recovery history and replay budgets.** The local adapter bounds its recovery history by both
  entries (`ServerBuilder::max_recovery_history_entries`, default 10,000) and logical bytes
  (`ServerBuilder::max_recovery_history_bytes`, default 128 MiB), and every adapter's
  per-session replay is bounded by `ServerBuilder::max_recovery_replay_bytes` (default 8 MiB).
  Over-budget replays are rejected as a whole so clients fall back to a normal reconnect.
- **Memory is bounded by both count and logical bytes.** `max_inbound_queue`/`max_inbound_bytes`
  bound queued client events per socket, and `max_outbound_queue`/`max_outbound_bytes` bound
  queued frames per connection (defaults: 1024 entries and 8 MiB each). Broadcast payloads share
  `Bytes` physically, but each queued recipient frame counts toward its connection's logical byte
  budget so slow clients cannot exhaust memory.
- **Room membership updates are serialized per socket.** `join`/`leave`/disconnect cleanup and
  `Namespace::add_socket`/`remove_socket` take the socket's `room_ops` mutex, so the socket's own
  room set and the namespace room index cannot diverge under concurrent mutations.
- **`serverSideEmit` does not reach the emitting node,** and with a single node the call is a
  no-op (returns no responses), matching the official server.
- **Recovery history only contains broadcasts** (`op = "b"`); join/leave/disconnect/fetch and
  ack broadcasts are not replayed.
- **Redis Cluster (sharded) is not supported** — the stream is a single key; use a single Redis
  primary (with replica for availability) or Redis Sentinel. `stream_count` shards traffic across
  multiple streams on the same primary (namespaces map to shards by hash); it is a throughput
  optimization, not Redis Cluster support.
- **Rolling upgrades across this format change.** New nodes read both the `f`-frame format and
  legacy entries, but older binaries only understand the structured `packet` in `m`. Upgrade
  all nodes in a cluster before relying on broadcasts from upgraded nodes, or run them
  side-by-side only briefly.
- `local` operations bypass the stream, so they are not visible to other nodes (by design),
  do not enter the shared recovery history, and do not change the client's valid cluster
  recovery cursor (no synthetic offset is appended).
- **Reconnect-storm history sharing.** A short-lived parsed first-page cache (750 ms, bounded
  128 entries / 8 MiB) coalesces simultaneous same-offset reconnects on one node; cache hits
  still issue a small anchor probe + delta `XRANGE`, and each session remains responsible for
  its own room/session filtering, byte budget and atomic claim. Large storms spanning many
  distinct `(offset, namespace)` keys are bounded by the cache entry/byte limits and evict the
  oldest page.
- **`ba` ordering.** Because a broadcast-with-ack runs in its own task, its deliveries can be
  interleaved with broadcasts published after it; plain broadcasts (`b`) are still applied to
  local sockets strictly in stream order.
- **Per-socket event order is preserved.** Events arriving from one client are queued on the
  socket and dispatched one at a time (each event's listeners are awaited before the next event
  starts), matching the official server's assumption that a single client's handlers run in order.
  The queue uses a reusable drain worker spawned lazily when an event is waiting: it swaps the
  whole queued burst into a worker-local queue (dispatching back-to-back events without a
  per-event lock or wakeup; enqueue only notifies while the worker is parked), accepts new
  events in the shared queue for the next swap in FIFO order, discards a remaining local batch
  immediately on close, and exits after an idle timeout.
- **Room broadcasts use a direct socket room index.** Room members hold their `Socket`
  handle directly, so local fan-out and `ba` target checks never look members up again in the
  namespace socket map; pre-connect middleware room joins are synced at connect time.
- **Namespace listeners use a shared registry.** Each socket holds an `Arc` to the namespace's
  listener registry (not to the namespace itself, so dynamic namespaces are still reclaimed),
  letting dispatch skip the namespace `Weak` upgrade and registry lock when the namespace has
  no listeners; empty connection-handler/middleware lists likewise skip their locks.
- **Dynamic (regex) namespaces are reclaimed.** A namespace created from `of_regex` is removed
  from the registry as soon as its last socket disconnects and no handshake is in flight; the
  regex template stays registered, so the next matching connection recreates it.
- **Lock-free plain frames.** While no binary attachment assembly is pending, plain `EVENT` /
  `ACK` frames parse without taking the per-client decoder mutex; a mirrored atomic pending flag
  is re-checked before dispatch and falls back to the locked decoder if a binary header raced in.
  Namespace names in the fast parsers are borrowed from the incoming frame (`Cow`), so non-root
  namespaces no longer allocate a `String` per event/ack.
- **Borrowed `sid` and cheaper room bookkeeping.** Polling/WebSocket requests borrow a plain
  `sid` from the query string (no `String` per request; percent-encoded sids fall back to owned),
  pre-connect or duplicate `join`/`leave` calls skip the namespace `Weak` upgrade and room lock,
  and socket teardown resolves the namespace `Weak` once for disconnect cleanup and reclamation.
  `add_socket`/`remove_socket` reuse a thread-local room snapshot buffer, connect finalization
  reuses the resolved Engine.IO session/namespace handles, and an atomic per-socket
  `handler_count` skips the socket handler lock for events on sockets without local listeners.
- **Lock-free WebSocket outbound path.** Once a WebSocket is attached/upgraded (after any
  polling backlog is drained into it), the active sender is published in a `OnceLock` so the
  per-recipient fan-out pushes text frames and encoded packets straight into the writer queue
  without the Engine.IO session state mutex. The writer queue state (`VecDeque`, parked
  `waiting` flag, backlog counter) lives under one mutex/`Arc`, removing the per-frame atomic
  waiting swap and one extra allocation; closing flushes the Engine.IO close frame, closes the
  sender to reject racing sends and lets the writer drain queued frames before exiting.
- **Round 11 — sharded streams and compact entries.** `stream_count` shards cluster messages by
  namespace hash across `{stream}-0…N-1` with one consumer per shard; each broadcast entry's
  metadata is now just `{"flags":…}` (default flags `{}`), `local`/`volatile` false fields are
  omitted, and `only_plaintext` skips attachment fields (binary broadcasts return an explicit
  adapter error). MessagePack builds carry binary frames in `fb`. Lock-free handler dispatch
  (`ArcSwap` snapshot), sharded room index, bounded inbound/outbound queues, handshake header
  policies and `Server::metrics()` counters apply to every adapter mode; see the README
  performance notes for details.
- **Round 13 — lazy connection and outage recovery.** Lazy `ConnectionManager` construction,
  capped exponential backoff with jitter for heartbeat/stream/reply loops, `XREAD` retry,
  `redis_errors` / `redis_reconnects` metrics, timeout-bounded close cleanup, and chaos e2e
  coverage for start-without-Redis, Redis restart and redis-kill-under-load.
- **Round 14 — reliable cursors, recovery and long-lived resources.** Raw stream batch cursors
  (filtered entries no longer stall `XREAD`), recovery scans that advance by the raw id and
  replay default-flag broadcasts, RAII cleanup for cancelled cluster requests and pending ACKs,
  per-socket room-operation serialization, logical byte limits for inbound/outbound queues,
  split Redis command/range/blocking timeouts, and new observability (`pending_acks`,
  `pending_cluster_requests`, `outbound_queue_bytes`, `redis_stream_lag`, `recovery_success`,
  `recovery_missed_packets`, broadcast/handler duration summaries).
- **Round 16 — memory, recovery integrity and Redis backpressure.** Default 8 KiB WebSocket read
  buffer per connection (down from tungstenite's 128 KiB); `.local()` broadcasts no longer use a
  synthetic offset (the local adapter records real replayable offsets, the Redis adapter keeps
  the client's last valid cluster cursor); broadcast scratch buffers release `Socket` references
  after each fan-out; local recovery history gains byte budgets and per-session replay budgets;
  Redis recovery reads sessions non-destructively, verifies that the 200-page scan was complete,
  enforces the replay byte budget and claims the session only after a successful scan with a
  compare-and-delete Lua script; cluster RPC channels are bounded and the pending-request table
  is capped; `redis_stream_lag` is tracked per shard and aggregated as the maximum.
- **Round 18 — recovery and hot-path reductions.** LocalAdapter recovery uses an O(1) offset
  index (with a fallback to the newest-128 scan), exact-capacity replay collection and
  generation-guarded claims that move uniquely-owned session fields instead of cloning. Redis
  recovery pipelines `GET` with the first `XRANGE` page, skips the anchor row, derives its page
  budget from history `max_len` (500..=2,000-entry pages) and verifies end-of-stream; default
  broadcast metadata takes a static `"{}"` fast path. MessagePack encoding and offset splicing
  write wire bytes directly without `rmpv` in production; inbound plain events reuse their frame
  length for byte accounting; the root namespace uses an `ArcSwapOption` fast lookup; broadcast
  cursors keep the first cached packet inline; and `outbound_queue_bytes` uses 16 padded shards.
- **Round 19 — inbound zero-copy and allocation reductions.** MessagePack EVENT/ACK frames use a
  single-pass direct decoder with borrowed namespaces and zero-copy `Bytes` slices for top-level
  binary arguments; default JSON binary events account wire bytes while reassembling frames;
  broadcast-with-ack reuses one payload template and stamps only the ack id; `.local()` broadcasts
  encode shared recovery cursors once; client non-root namespace lookups use a lock-free
  copy-on-write `ArcSwap` snapshot; Redis Streams consumers collect attachment fields directly
  into `Vec<Bytes>` and the producer uses static `a0`..`a7` field names for the first eight
  attachments.
- **Round 20 — EVALSHA, deferred allocations and shared recovery offsets.** Redis Streams Lua
  scripts (heartbeat, alive nodes, stale-session cleanup, recovery claim and reply-stream TTL)
  now use `redis::Script` (`EVALSHA` with automatic `NOSCRIPT` fallback to `EVAL`) instead of
  sending the full script body on every call. Stream entry ids and default `"{}"` broadcast
  payloads stay as raw `redis::Value`/bytes until an entry passes filtering, so own broadcasts,
  unknown ops and default metadata avoid an id/payload `String` allocation. Consumer and recovery
  paths share stream entry ids through `Arc<String>` when appending recovery offsets, avoiding a
  clone per recipient; broadcast frames are offset-spliced and wrapped with a shared offset handle.
- **Round 21 — shared recovery first-page cache.** Redis Streams nodes coalesce simultaneous
  same-offset recovery requests behind sharded async locks and keep a bounded short-lived parsed
  first-page cache (750 ms, 128 entries / 8 MiB); cached `EncodedPacket` frames are shared while
  each session filters by rooms and validates freshness with an anchor probe + delta `XRANGE`
  pipeline before atomically claiming its stored session. Pending cluster request gauge
  increments/decrements now use per-request 16-shard padded gauges.
- **Round 22 — ordered prefetch and lock-free cache/metrics.** Each stream shard runs a
  reader task (`XREAD` + filtering + cursor/lag sampling) feeding a single FIFO worker through a
  bounded capacity-2 channel, so up to two batches are prefetched while fan-out remains ordered
  within a shard; empty batches also flow through the channel so lag resets stay ordered. The
  recovery `XRangeCache` is now 64 hash buckets indexed by a 64-bit FNV-1a of
  `(stream, nsp, offset)`: lookups borrow the query fields and compare in place (no key `String`
  allocation on cache hits or misses), and keys are allocated only when inserting a newly fetched
  page. `redis_stream_lag` uses 32 cache-line-padded atomic slots with a mutex-backed overflow
  vector only after the 32nd shard, so lag updates and snapshots are lock-free in the common
  case. Filtered batch parsing only pre-reserves the entry vector for the first (possibly empty)
  batch and caps it at 16, avoiding large wasted allocations for batches where every entry is
  filtered out.
- **Round 23 — local-first publish and sharded recovery cache.** When connection state recovery
  is disabled, `publish_broadcast` hands the encoded frame to local fan-out before awaiting
  `XADD` and sends the same frame to Redis, so local delivery no longer waits for the Redis
  round-trip (recovery-enabled publishes still `XADD` first and splice the returned stream id
  into the frame as the recovery offset). The `XRangeCache` is split into 16 independently
  locked shards of 8 entries / 512 KiB each (same aggregate 128-entry / 8 MiB bound), with the
  FNV-1a key hash computed once per lookup/insert; `LocalAdapter` history rows share the
  namespace `Arc<str>` and broadcast flags are shared via `Arc` through
  `Adapter::broadcast_event_shared`, avoiding room/except list clones per broadcast.
- **Round 24 — lazy encoding and non-recovery entry-id allocation skip.** Consumer batches decide
  recovery mode once: non-recovery entries pass no entry-id `Arc` to `handle_stream_entry` (the
  stream id is only used in warning logs), while recovery mode allocates one shared
  `Arc<String>` for recovery-offset stamping and history. Recovery cursors on `Socket::emit` and
  broadcast target delivery are borrowed through `arc_swap::Guard` instead of cloning the shared
  `Arc<String>` per emit/target.
