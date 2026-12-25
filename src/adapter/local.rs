//! In-process adapter for a single server node.

use std::collections::VecDeque;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use super::{
    AckResponses, Adapter, BroadcastFlags, RestoredSession, StoredSession, recovery_matches,
};
use crate::arg::Arg;
use crate::engine::now_millis;
use crate::error::Error;
use crate::packet::{EncodedFrame, Packet};
use crate::server::ServerInner;
use crate::socket::EncodedPacket;
use crate::util::FastHashMap;

struct HistoryEntry {
    offset: Arc<String>,
    /// Shared with the namespace registry so recording a broadcast does not allocate a new
    /// namespace string on every event.
    nsp: Arc<str>,
    /// Pre-encoded Socket.IO frame (default JSON frame + attachments, or one MessagePack
    /// blob) with the recovery offset already appended. The same stamped frame is delivered
    /// live and reused by every recovery replay of this broadcast.
    frame: EncodedFrame,
    /// Shared with the live fan-out so recording a broadcast does not deep-clone flags
    /// (room / except `Vec<String>`).
    flags: Arc<BroadcastFlags>,
    created_ms: u64,
    /// Logical bytes charged against `max_history_bytes` (payload + routing metadata).
    bytes: usize,
}

impl HistoryEntry {
    fn new(
        offset: Arc<String>,
        nsp: Arc<str>,
        frame: EncodedFrame,
        flags: Arc<BroadcastFlags>,
        created_ms: u64,
    ) -> Self {
        let bytes = frame
            .payload_bytes()
            .saturating_add(offset.len())
            .saturating_add(nsp.len())
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(
                flags
                    .rooms
                    .iter()
                    .chain(flags.except.iter())
                    .map(String::len)
                    .sum::<usize>(),
            )
            .saturating_add(flags.except_socket.as_ref().map_or(0, String::len));
        Self {
            offset,
            nsp,
            frame,
            flags,
            created_ms,
            bytes,
        }
    }
}

/// Hash key that lets the offset index borrow the `Arc<String>` already stored in a
/// history row instead of duplicating the offset text.
struct OffsetKey(Arc<String>);

impl PartialEq for OffsetKey {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for OffsetKey {}

impl std::hash::Hash for OffsetKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.as_str().hash(state);
    }
}

impl std::borrow::Borrow<str> for OffsetKey {
    fn borrow(&self) -> &str {
        self.0.as_str()
    }
}

struct HistoryState {
    entries: VecDeque<HistoryEntry>,
    bytes: usize,
    /// Maps each retained offset to its absolute sequence number (`base + VecDeque index`).
    /// Evicting from the front only increments `base`, so recording stays O(1) instead of
    /// rebuilding every index entry when the deque shifts.
    offset_index: FastHashMap<OffsetKey, u64>,
    base_seq: u64,
}

impl HistoryState {
    fn clear(&mut self) {
        self.entries.clear();
        self.bytes = 0;
        self.offset_index.clear();
        self.base_seq = 0;
    }

    fn pop_front(&mut self) -> Option<HistoryEntry> {
        let removed = self.entries.pop_front()?;
        let expected_seq = self.base_seq;
        if self.offset_index.get(removed.offset.as_str()).copied() == Some(expected_seq) {
            self.offset_index.remove(removed.offset.as_str());
        }
        self.base_seq = self.base_seq.wrapping_add(1);
        self.bytes = self.bytes.saturating_sub(removed.bytes);
        Some(removed)
    }

    fn push_back(&mut self, entry: HistoryEntry) {
        let seq = self.base_seq.wrapping_add(self.entries.len() as u64);
        self.bytes = self.bytes.saturating_add(entry.bytes);
        self.offset_index
            .insert(OffsetKey(Arc::clone(&entry.offset)), seq);
        self.entries.push_back(entry);
    }

    fn find_offset(&self, offset: &str) -> Option<usize> {
        if let Some(&seq) = self.offset_index.get(offset)
            && seq >= self.base_seq
        {
            let index = (seq - self.base_seq) as usize;
            if self
                .entries
                .get(index)
                .is_some_and(|entry| entry.offset.as_str() == offset)
            {
                return Some(index);
            }
        }
        // Defensive fallback: open-coded tests or future direct deque edits can invalidate
        // the index without going through push_back/pop_front. A full scan keeps recovery
        // correct in that case (the normal path above is O(1)).
        let split = self.entries.len().saturating_sub(128);
        self.entries
            .range(split..)
            .rposition(|entry| entry.offset.as_str() == offset)
            .map(|index| split + index)
            .or_else(|| {
                self.entries
                    .range(..split)
                    .position(|entry| entry.offset.as_str() == offset)
            })
    }
}

struct StoredEntry {
    session: Arc<StoredSession>,
    expires_at: Instant,
    generation: u64,
}

struct SessionStore {
    map: FastHashMap<String, StoredEntry>,
    last_prune: Instant,
    next_generation: u64,
}

/// Single-node adapter: operates directly on the local namespace and keeps a bounded
/// in-memory history for connection state recovery.
pub struct LocalAdapter {
    node_id: String,
    server: OnceLock<Weak<ServerInner>>,
    /// Recovery pruning window in ms (duration + slack), cached at bind time so recording a
    /// broadcast does not upgrade the server `Weak` while holding the history mutex.
    recovery_slack_ms: AtomicU64,
    seq: AtomicU64,
    capacity: usize,
    max_history_bytes: usize,
    max_replay_bytes: usize,
    history: Mutex<HistoryState>,
    sessions: Mutex<SessionStore>,
}

impl LocalAdapter {
    /// Create a local adapter with room for `10_000` recovery history entries and the
    /// default byte budgets (128 MiB history, 8 MiB replay per session).
    pub fn new() -> Self {
        Self::with_limits(
            10_000,
            crate::server::DEFAULT_MAX_RECOVERY_HISTORY_BYTES,
            crate::server::DEFAULT_MAX_RECOVERY_REPLAY_BYTES,
        )
    }

    /// Create a local adapter with a custom recovery history capacity (and default byte
    /// budgets).
    pub fn with_capacity(capacity: usize) -> Self {
        Self::with_limits(
            capacity,
            crate::server::DEFAULT_MAX_RECOVERY_HISTORY_BYTES,
            crate::server::DEFAULT_MAX_RECOVERY_REPLAY_BYTES,
        )
    }

    /// Create a local adapter with explicit recovery budgets: maximum history entries,
    /// logical history bytes, and logical bytes replayed to one recovered session.
    pub fn with_limits(capacity: usize, max_history_bytes: usize, max_replay_bytes: usize) -> Self {
        Self {
            node_id: crate::util::random_id(12),
            server: OnceLock::new(),
            recovery_slack_ms: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            capacity: capacity.max(16),
            max_history_bytes: max_history_bytes.max(1),
            max_replay_bytes: max_replay_bytes.max(1),
            history: Mutex::new(HistoryState {
                entries: VecDeque::new(),
                bytes: 0,
                offset_index: FastHashMap::default(),
                base_seq: 0,
            }),
            sessions: Mutex::new(SessionStore {
                map: FastHashMap::default(),
                last_prune: Instant::now(),
                next_generation: 0,
            }),
        }
    }

    fn publish_encoded_recovery(
        &self,
        server: &Arc<ServerInner>,
        nsp: &str,
        frame: EncodedFrame,
        flags: Arc<BroadcastFlags>,
        offset: String,
    ) {
        // The frame was encoded with the offset already appended (one allocation, no
        // post-encode frame copy). Share one `Arc<String>` between the live fan-out
        // metadata and the history row so recovery replay can reuse it without allocating.
        let offset = Arc::new(offset);
        let encoded = EncodedPacket::with_offset_shared(frame.clone(), Some(Arc::clone(&offset)));
        let nsp_shared = server.shared_namespace_name(nsp);
        self.record(HistoryEntry::new(
            offset,
            nsp_shared,
            frame,
            Arc::clone(&flags),
            now_millis(),
        ));
        server.local_broadcast_encoded(nsp, &encoded, &flags);
    }

    async fn broadcast_shared_inner(
        &self,
        nsp: &str,
        packet: Packet,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        if server.opts.connection_state_recovery.is_some() {
            let offset = self.next_offset();
            let frame = packet.encode_frame_with(None, Some(offset.as_str()))?;
            self.publish_encoded_recovery(&server, nsp, frame, flags, offset);
            return Ok(());
        }
        // With recovery disabled nobody can replay the event, so an empty target set needs
        // neither a sequence offset nor a full JSON frame encode. Collect targets once and
        // encode lazily inside that pass instead of pre-scanning the room and scanning again
        // for delivery.
        server.local_broadcast_encoded_lazy(nsp, &flags, || {
            let frame = packet.encode_frame_with(None, None)?;
            Ok(EncodedPacket::new(frame))
        })
    }

    async fn broadcast_event_shared_inner(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        if server.opts.connection_state_recovery.is_some() {
            let offset = self.next_offset();
            let frame =
                crate::packet::encode_event_frame(nsp, event, args, None, Some(offset.as_str()))?;
            self.publish_encoded_recovery(&server, nsp, frame, flags, offset);
            return Ok(());
        }
        server.local_broadcast_encoded_lazy(nsp, &flags, || {
            let frame = crate::packet::encode_event_frame(nsp, event, args, None, None)?;
            Ok(EncodedPacket::new(frame))
        })
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.get().and_then(Weak::upgrade)
    }

    fn next_offset(&self) -> String {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        let mut offset = String::with_capacity(36);
        let _ = write!(offset, "{}-{}", now_millis(), seq);
        offset
    }

    fn recovery_duration(&self) -> Option<Duration> {
        self.server().and_then(|server| {
            server
                .opts
                .connection_state_recovery
                .as_ref()
                .map(|r| r.max_disconnection_duration)
        })
    }

    fn record(&self, entry: HistoryEntry) {
        let mut history = self.history.lock().expect("history mutex poisoned");
        let now = entry.created_ms;
        // A single entry larger than the whole history budget is not retained: recovery
        // will fall back to a normal reconnect instead of letting the cache overflow.
        if entry.bytes > self.max_history_bytes {
            history.clear();
            return;
        }
        let slack = self.recovery_slack_ms.load(Ordering::Relaxed);
        if slack > 0 {
            // Keep a few seconds of slack so a reconnect right at the edge still finds its offset.
            let cutoff = now.saturating_sub(slack);
            while history
                .entries
                .front()
                .is_some_and(|front| front.created_ms < cutoff)
            {
                if history.pop_front().is_none() {
                    break;
                }
            }
        }
        while history.entries.len() >= self.capacity
            || history.bytes.saturating_add(entry.bytes) > self.max_history_bytes
        {
            if history.pop_front().is_none() {
                break;
            }
        }
        history.push_back(entry);
    }

    fn session_snapshot(&self, pid: &str) -> Option<(Arc<StoredSession>, Instant, u64)> {
        self.sessions
            .lock()
            .expect("sessions mutex poisoned")
            .map
            .get(pid)
            .map(|entry| {
                (
                    Arc::clone(&entry.session),
                    entry.expires_at,
                    entry.generation,
                )
            })
    }

    fn claim_session(&self, pid: &str, generation: u64) -> Option<StoredEntry> {
        let mut store = self.sessions.lock().expect("sessions mutex poisoned");
        if store
            .map
            .get(pid)
            .is_some_and(|entry| entry.generation == generation)
        {
            store.map.remove(pid)
        } else {
            None
        }
    }
}

impl Default for LocalAdapter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Adapter for LocalAdapter {
    fn node_id(&self) -> &str {
        &self.node_id
    }

    fn bind(&self, server: Weak<ServerInner>) {
        if let Some(inner) = server.upgrade()
            && let Some(recovery) = &inner.opts.connection_state_recovery
        {
            self.recovery_slack_ms.store(
                recovery.max_disconnection_duration.as_millis() as u64 + 5_000,
                Ordering::Relaxed,
            );
        }
        let _ = self.server.set(server);
    }

    async fn broadcast(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        self.broadcast_shared_inner(nsp, packet, Arc::new(flags))
            .await
    }

    async fn broadcast_shared(
        &self,
        nsp: &str,
        packet: Packet,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast_shared_inner(nsp, packet, flags).await
    }

    async fn broadcast_event(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        self.broadcast_event_shared_inner(nsp, event, args, Arc::new(flags))
            .await
    }

    async fn broadcast_event_shared(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: Arc<BroadcastFlags>,
    ) -> Result<(), Error> {
        self.broadcast_event_shared_inner(nsp, event, args, flags)
            .await
    }

    async fn broadcast_with_ack(
        &self,
        nsp: &str,
        packet: Packet,
        flags: BroadcastFlags,
        timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        let responses = server
            .local_broadcast_with_ack(nsp, &packet, &flags, timeout)
            .await;
        if !responses.timed_out.is_empty() {
            crate::metrics::Metrics::inc(&server.metrics.ack_timeouts);
        }
        responses.into_result()
    }

    async fn fetch_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
    ) -> Result<Vec<super::RemoteSocket>, Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        Ok(server.local_fetch_sockets(nsp, &flags))
    }

    async fn sockets_join(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        server.local_sockets_join(nsp, &flags, &rooms);
        Ok(())
    }

    async fn sockets_leave(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        rooms: Vec<String>,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        server.local_sockets_leave(nsp, &flags, &rooms);
        Ok(())
    }

    async fn disconnect_sockets(
        &self,
        nsp: &str,
        flags: BroadcastFlags,
        close: bool,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        server.local_disconnect_sockets(nsp, &flags, close).await;
        Ok(())
    }

    async fn server_side_emit(&self, _event: &str, _args: Vec<Arg>) -> Result<(), Error> {
        // A single-node cluster has no other servers to notify.
        Ok(())
    }

    async fn server_side_emit_with_ack(
        &self,
        _event: &str,
        _args: Vec<Arg>,
        _timeout: Duration,
    ) -> Result<Vec<Vec<Arg>>, Error> {
        Ok(Vec::new())
    }

    async fn persist_session(&self, pid: &str, session: StoredSession) -> Result<(), Error> {
        let duration = self.recovery_duration().unwrap_or(Duration::from_secs(120));
        let now = Instant::now();
        let mut store = self.sessions.lock().expect("sessions mutex poisoned");
        // Prune expired sessions periodically (at most once per 30 s) so disconnected pids
        // that never reconnect do not grow the map without bound, without turning every
        // persist into a full scan.
        let prune_interval = duration.min(Duration::from_secs(30));
        if now.duration_since(store.last_prune) >= prune_interval {
            store.map.retain(|_, entry| entry.expires_at > now);
            store.last_prune = now;
        }
        store.next_generation = store.next_generation.wrapping_add(1);
        if store.next_generation == 0 {
            store.next_generation = 1;
        }
        let generation = store.next_generation;
        store.map.insert(
            pid.to_owned(),
            StoredEntry {
                session: Arc::new(session),
                expires_at: now + duration,
                generation,
            },
        );
        Ok(())
    }

    async fn restore_session(
        &self,
        pid: &str,
        offset: &str,
        nsp: &str,
    ) -> Result<Option<RestoredSession>, Error> {
        // Validate the offset and build the replay list before consuming the stored session,
        // so an invalid/expired offset or an over-budget replay leaves the session intact for
        // a later retry within the recovery window.
        let Some((session, expires_at, generation)) = self.session_snapshot(pid) else {
            return Ok(None);
        };
        if expires_at <= Instant::now() {
            let mut store = self.sessions.lock().expect("sessions mutex poisoned");
            if store.map.get(pid).is_some_and(|entry| {
                entry.generation == generation && entry.expires_at <= Instant::now()
            }) {
                store.map.remove(pid);
            }
            return Ok(None);
        }
        let replay_limit = self
            .server()
            .map(|server| self.max_replay_bytes.min(server.max_recovery_replay_bytes))
            .unwrap_or(self.max_replay_bytes);
        // Build the missed EncodedPacket list directly under the history lock: wrapping the
        // shared frame handles needs no encoding, avoiding an intermediate Vec copy. Matching
        // rows are collected in one pass (validating the byte budget) and wrapped afterwards
        // with an exact allocation, avoiding a second full scan and repeated matching.
        let missed = {
            let history = self.history.lock().expect("history mutex poisoned");
            let Some(start) = history.find_offset(offset) else {
                return Ok(None);
            };
            let mut matching: Vec<&HistoryEntry> = Vec::new();
            let mut missed_bytes = 0usize;
            for row in history.entries.iter().skip(start + 1) {
                if row.nsp.as_ref() != nsp {
                    continue;
                }
                if recovery_matches(&session.rooms, &session.sid, &row.flags) {
                    missed_bytes = missed_bytes.saturating_add(row.frame.payload_bytes());
                    if missed_bytes > replay_limit {
                        tracing::debug!(
                            pid,
                            "session recovery rejected: missed replay exceeds byte budget"
                        );
                        return Ok(None);
                    }
                    matching.push(row);
                }
            }
            let mut missed = Vec::with_capacity(matching.len());
            for row in matching {
                missed.push(EncodedPacket::with_offset_shared(
                    row.frame.clone(),
                    Some(Arc::clone(&row.offset)),
                ));
            }
            missed
        };
        // Claim the session atomically (single use) only after the replay was fully validated.
        // Compare the generation captured before scanning so an older restore task can never
        // delete a newer session persisted for the same pid.
        let Some(claimed) = self.claim_session(pid, generation) else {
            return Ok(None);
        };
        drop(claimed);
        let StoredSession { sid, rooms, data } =
            Arc::try_unwrap(session).unwrap_or_else(|shared| (*shared).clone());
        Ok(Some(RestoredSession {
            sid,
            rooms,
            data,
            missed,
        }))
    }

    async fn close(&self) {
        {
            let mut history = self.history.lock().expect("history mutex poisoned");
            history.clear();
        }
        let mut store = self.sessions.lock().expect("sessions mutex poisoned");
        store.map.clear();
        store.last_prune = Instant::now();
    }
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn check<T: Send + Sync>() {}
    check::<LocalAdapter>();
    let _ = AckResponses::default();
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::ws::Utf8Bytes;
    use serde_json::json;

    fn entry(offset: &str, payload: &str, flags: BroadcastFlags) -> HistoryEntry {
        HistoryEntry::new(
            Arc::new(offset.to_owned()),
            Arc::from("/"),
            EncodedFrame::text(Utf8Bytes::from(payload.to_owned()), Vec::new()),
            Arc::new(flags),
            1_000,
        )
    }

    fn room_flags(room: &str, local: bool) -> BroadcastFlags {
        let mut flags = BroadcastFlags::default();
        flags.rooms.push(room.to_owned());
        flags.local = local;
        flags
    }

    #[test]
    fn history_byte_budget_evicts_oldest_entries() {
        let adapter = LocalAdapter::with_limits(16, 1_024, 8 * 1024 * 1024);
        let payload = "x".repeat(300);
        for index in 0..4 {
            adapter.record(entry(
                &format!("{}-0", index + 1),
                &payload,
                room_flags("room", index % 2 == 1),
            ));
        }
        let history = adapter.history.lock().unwrap();
        assert!(
            history.bytes <= 1_024,
            "history bytes {} must stay within budget",
            history.bytes
        );
        assert!(history.entries.len() < 4, "older entries must be evicted");
        let actual: usize = history.entries.iter().map(|entry| entry.bytes).sum();
        assert_eq!(history.bytes, actual);
        assert!(
            history
                .entries
                .iter()
                .any(|entry| entry.offset.as_str() == "4-0"),
            "newest entry must be retained"
        );
    }

    #[test]
    fn single_entry_larger_than_history_budget_is_not_retained() {
        let adapter = LocalAdapter::with_limits(16, 64, 8 * 1024 * 1024);
        adapter.record(entry("1-0", &"y".repeat(512), room_flags("room", false)));
        let history = adapter.history.lock().unwrap();
        assert!(history.entries.is_empty());
        assert_eq!(history.bytes, 0);
    }

    #[tokio::test]
    async fn replay_budget_rejects_instead_of_truncating_and_keeps_session() {
        let adapter = LocalAdapter::with_limits(16, 1024 * 1024, 64);
        adapter.record(entry("1-0", "42[\"ev\",0]", room_flags("room", false)));
        // `.local()` entries are recorded like regular broadcasts on the local adapter.
        adapter.record(entry("2-0", "42[\"ev\",1]", room_flags("room", true)));
        adapter.record(entry(
            "3-0",
            &format!("42[\"ev\",\"{}\"]", "z".repeat(80)),
            room_flags("room", false),
        ));
        let session = StoredSession {
            sid: "sid-1".to_owned(),
            rooms: vec!["room".to_owned()],
            data: json!({"counter": 1}),
        };
        adapter
            .persist_session("pid-1", session.clone())
            .await
            .unwrap();

        // Replaying entries 2 + 3 exceeds the 64-byte replay budget: recovery must be
        // rejected as a whole and the stored session must remain available for retry.
        let rejected = adapter.restore_session("pid-1", "1-0", "/").await.unwrap();
        assert!(
            rejected.is_none(),
            "over-budget replay must not be truncated"
        );
        assert!(
            adapter.sessions.lock().unwrap().map.contains_key("pid-1"),
            "rejected recovery must not consume the session"
        );

        // Narrowing the history to a small entry makes the same session recoverable.
        adapter
            .history
            .lock()
            .unwrap()
            .entries
            .retain(|row| row.offset.as_str() != "3-0");
        let restored = adapter
            .restore_session("pid-1", "1-0", "/")
            .await
            .unwrap()
            .expect("replay within budget succeeds");
        assert_eq!(restored.sid, "sid-1");
        assert_eq!(restored.data, json!({"counter": 1}));
        assert_eq!(
            restored.missed.len(),
            1,
            "the .local() entry must be replayed"
        );
        assert!(
            !adapter.sessions.lock().unwrap().map.contains_key("pid-1"),
            "successful recovery claims the session"
        );
    }

    #[tokio::test]
    async fn recovery_search_prefers_recent_window_and_falls_back_to_old_anchor() {
        let adapter = LocalAdapter::with_limits(1_000, 1024 * 1024, 8 * 1024 * 1024);
        for index in 1..=256u32 {
            adapter.record(entry(
                &format!("{index}-0"),
                &format!("42[\"ev\",{index}]"),
                room_flags("room", false),
            ));
        }
        let stored = |sid: &str| StoredSession {
            sid: sid.to_owned(),
            rooms: vec!["room".to_owned()],
            data: json!({"sid": sid}),
        };

        // Anchor inside the newest 128 entries (entries 129..=256): fast window hit.
        adapter
            .persist_session("pid-recent", stored("sid-recent"))
            .await
            .unwrap();
        let recent = adapter
            .restore_session("pid-recent", "248-0", "/")
            .await
            .unwrap()
            .expect("recent anchor must recover");
        assert_eq!(recent.missed.len(), 8);
        let offsets: Vec<_> = recent
            .missed
            .iter()
            .map(|packet| {
                packet
                    .recovery_offset_arc()
                    .expect("missed packet carries offset")
            })
            .collect();
        assert_eq!(offsets.first().unwrap().as_str(), "249-0");
        assert_eq!(offsets.last().unwrap().as_str(), "256-0");

        // Boundary: 128 is still in the old prefix (window starts at 129), so the fallback
        // scan must find it; 129 is the first entry in the fast window.
        adapter
            .persist_session("pid-edge", stored("sid-edge"))
            .await
            .unwrap();
        let edge = adapter
            .restore_session("pid-edge", "128-0", "/")
            .await
            .unwrap()
            .expect("anchor just before the fast window must fall back");
        assert_eq!(edge.missed.len(), 128);
        assert_eq!(
            edge.missed
                .last()
                .unwrap()
                .recovery_offset_arc()
                .unwrap()
                .as_str(),
            "256-0"
        );
        adapter
            .persist_session("pid-window", stored("sid-window"))
            .await
            .unwrap();
        let window = adapter
            .restore_session("pid-window", "129-0", "/")
            .await
            .unwrap()
            .expect("first entry of fast window must be found");
        assert_eq!(window.missed.len(), 127);
        assert_eq!(
            window
                .missed
                .first()
                .unwrap()
                .recovery_offset_arc()
                .unwrap()
                .as_str(),
            "130-0"
        );

        // Anchor far in the old prefix still works through the fallback scan.
        adapter
            .persist_session("pid-old", stored("sid-old"))
            .await
            .unwrap();
        let old = adapter
            .restore_session("pid-old", "10-0", "/")
            .await
            .unwrap()
            .expect("old anchor must recover through fallback");
        assert_eq!(old.missed.len(), 246);
        assert_eq!(
            old.missed
                .first()
                .unwrap()
                .recovery_offset_arc()
                .unwrap()
                .as_str(),
            "11-0"
        );
        assert_eq!(
            old.missed
                .last()
                .unwrap()
                .recovery_offset_arc()
                .unwrap()
                .as_str(),
            "256-0"
        );
    }

    #[test]
    fn offset_index_stays_in_sync_with_evictions_and_clear() {
        let adapter = LocalAdapter::with_limits(16, 1024 * 1024, 8 * 1024 * 1024);
        for index in 1..=28u32 {
            adapter.record(entry(
                &format!("{index}-0"),
                &format!("42[\"ev\",{index}]"),
                room_flags("room", false),
            ));
        }
        {
            let history = adapter.history.lock().unwrap();
            assert_eq!(history.entries.len(), 16);
            assert_eq!(history.offset_index.len(), 16);
            assert_eq!(history.find_offset("13-0"), Some(0));
            assert_eq!(history.find_offset("28-0"), Some(15));
            assert_eq!(history.find_offset("12-0"), None);
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(adapter.close());
        let history = adapter.history.lock().unwrap();
        assert!(history.entries.is_empty());
        assert!(history.offset_index.is_empty());
        assert_eq!(history.find_offset("28-0"), None);
    }

    #[tokio::test]
    async fn stale_claim_does_not_delete_a_newer_session_with_the_same_pid() {
        let adapter = LocalAdapter::new();
        let old = StoredSession {
            sid: "sid-old".to_owned(),
            rooms: vec!["room".to_owned()],
            data: json!({"version": 1}),
        };
        adapter.persist_session("pid-1", old).await.unwrap();
        let (_, _, stale_generation) = adapter.session_snapshot("pid-1").unwrap();
        let newer = StoredSession {
            sid: "sid-new".to_owned(),
            rooms: vec!["room".to_owned()],
            data: json!({"version": 2}),
        };
        adapter.persist_session("pid-1", newer).await.unwrap();
        assert!(
            adapter.claim_session("pid-1", stale_generation).is_none(),
            "a stale restore must not consume a newer session"
        );
        let (current, _, current_generation) = adapter.session_snapshot("pid-1").unwrap();
        assert_eq!(current.sid, "sid-new");
        assert!(adapter.claim_session("pid-1", current_generation).is_some());
        assert!(adapter.session_snapshot("pid-1").is_none());
    }

    #[tokio::test]
    async fn invalid_offset_does_not_consume_the_stored_session() {
        let adapter = LocalAdapter::with_limits(16, 1024 * 1024, 8 * 1024 * 1024);
        adapter.record(entry("1-0", "42[\"ev\",1]", room_flags("room", false)));
        let session = StoredSession {
            sid: "sid-2".to_owned(),
            rooms: vec!["room".to_owned()],
            data: serde_json::Value::Null,
        };
        adapter.persist_session("pid-2", session).await.unwrap();
        assert!(
            adapter
                .restore_session("pid-2", "999-0", "/")
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            adapter.sessions.lock().unwrap().map.contains_key("pid-2"),
            "invalid offset must leave the session for a later valid retry"
        );
        assert!(
            adapter
                .restore_session("pid-2", "1-0", "/")
                .await
                .unwrap()
                .is_some()
        );
    }
}
