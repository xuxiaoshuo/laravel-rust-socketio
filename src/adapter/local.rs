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
    offset: String,
    nsp: String,
    /// Pre-encoded Socket.IO frame (default JSON frame + attachments, or one MessagePack
    /// blob) with the recovery offset already appended. The same stamped frame is delivered
    /// live and reused by every recovery replay of this broadcast.
    frame: EncodedFrame,
    /// Shared with the live fan-out so recording a broadcast does not deep-clone flags
    /// (room / except `Vec<String>`).
    flags: Arc<BroadcastFlags>,
    created_ms: u64,
}

struct StoredEntry {
    session: StoredSession,
    expires_at: Instant,
}

struct SessionStore {
    map: FastHashMap<String, StoredEntry>,
    last_prune: Instant,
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
    history: Mutex<VecDeque<HistoryEntry>>,
    sessions: Mutex<SessionStore>,
}

impl LocalAdapter {
    /// Create a local adapter with room for `10_000` recovery history entries.
    pub fn new() -> Self {
        Self::with_capacity(10_000)
    }

    /// Create a local adapter with a custom recovery history capacity.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            node_id: crate::util::random_id(12),
            server: OnceLock::new(),
            recovery_slack_ms: AtomicU64::new(0),
            seq: AtomicU64::new(0),
            capacity: capacity.max(16),
            history: Mutex::new(VecDeque::new()),
            sessions: Mutex::new(SessionStore {
                map: FastHashMap::default(),
                last_prune: Instant::now(),
            }),
        }
    }

    fn publish_encoded(
        &self,
        server: &Arc<ServerInner>,
        nsp: &str,
        frame: EncodedFrame,
        flags: BroadcastFlags,
        offset: Option<String>,
    ) {
        if let Some(offset) = offset {
            // The frame was encoded with the offset already appended (one allocation, no
            // post-encode frame copy).
            let flags = Arc::new(flags);
            self.record(HistoryEntry {
                offset,
                nsp: nsp.to_owned(),
                frame: frame.clone(),
                flags: Arc::clone(&flags),
                created_ms: now_millis(),
            });
            let encoded = EncodedPacket::new(frame);
            server.local_broadcast_encoded(nsp, &encoded, flags.as_ref());
        } else {
            let encoded = EncodedPacket::new(frame);
            server.local_broadcast_encoded(nsp, &encoded, &flags);
        }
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
        let slack = self.recovery_slack_ms.load(Ordering::Relaxed);
        if slack > 0 {
            // Keep a few seconds of slack so a reconnect right at the edge still finds its offset.
            let cutoff = now.saturating_sub(slack);
            while history
                .front()
                .is_some_and(|front| front.created_ms < cutoff)
            {
                history.pop_front();
            }
        }
        while history.len() >= self.capacity {
            history.pop_front();
        }
        history.push_back(entry);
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
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        let offset = server
            .opts
            .connection_state_recovery
            .is_some()
            .then(|| self.next_offset());
        let frame = packet.encode_frame_with(None, offset.as_deref())?;
        self.publish_encoded(&server, nsp, frame, flags, offset);
        Ok(())
    }

    async fn broadcast_event(
        &self,
        nsp: &str,
        event: &str,
        args: Vec<Arg>,
        flags: BroadcastFlags,
    ) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        let offset = server
            .opts
            .connection_state_recovery
            .is_some()
            .then(|| self.next_offset());
        let frame = crate::packet::encode_event_frame(nsp, event, args, None, offset.as_deref())?;
        self.publish_encoded(&server, nsp, frame, flags, offset);
        Ok(())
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
        store.map.insert(
            pid.to_owned(),
            StoredEntry {
                session,
                expires_at: now + duration,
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
        let entry = self
            .sessions
            .lock()
            .expect("sessions mutex poisoned")
            .map
            .remove(pid);
        let Some(entry) = entry else {
            return Ok(None);
        };
        if entry.expires_at <= Instant::now() {
            return Ok(None);
        }
        let StoredSession { sid, rooms, data } = entry.session;
        // Build the missed EncodedPacket list directly under the history lock: `EncodedPacket::new`
        // only wraps handles (no encoding), avoiding an intermediate Vec copy.
        let history = self.history.lock().expect("history mutex poisoned");
        let Some(start) = history.iter().position(|entry| entry.offset == offset) else {
            return Ok(None);
        };
        let mut missed = Vec::new();
        for row in history.iter().skip(start + 1) {
            if row.nsp != nsp {
                continue;
            }
            if recovery_matches(&rooms, &sid, &row.flags) {
                missed.push(EncodedPacket::new(row.frame.clone()));
            }
        }
        drop(history);
        Ok(Some(RestoredSession {
            sid,
            rooms,
            data,
            missed,
        }))
    }

    async fn close(&self) {
        self.history.lock().expect("history mutex poisoned").clear();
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
