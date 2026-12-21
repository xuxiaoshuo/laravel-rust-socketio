//! In-process adapter for a single server node.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::{Duration, Instant};

use async_trait::async_trait;

use super::{
    AckResponses, Adapter, BroadcastFlags, RestoredSession, StoredSession, append_offset,
    recovery_matches,
};
use crate::arg::Arg;
use crate::engine::now_millis;
use crate::error::Error;
use crate::packet::Packet;
use crate::server::ServerInner;

struct HistoryEntry {
    offset: String,
    nsp: String,
    /// The packet as broadcast, without the recovery offset (appended at encode or replay time).
    packet: Packet,
    flags: BroadcastFlags,
    created_ms: u64,
}

struct StoredEntry {
    session: StoredSession,
    expires_at: Instant,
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
    sessions: Mutex<HashMap<String, StoredEntry>>,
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
            sessions: Mutex::new(HashMap::new()),
        }
    }

    fn server(&self) -> Option<Arc<ServerInner>> {
        self.server.get().and_then(Weak::upgrade)
    }

    fn next_offset(&self) -> String {
        let seq = self.seq.fetch_add(1, Ordering::Relaxed);
        format!("{}-{}", now_millis(), seq)
    }

    fn recovery_duration(&self) -> Option<Duration> {
        self.server()
            .and_then(|server| server.opts.connection_state_recovery.as_ref().map(|r| r.max_disconnection_duration))
    }

    fn record(&self, entry: HistoryEntry) {
        let mut history = self.history.lock().expect("history mutex poisoned");
        let now = entry.created_ms;
        let slack = self.recovery_slack_ms.load(Ordering::Relaxed);
        if slack > 0 {
            // Keep a few seconds of slack so a reconnect right at the edge still finds its offset.
            let cutoff = now.saturating_sub(slack);
            while history.front().is_some_and(|front| front.created_ms < cutoff) {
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

    async fn broadcast(&self, nsp: &str, packet: Packet, flags: BroadcastFlags) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        if server.opts.connection_state_recovery.is_some() {
            let offset = self.next_offset();
            self.record(HistoryEntry {
                offset: offset.clone(),
                nsp: nsp.to_owned(),
                packet: packet.clone(),
                flags: flags.clone(),
                created_ms: now_millis(),
            });
            // The offset is spliced in while encoding; the stored packet stays unstamped.
            server.local_broadcast(nsp, &packet, &flags, Some(&offset));
        } else {
            server.local_broadcast(nsp, &packet, &flags, None);
        }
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
        server
            .local_broadcast_with_ack(nsp, &packet, &flags, timeout)
            .await
            .into_result()
    }

    async fn fetch_sockets(&self, nsp: &str, flags: BroadcastFlags) -> Result<Vec<super::RemoteSocket>, Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        Ok(server.local_fetch_sockets(nsp, &flags))
    }

    async fn sockets_join(&self, nsp: &str, flags: BroadcastFlags, rooms: Vec<String>) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        server.local_sockets_join(nsp, &flags, &rooms);
        Ok(())
    }

    async fn sockets_leave(&self, nsp: &str, flags: BroadcastFlags, rooms: Vec<String>) -> Result<(), Error> {
        let Some(server) = self.server() else {
            return Err(Error::Closed);
        };
        server.local_sockets_leave(nsp, &flags, &rooms);
        Ok(())
    }

    async fn disconnect_sockets(&self, nsp: &str, flags: BroadcastFlags, close: bool) -> Result<(), Error> {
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
        self.sessions.lock().expect("sessions mutex poisoned").insert(
            pid.to_owned(),
            StoredEntry {
                session,
                expires_at: Instant::now() + duration,
            },
        );
        Ok(())
    }

    async fn restore_session(&self, pid: &str, offset: &str, nsp: &str) -> Result<Option<RestoredSession>, Error> {
        let entry = self.sessions.lock().expect("sessions mutex poisoned").remove(pid);
        let Some(entry) = entry else {
            return Ok(None);
        };
        if entry.expires_at <= Instant::now() {
            return Ok(None);
        }
        let history = self.history.lock().expect("history mutex poisoned");
        let Some(start) = history.iter().position(|entry| entry.offset == offset) else {
            return Ok(None);
        };
        let rooms: HashSet<String> = entry.session.rooms.iter().cloned().collect();
        let mut missed = Vec::new();
        for row in history.iter().skip(start + 1) {
            if row.nsp != nsp {
                continue;
            }
            if recovery_matches(&rooms, &entry.session.sid, &row.flags) {
                missed.push(append_offset(&row.packet, &row.offset));
            }
        }
        Ok(Some(RestoredSession {
            sid: entry.session.sid,
            rooms: entry.session.rooms,
            data: entry.session.data,
            missed,
        }))
    }

    async fn close(&self) {
        self.history.lock().expect("history mutex poisoned").clear();
        self.sessions.lock().expect("sessions mutex poisoned").clear();
    }
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn check<T: Send + Sync>() {}
    check::<LocalAdapter>();
    let _ = AckResponses::default();
}