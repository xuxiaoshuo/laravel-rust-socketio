//! Lightweight runtime metrics exposed by [`crate::Server::metrics`].
//!
//! All counters are plain relaxed atomics on the hot paths; [`Server::metrics`](crate::Server::metrics)
//! returns a consistent-enough point-in-time [`MetricsSnapshot`] without locking.

use std::sync::atomic::{AtomicU64, Ordering};

/// Process-local counters for one [`crate::Server`] instance.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    pub(crate) connections_total: AtomicU64,
    pub(crate) connections_active: AtomicU64,
    pub(crate) sockets_total: AtomicU64,
    pub(crate) sockets_active: AtomicU64,
    pub(crate) events_received: AtomicU64,
    pub(crate) events_emitted: AtomicU64,
    pub(crate) broadcasts_total: AtomicU64,
    pub(crate) cluster_published: AtomicU64,
    pub(crate) cluster_received: AtomicU64,
    pub(crate) dropped_inbound: AtomicU64,
    pub(crate) dropped_outbound: AtomicU64,
    pub(crate) ws_upgrades: AtomicU64,
    pub(crate) ack_timeouts: AtomicU64,
    pub(crate) redis_errors: AtomicU64,
    pub(crate) redis_reconnects: AtomicU64,
}

impl Metrics {
    #[inline]
    pub(crate) fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub(crate) fn add(counter: &AtomicU64, value: u64) {
        if value > 0 {
            counter.fetch_add(value, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn dec(counter: &AtomicU64) {
        let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            Some(value.saturating_sub(1))
        });
    }

    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            connections_total: self.connections_total.load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            sockets_total: self.sockets_total.load(Ordering::Relaxed),
            sockets_active: self.sockets_active.load(Ordering::Relaxed),
            events_received: self.events_received.load(Ordering::Relaxed),
            events_emitted: self.events_emitted.load(Ordering::Relaxed),
            broadcasts_total: self.broadcasts_total.load(Ordering::Relaxed),
            cluster_published: self.cluster_published.load(Ordering::Relaxed),
            cluster_received: self.cluster_received.load(Ordering::Relaxed),
            dropped_inbound: self.dropped_inbound.load(Ordering::Relaxed),
            dropped_outbound: self.dropped_outbound.load(Ordering::Relaxed),
            ws_upgrades: self.ws_upgrades.load(Ordering::Relaxed),
            ack_timeouts: self.ack_timeouts.load(Ordering::Relaxed),
            redis_errors: self.redis_errors.load(Ordering::Relaxed),
            redis_reconnects: self.redis_reconnects.load(Ordering::Relaxed),
        }
    }
}

/// A point-in-time snapshot of a server's counters, returned by [`crate::Server::metrics`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct MetricsSnapshot {
    /// Engine.IO connections opened since the server started.
    pub connections_total: u64,
    /// Engine.IO connections currently open.
    pub connections_active: u64,
    /// Namespace sockets (`CONNECT` accepted) since the server started.
    pub sockets_total: u64,
    /// Namespace sockets currently connected.
    pub sockets_active: u64,
    /// Inbound client events accepted for dispatch.
    pub events_received: u64,
    /// Event deliveries to sockets (direct emits and broadcast recipients).
    pub events_emitted: u64,
    /// Broadcast calls (`emit` / `emit_with_ack`, including `.local()` ones).
    pub broadcasts_total: u64,
    /// Cluster messages published to the Redis Streams adapter by this node.
    pub cluster_published: u64,
    /// Cluster messages consumed from Redis Streams and accepted by this node.
    pub cluster_received: u64,
    /// Inbound events rejected because a socket's inbound queue was full.
    pub dropped_inbound: u64,
    /// Outbound packets rejected because a connection's outbound queue was full.
    pub dropped_outbound: u64,
    /// WebSocket transports attached (direct or upgraded from long-polling).
    pub ws_upgrades: u64,
    /// Request/response operations that ended in an acknowledgement timeout.
    pub ack_timeouts: u64,
    /// Failed Redis operations or background consumer connection attempts.
    pub redis_errors: u64,
    /// Background Redis consumers / heartbeats that recovered after one or more failures.
    pub redis_reconnects: u64,
}

impl MetricsSnapshot {
    /// Render the snapshot in the Prometheus text exposition format (`laravel_socketio_*`).
    pub fn to_prometheus(&self) -> String {
        let mut out = String::with_capacity(1024);
        let metrics: [(&str, &str, &str, u64); 15] = [
            (
                "connections_total",
                "counter",
                "Engine.IO connections opened",
                self.connections_total,
            ),
            (
                "connections_active",
                "gauge",
                "Engine.IO connections currently open",
                self.connections_active,
            ),
            (
                "sockets_total",
                "counter",
                "namespace sockets connected",
                self.sockets_total,
            ),
            (
                "sockets_active",
                "gauge",
                "namespace sockets currently connected",
                self.sockets_active,
            ),
            (
                "events_received_total",
                "counter",
                "inbound client events accepted",
                self.events_received,
            ),
            (
                "events_emitted_total",
                "counter",
                "event deliveries to sockets",
                self.events_emitted,
            ),
            (
                "broadcasts_total",
                "counter",
                "broadcast calls",
                self.broadcasts_total,
            ),
            (
                "cluster_published_total",
                "counter",
                "cluster messages published",
                self.cluster_published,
            ),
            (
                "cluster_received_total",
                "counter",
                "cluster messages consumed",
                self.cluster_received,
            ),
            (
                "dropped_inbound_total",
                "counter",
                "inbound events dropped by queue limits",
                self.dropped_inbound,
            ),
            (
                "dropped_outbound_total",
                "counter",
                "outbound packets dropped by queue limits",
                self.dropped_outbound,
            ),
            (
                "ws_upgrades_total",
                "counter",
                "WebSocket transports attached",
                self.ws_upgrades,
            ),
            (
                "ack_timeouts_total",
                "counter",
                "acknowledgement timeouts",
                self.ack_timeouts,
            ),
            (
                "redis_errors_total",
                "counter",
                "failed Redis operations and consumer connection attempts",
                self.redis_errors,
            ),
            (
                "redis_reconnects_total",
                "counter",
                "Redis consumers that recovered after failures",
                self.redis_reconnects,
            ),
        ];
        for (name, kind, help, value) in metrics {
            out.push_str("# HELP laravel_socketio_");
            out.push_str(name);
            out.push(' ');
            out.push_str(help);
            out.push('\n');
            out.push_str("# TYPE laravel_socketio_");
            out.push_str(name);
            out.push(' ');
            out.push_str(kind);
            out.push('\n');
            out.push_str("laravel_socketio_");
            out.push_str(name);
            out.push(' ');
            out.push_str(&value.to_string());
            out.push('\n');
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_and_prometheus_output_track_counters() {
        let metrics = Metrics::default();
        Metrics::inc(&metrics.connections_total);
        Metrics::inc(&metrics.connections_active);
        Metrics::inc(&metrics.connections_active);
        Metrics::dec(&metrics.connections_active);
        Metrics::add(&metrics.events_emitted, 3);
        Metrics::dec(&metrics.sockets_active); // stays at zero

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.connections_total, 1);
        assert_eq!(snapshot.connections_active, 1);
        assert_eq!(snapshot.events_emitted, 3);
        assert_eq!(snapshot.sockets_active, 0);

        let text = snapshot.to_prometheus();
        assert!(text.contains("# TYPE laravel_socketio_connections_active gauge\n"));
        assert!(text.contains("laravel_socketio_connections_active 1\n"));
        assert!(text.contains("# TYPE laravel_socketio_events_emitted_total counter\n"));
        assert!(text.contains("laravel_socketio_events_emitted_total 3\n"));
        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let mut parts = line.split(' ');
            assert!(parts.next().unwrap().starts_with("laravel_socketio_"));
            assert!(parts.next().unwrap().parse::<u64>().is_ok());
        }
    }
}
