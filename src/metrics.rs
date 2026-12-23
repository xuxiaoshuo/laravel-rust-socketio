//! Lightweight runtime metrics exposed by [`crate::Server::metrics`].
//!
//! All counters are plain relaxed atomics on the hot paths; [`Server::metrics`](crate::Server::metrics)
//! returns a consistent-enough point-in-time [`MetricsSnapshot`] without locking.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// Cache-line padded atomic so per-shard counters do not false-share.
#[repr(align(64))]
#[derive(Debug, Default)]
struct PaddedAtomicU64(AtomicU64);

/// Number of thread-hashed shards for hot event counter families.
const HOT_COUNTER_SHARD_COUNT: usize = 16;
const HOT_COUNTER_SHARD_MASK: usize = HOT_COUNTER_SHARD_COUNT - 1;
#[cfg(feature = "redis-stream")]
pub(crate) const PENDING_GAUGE_SHARD_MASK: usize = HOT_COUNTER_SHARD_MASK;

static NEXT_THREAD_SHARD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Stable shard index for this worker thread so unrelated threads do not contend on the
    /// same cache line for every event/broadcast increment.
    static THREAD_METRIC_SHARD: usize =
        NEXT_THREAD_SHARD.fetch_add(1, Ordering::Relaxed) & HOT_COUNTER_SHARD_MASK;
}

#[inline]
fn thread_metric_shard() -> usize {
    THREAD_METRIC_SHARD.with(|shard| *shard)
}

/// Sharded relaxed counter for hot paths. Increments go to the calling thread's padded
/// cache line; snapshots sum all shards, preserving the public metrics semantics.
#[derive(Debug)]
struct ShardedCounter {
    shards: [PaddedAtomicU64; HOT_COUNTER_SHARD_COUNT],
}

impl Default for ShardedCounter {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| PaddedAtomicU64::default()),
        }
    }
}

impl ShardedCounter {
    #[inline]
    fn add(&self, value: u64) {
        if value > 0 {
            self.shards[thread_metric_shard()]
                .0
                .fetch_add(value, Ordering::Relaxed);
        }
    }

    #[cfg(test)]
    #[inline]
    fn add_on_shard(&self, shard: usize, value: u64) {
        if value > 0 {
            self.shards[shard & HOT_COUNTER_SHARD_MASK]
                .0
                .fetch_add(value, Ordering::Relaxed);
        }
    }

    fn sum(&self) -> u64 {
        self.shards
            .iter()
            .map(|counter| counter.0.load(Ordering::Relaxed))
            .sum()
    }
}

/// Sharded gauge for pending operations. Each operation is assigned one fixed shard for its
/// whole lifetime (connection-owned for socket ACKs, request-owned for cluster requests), so
/// increments and decrements update the same padded cache line without contention and never
/// underflow across shards.
#[derive(Debug)]
struct ShardedGauge {
    shards: [PaddedAtomicU64; HOT_COUNTER_SHARD_COUNT],
}

impl Default for ShardedGauge {
    fn default() -> Self {
        Self {
            shards: std::array::from_fn(|_| PaddedAtomicU64::default()),
        }
    }
}

impl ShardedGauge {
    #[inline]
    fn add(&self, shard: usize, value: u64) {
        if value > 0 {
            self.shards[shard & HOT_COUNTER_SHARD_MASK]
                .0
                .fetch_add(value, Ordering::Relaxed);
        }
    }

    #[inline]
    fn sub(&self, shard: usize, value: u64) {
        if value > 0 {
            let _ = self.shards[shard & HOT_COUNTER_SHARD_MASK].0.try_update(
                Ordering::Relaxed,
                Ordering::Relaxed,
                |current| Some(current.saturating_sub(value)),
            );
        }
    }

    fn sum(&self) -> u64 {
        self.shards
            .iter()
            .map(|counter| counter.0.load(Ordering::Relaxed))
            .sum()
    }
}

/// Sharded sum/count pair for duration summaries.
#[derive(Debug, Default)]
struct ShardedDuration {
    sum_ns: ShardedCounter,
    count: ShardedCounter,
}

impl ShardedDuration {
    #[inline]
    fn record(&self, elapsed: std::time::Duration) {
        self.sum_ns
            .add(elapsed.as_nanos().min(u64::MAX as u128) as u64);
        self.count.add(1);
    }

    fn snapshot(&self) -> (u64, u64) {
        (self.sum_ns.sum(), self.count.sum())
    }
}

/// Number of shards for the global `outbound_queue_bytes` gauge. Each Engine.IO connection
/// is assigned a fixed shard for its lifetime, so writer flushes and polling drains update
/// separate counters instead of contending on one cache line.
const OUTBOUND_QUEUE_SHARD_COUNT: usize = 16;
const OUTBOUND_QUEUE_SHARD_MASK: usize = OUTBOUND_QUEUE_SHARD_COUNT - 1;

/// Fixed lock-free slots for per-stream consumer lag. Normal deployments have far fewer
/// than 32 streams; shards beyond this spill into a rarely used overflow vector.
const REDIS_LAG_SHARD_COUNT: usize = 32;

/// Process-local counters for one [`crate::Server`] instance.
#[derive(Debug, Default)]
pub(crate) struct Metrics {
    pub(crate) connections_total: AtomicU64,
    pub(crate) connections_active: AtomicU64,
    pub(crate) sockets_total: AtomicU64,
    pub(crate) sockets_active: AtomicU64,
    events_received: ShardedCounter,
    events_emitted: ShardedCounter,
    broadcasts_total: ShardedCounter,
    cluster_published: ShardedCounter,
    cluster_received: ShardedCounter,
    pub(crate) dropped_inbound: AtomicU64,
    pub(crate) dropped_outbound: AtomicU64,
    pub(crate) ws_upgrades: AtomicU64,
    pub(crate) ack_timeouts: AtomicU64,
    pending_acks: ShardedGauge,
    pending_cluster_requests: ShardedGauge,
    /// Sharded logical byte gauge for queued outbound frames (summed in `snapshot`).
    outbound_queue_bytes: [PaddedAtomicU64; OUTBOUND_QUEUE_SHARD_COUNT],
    next_outbound_shard: AtomicUsize,
    broadcast_duration: ShardedDuration,
    event_handler_duration: ShardedDuration,
    pub(crate) recovery_success: AtomicU64,
    pub(crate) recovery_missed_packets: AtomicU64,
    /// Age in milliseconds of the newest cluster stream entry processed by each shard
    /// consumer (0 after an idle/empty XREAD). The public snapshot reports the maximum across
    /// shards, so a lagging shard cannot be hidden by a caught-up one. Plain relaxed atomics
    /// keep the per-XREAD update and Prometheus scrape lock-free; stream counts beyond
    /// [`REDIS_LAG_SHARD_COUNT`] spill into the overflow vector.
    redis_stream_lags: [PaddedAtomicU64; REDIS_LAG_SHARD_COUNT],
    redis_stream_lag_overflow: Mutex<Vec<u64>>,
    redis_stream_lag_overflow_used: AtomicBool,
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

    /// Assign the next new connection to an outbound queue byte shard.
    #[inline]
    pub(crate) fn next_outbound_shard(&self) -> usize {
        self.next_outbound_shard.fetch_add(1, Ordering::Relaxed) & OUTBOUND_QUEUE_SHARD_MASK
    }

    #[inline]
    pub(crate) fn add_outbound_queue_bytes(&self, shard: usize, value: usize) {
        if value > 0 {
            self.outbound_queue_bytes[shard & OUTBOUND_QUEUE_SHARD_MASK]
                .0
                .fetch_add(value as u64, Ordering::Relaxed);
        }
    }

    #[inline]
    pub(crate) fn sub_outbound_queue_bytes(&self, shard: usize, value: usize) {
        if value > 0 {
            let value = value as u64;
            let previous = self.outbound_queue_bytes[shard & OUTBOUND_QUEUE_SHARD_MASK]
                .0
                .fetch_sub(value, Ordering::Relaxed);
            debug_assert!(
                previous >= value,
                "outbound_queue_bytes gauge underflow: previous={previous} value={value}"
            );
        }
    }

    /// Record one socket acknowledgement entering a connection-owned gauge shard.
    #[inline]
    pub(crate) fn add_pending_acks(&self, shard: usize, value: u64) {
        self.pending_acks.add(shard, value);
    }

    /// Record acknowledged/timed-out socket acknowledgements leaving the same shard.
    #[inline]
    pub(crate) fn sub_pending_acks(&self, shard: usize, value: u64) {
        self.pending_acks.sub(shard, value);
    }

    /// Record a cluster request entering a request-owned gauge shard.
    #[inline]
    #[cfg(any(feature = "redis-stream", test))]
    pub(crate) fn add_pending_cluster_requests(&self, shard: usize) {
        self.pending_cluster_requests.add(shard, 1);
    }

    /// Record a completed/cancelled cluster request leaving the same gauge shard.
    #[inline]
    #[cfg(any(feature = "redis-stream", test))]
    pub(crate) fn sub_pending_cluster_requests(&self, shard: usize) {
        self.pending_cluster_requests.sub(shard, 1);
    }

    /// Record one inbound client event (sharded hot counter).
    #[inline]
    pub(crate) fn inc_events_received(&self) {
        self.events_received.add(1);
    }

    /// Record `count` event deliveries (direct emits or broadcast recipients).
    #[inline]
    pub(crate) fn add_events_emitted(&self, count: u64) {
        self.events_emitted.add(count);
    }

    /// Record one broadcast call.
    #[inline]
    pub(crate) fn inc_broadcasts_total(&self) {
        self.broadcasts_total.add(1);
    }

    /// Record one cluster message published to the Redis Streams adapter.
    #[inline]
    #[cfg(any(feature = "redis-stream", test))]
    pub(crate) fn inc_cluster_published(&self) {
        self.cluster_published.add(1);
    }

    /// Record `count` accepted cluster messages consumed from Redis Streams.
    #[inline]
    #[cfg(any(feature = "redis-stream", test))]
    pub(crate) fn inc_cluster_received(&self, count: u64) {
        self.cluster_received.add(count);
    }

    /// Record the time spent delivering local broadcast targets on `shard` (the calling
    /// thread's thread-local shard by default; exposed for deterministic tests).
    #[inline]
    pub(crate) fn record_broadcast_duration(&self, elapsed: std::time::Duration) {
        self.broadcast_duration.record(elapsed);
    }

    /// Record the time spent running one event handler invocation.
    #[inline]
    pub(crate) fn record_event_handler_duration(&self, elapsed: std::time::Duration) {
        self.event_handler_duration.record(elapsed);
    }

    #[cfg(test)]
    fn add_events_emitted_on_shard(&self, shard: usize, value: u64) {
        self.events_emitted.add_on_shard(shard, value);
    }

    /// Record one shard consumer's lag. The common `shard < 32` path is a single relaxed
    /// atomic store, avoiding a global mutex on every XREAD loop iteration.
    #[cfg_attr(not(feature = "redis-stream"), allow(dead_code))]
    pub(crate) fn set_redis_stream_lag(&self, shard: usize, lag: u64) {
        if let Some(slot) = self.redis_stream_lags.get(shard) {
            slot.0.store(lag, Ordering::Relaxed);
            return;
        }
        let index = shard - REDIS_LAG_SHARD_COUNT;
        let mut overflow = self
            .redis_stream_lag_overflow
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if overflow.len() <= index {
            overflow.resize(index + 1, 0);
        }
        overflow[index] = lag;
        self.redis_stream_lag_overflow_used
            .store(true, Ordering::Release);
    }

    pub(crate) fn redis_stream_lag_max(&self) -> u64 {
        let mut max = self
            .redis_stream_lags
            .iter()
            .map(|slot| slot.0.load(Ordering::Relaxed))
            .max()
            .unwrap_or(0);
        if self.redis_stream_lag_overflow_used.load(Ordering::Acquire) {
            let overflow = self
                .redis_stream_lag_overflow
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if let Some(&lag) = overflow.iter().max() {
                max = max.max(lag);
            }
        }
        max
    }

    pub(crate) fn snapshot(&self) -> MetricsSnapshot {
        let (broadcast_duration_ns, broadcast_duration_count) = self.broadcast_duration.snapshot();
        let (event_handler_duration_ns, event_handler_duration_count) =
            self.event_handler_duration.snapshot();
        MetricsSnapshot {
            connections_total: self.connections_total.load(Ordering::Relaxed),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            sockets_total: self.sockets_total.load(Ordering::Relaxed),
            sockets_active: self.sockets_active.load(Ordering::Relaxed),
            events_received: self.events_received.sum(),
            events_emitted: self.events_emitted.sum(),
            broadcasts_total: self.broadcasts_total.sum(),
            cluster_published: self.cluster_published.sum(),
            cluster_received: self.cluster_received.sum(),
            dropped_inbound: self.dropped_inbound.load(Ordering::Relaxed),
            dropped_outbound: self.dropped_outbound.load(Ordering::Relaxed),
            ws_upgrades: self.ws_upgrades.load(Ordering::Relaxed),
            ack_timeouts: self.ack_timeouts.load(Ordering::Relaxed),
            pending_acks: self.pending_acks.sum(),
            pending_cluster_requests: self.pending_cluster_requests.sum(),
            outbound_queue_bytes: self
                .outbound_queue_bytes
                .iter()
                .map(|counter| counter.0.load(Ordering::Relaxed))
                .sum(),
            broadcast_duration_ns,
            broadcast_duration_count,
            event_handler_duration_ns,
            event_handler_duration_count,
            recovery_success: self.recovery_success.load(Ordering::Relaxed),
            recovery_missed_packets: self.recovery_missed_packets.load(Ordering::Relaxed),
            redis_stream_lag: self.redis_stream_lag_max(),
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
    /// Socket-level acknowledgements currently awaiting a client response.
    pub pending_acks: u64,
    /// Cluster adapter request/response operations currently awaiting replies.
    pub pending_cluster_requests: u64,
    /// Logical bytes currently queued in outbound transport queues (shared broadcast
    /// payloads are counted once per queued recipient frame).
    pub outbound_queue_bytes: u64,
    /// Cumulative time spent delivering local broadcast targets, in nanoseconds.
    pub broadcast_duration_ns: u64,
    /// Number of local broadcast deliveries sampled for `broadcast_duration_ns`.
    pub broadcast_duration_count: u64,
    /// Cumulative time spent running event handlers, in nanoseconds.
    pub event_handler_duration_ns: u64,
    /// Number of event handler invocations sampled for `event_handler_duration_ns`.
    pub event_handler_duration_count: u64,
    /// Successful connection-state recoveries.
    pub recovery_success: u64,
    /// Missed packets replayed by connection-state recovery.
    pub recovery_missed_packets: u64,
    /// Age in milliseconds of the newest cluster stream entry processed by this node's
    /// stream consumers, aggregated as the maximum across shards (0 when caught up).
    pub redis_stream_lag: u64,
    /// Failed Redis operations or background consumer connection attempts.
    pub redis_errors: u64,
    /// Background Redis consumers / heartbeats that recovered after one or more failures.
    pub redis_reconnects: u64,
}

impl MetricsSnapshot {
    /// Render the snapshot in the Prometheus text exposition format (`laravel_socketio_*`).
    pub fn to_prometheus(&self) -> String {
        let mut out = String::with_capacity(2048);
        let metrics: [(&str, &str, &str, u64); 21] = [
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
                "pending_acks",
                "gauge",
                "socket acknowledgements currently awaiting a response",
                self.pending_acks,
            ),
            (
                "pending_cluster_requests",
                "gauge",
                "cluster adapter requests currently awaiting replies",
                self.pending_cluster_requests,
            ),
            (
                "outbound_queue_bytes",
                "gauge",
                "logical bytes buffered in outbound transport queues",
                self.outbound_queue_bytes,
            ),
            (
                "recovery_success_total",
                "counter",
                "successful connection state recoveries",
                self.recovery_success,
            ),
            (
                "recovery_missed_packets_total",
                "counter",
                "missed packets replayed by connection state recovery",
                self.recovery_missed_packets,
            ),
            (
                "redis_stream_lag",
                "gauge",
                "age in milliseconds of the newest cluster stream entry processed by this node",
                self.redis_stream_lag,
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
        for (name, help, sum_ns, count) in [
            (
                "broadcast_duration_seconds",
                "local broadcast delivery duration",
                self.broadcast_duration_ns,
                self.broadcast_duration_count,
            ),
            (
                "event_handler_duration_seconds",
                "event handler execution duration",
                self.event_handler_duration_ns,
                self.event_handler_duration_count,
            ),
        ] {
            out.push_str("# HELP laravel_socketio_");
            out.push_str(name);
            out.push(' ');
            out.push_str(help);
            out.push('\n');
            out.push_str("# TYPE laravel_socketio_");
            out.push_str(name);
            out.push_str(" summary\n");
            out.push_str("laravel_socketio_");
            out.push_str(name);
            out.push_str("_sum ");
            out.push_str(&(sum_ns as f64 / 1_000_000_000.0).to_string());
            out.push('\n');
            out.push_str("laravel_socketio_");
            out.push_str(name);
            out.push_str("_count ");
            out.push_str(&count.to_string());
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
        metrics.inc_events_received();
        metrics.add_events_emitted(3);
        metrics.inc_events_received();
        metrics.inc_broadcasts_total();
        metrics.inc_cluster_published();
        metrics.inc_cluster_received(2);
        metrics.record_broadcast_duration(std::time::Duration::from_nanos(150));
        metrics.record_event_handler_duration(std::time::Duration::from_nanos(90));
        Metrics::dec(&metrics.sockets_active); // stays at zero

        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.connections_total, 1);
        assert_eq!(snapshot.connections_active, 1);
        assert_eq!(snapshot.events_received, 2);
        assert_eq!(snapshot.events_emitted, 3);
        assert_eq!(snapshot.broadcasts_total, 1);
        assert_eq!(snapshot.cluster_published, 1);
        assert_eq!(snapshot.cluster_received, 2);
        assert_eq!(snapshot.broadcast_duration_ns, 150);
        assert_eq!(snapshot.broadcast_duration_count, 1);
        assert_eq!(snapshot.event_handler_duration_ns, 90);
        assert_eq!(snapshot.event_handler_duration_count, 1);
        assert_eq!(snapshot.sockets_active, 0);

        let text = snapshot.to_prometheus();
        assert!(text.contains("# TYPE laravel_socketio_connections_active gauge\n"));
        assert!(text.contains("laravel_socketio_connections_active 1\n"));
        assert!(text.contains("# TYPE laravel_socketio_events_emitted_total counter\n"));
        assert!(text.contains("laravel_socketio_events_emitted_total 3\n"));
        assert_eq!(snapshot.outbound_queue_bytes, 0);

        for line in text.lines().filter(|line| !line.starts_with('#')) {
            let mut parts = line.split(' ');
            assert!(parts.next().unwrap().starts_with("laravel_socketio_"));
            let value = parts.next().unwrap();
            assert!(
                value.parse::<u64>().is_ok() || value.parse::<f64>().is_ok(),
                "unexpected Prometheus sample value: {value}"
            );
        }
    }
    #[test]
    fn pending_gauges_sum_shards_and_saturate_per_shard() {
        let metrics = Metrics::default();
        metrics.add_pending_acks(0, 2);
        metrics.add_pending_acks(15, 1);
        metrics.add_pending_acks(0, 2);
        metrics.sub_pending_acks(0, 3);
        metrics.sub_pending_acks(15, 5); // saturates at zero, never borrows from shard 0
        metrics.add_pending_cluster_requests(7);
        metrics.add_pending_cluster_requests(8);
        metrics.sub_pending_cluster_requests(7);
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.pending_acks, 1);
        assert_eq!(snapshot.pending_cluster_requests, 1);
        let prometheus = snapshot.to_prometheus();
        assert!(prometheus.contains("laravel_socketio_pending_acks 1\n"));
        assert!(prometheus.contains("laravel_socketio_pending_cluster_requests 1\n"));
    }

    #[test]
    fn sharded_hot_counters_sum_across_threads_and_explicit_shards() {
        let metrics = std::sync::Arc::new(Metrics::default());
        metrics.add_events_emitted_on_shard(0, 5);
        metrics.add_events_emitted_on_shard(15, 7);
        let mut handles = Vec::new();
        for _ in 0..8 {
            let metrics = std::sync::Arc::clone(&metrics);
            handles.push(std::thread::spawn(move || {
                for _ in 0..250 {
                    metrics.inc_events_received();
                    metrics.add_events_emitted(1);
                    metrics.inc_broadcasts_total();
                }
                metrics.inc_cluster_published();
                metrics.inc_cluster_received(1);
            }));
        }
        for handle in handles {
            handle.join().unwrap();
        }
        let snapshot = metrics.snapshot();
        assert_eq!(snapshot.events_received, 2_000);
        assert_eq!(snapshot.events_emitted, 2_012);
        assert_eq!(snapshot.broadcasts_total, 2_000);
        assert_eq!(snapshot.cluster_published, 8);
        assert_eq!(snapshot.cluster_received, 8);
    }

    #[test]
    fn sharded_outbound_queue_bytes_sum_and_subtract_per_connection_shard() {
        let metrics = Metrics::default();
        let first = metrics.next_outbound_shard();
        let second = metrics.next_outbound_shard();
        assert_ne!(first, second);
        metrics.add_outbound_queue_bytes(first, 11);
        metrics.add_outbound_queue_bytes(second, 22);
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 33);
        metrics.sub_outbound_queue_bytes(first, 11);
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 22);
        metrics.sub_outbound_queue_bytes(second, 22);
        assert_eq!(metrics.snapshot().outbound_queue_bytes, 0);
    }

    #[test]
    fn redis_stream_lag_max_uses_fixed_slots_and_overflow() {
        let metrics = Metrics::default();
        metrics.set_redis_stream_lag(3, 120);
        assert_eq!(metrics.redis_stream_lag_max(), 120);
        metrics.set_redis_stream_lag(40, 900);
        assert_eq!(metrics.redis_stream_lag_max(), 900);
        // Updating an overflow shard replaces its old value instead of keeping the maximum.
        metrics.set_redis_stream_lag(40, 300);
        assert_eq!(metrics.redis_stream_lag_max(), 300);
        metrics.set_redis_stream_lag(3, 0);
        assert_eq!(metrics.redis_stream_lag_max(), 300);
    }
}
