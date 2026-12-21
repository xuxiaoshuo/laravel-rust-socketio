//! Small helpers shared across the crate.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use uuid::Uuid;

/// FNV-1a hasher for the crate's internal routing tables (rooms, handlers, sockets, acks).
///
/// The starting state is XORed with a per-process random seed so an untrusted client cannot
/// cheaply craft colliding room or event names for the tables, while still using the much
/// cheaper FNV mixing function.
#[derive(Clone)]
pub(crate) struct FnvHasher(u64);

impl Default for FnvHasher {
    fn default() -> Self {
        static SEED: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        let seed = *SEED.get_or_init(|| {
            let bytes = Uuid::new_v4();
            u64::from_le_bytes(bytes.as_bytes()[..8].try_into().expect("uuid is 16 bytes"))
        });
        Self(seed ^ 0xcbf29ce484222325)
    }
}

impl Hasher for FnvHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        let mut hash = self.0;
        for &byte in bytes {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        self.0 = hash;
    }
}

pub(crate) type FnvBuildHasher = BuildHasherDefault<FnvHasher>;
pub(crate) type FastHashMap<K, V> = HashMap<K, V, FnvBuildHasher>;
pub(crate) type FastHashSet<T> = HashSet<T, FnvBuildHasher>;

/// A URL-safe random id (`len` bytes of entropy, base64url encoded without padding).
///
/// Used for Engine.IO session ids, Socket.IO socket ids, recovery pids, cluster request
/// ids and node ids.
pub fn random_id(len: usize) -> String {
    // 16 bytes (one UUIDv4) cover every id this crate generates (max 16); only ids longer
    // than that pay for a second UUID. A stack buffer avoids a temporary Vec allocation.
    let take = len.clamp(1, 32);
    let mut bytes = [0u8; 32];
    bytes[..16].copy_from_slice(Uuid::new_v4().as_bytes());
    if take > 16 {
        bytes[16..].copy_from_slice(Uuid::new_v4().as_bytes());
    }
    URL_SAFE_NO_PAD.encode(&bytes[..take])
}

/// A cheap monotonic local recovery offset (`local-<millis>-<seq>`), used for `.local()`
/// broadcasts that never enter the cluster stream. Avoids UUID generation + base64 on every
/// local broadcast while staying unique and ordered on this node.
pub(crate) fn local_offset() -> String {
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0);
    let seq = SEQ.fetch_add(1, Ordering::Relaxed);
    let mut offset = String::with_capacity(36);
    let _ = write!(offset, "local-{millis}-{seq}");
    offset
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_url_safe_and_unique() {
        let a = random_id(15);
        let b = random_id(15);
        assert_ne!(a, b);
        assert!(!a.is_empty());
        assert!(
            a.chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        );
    }

    #[test]
    fn random_ids_match_requested_lengths_up_to_32() {
        for len in [1usize, 8, 12, 15, 16, 20, 32] {
            let id = random_id(len);
            let expected = URL_SAFE_NO_PAD.encode(vec![0u8; len]);
            assert_eq!(id.len(), expected.len(), "len {len}");
            assert!(
                id.chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
            );
        }
        // Lengths are clamped to 1..=32.
        assert_eq!(random_id(0).len(), 2);
        assert_eq!(random_id(64).len(), URL_SAFE_NO_PAD.encode([0u8; 32]).len());
    }

    #[test]
    fn local_offsets_are_prefixed_and_unique() {
        let first = local_offset();
        let second = local_offset();
        assert!(first.starts_with("local-"));
        assert!(second.starts_with("local-"));
        assert_ne!(first, second);
        assert!(
            first
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        );
    }

    #[test]
    fn fast_hasher_is_deterministic_per_build_and_distributes_keys() {
        use std::hash::BuildHasher;
        let build = FnvBuildHasher::default();
        assert_eq!(build.hash_one("room:42"), build.hash_one("room:42"));
        let mut map: FastHashMap<String, u32> = FastHashMap::default();
        for index in 0..1000u32 {
            map.insert(format!("socket-{index}"), index);
        }
        assert_eq!(map.len(), 1000);
        assert_eq!(map.get("socket-777"), Some(&777));

        let mut set: FastHashSet<&str> = FastHashSet::default();
        assert!(set.insert("lobby"));
        assert!(!set.insert("lobby"));
    }
}
