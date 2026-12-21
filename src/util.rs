//! Small helpers shared across the crate.

use std::collections::{HashMap, HashSet};
use std::hash::{BuildHasherDefault, Hasher};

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
    // Two UUIDv4 values give 32 random bytes, enough for any id we generate.
    let mut bytes = Vec::with_capacity(32);
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    bytes.extend_from_slice(Uuid::new_v4().as_bytes());
    let take = len.clamp(1, bytes.len());
    URL_SAFE_NO_PAD.encode(&bytes[..take])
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
        assert!(a.chars().all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'));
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