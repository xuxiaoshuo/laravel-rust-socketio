//! Small helpers shared across the crate.

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use uuid::Uuid;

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
}