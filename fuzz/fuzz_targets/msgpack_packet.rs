#![no_main]

use laravel_socketio::packet::decode_msgpack;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(packet) = decode_msgpack(data) {
        // Re-encoding decoded packets must never panic either.
        let _ = packet.encode();
        let _ = packet.args();
    }
});