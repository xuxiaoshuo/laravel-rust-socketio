#![no_main]

use laravel_socketio::engine::{EnginePacket, decode_payload};
use laravel_socketio::packet::Decoder;
use libfuzzer_sys::fuzz_target;

// Engine.IO polling payloads: split on the record separator, then feed every text message
// into the Socket.IO decoder (including binary attachment headers).
fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        if let Ok(packets) = decode_payload(text, 1_000_000) {
            let mut decoder = Decoder::new();
            for packet in packets {
                if let EnginePacket::Message(message) = packet {
                    let _ = message.as_str();
                    let _ = decoder.decode_text(message.as_str());
                }
            }
        }
    }
});