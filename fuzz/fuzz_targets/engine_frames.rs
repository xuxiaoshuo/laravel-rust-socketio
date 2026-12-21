#![no_main]

use laravel_socketio::engine::{decode_payload, parse_text_packet, parse_ws_binary, parse_ws_text};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = parse_text_packet(text);
        let _ = parse_ws_text(text);
        let _ = decode_payload(text, 1_000_000);
    }
    let _ = parse_ws_binary(data);
});