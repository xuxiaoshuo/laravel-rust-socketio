#![no_main]

use laravel_socketio::engine::parse_ws_binary;
use laravel_socketio::packet::Decoder;
use libfuzzer_sys::fuzz_target;

// Engine.IO WebSocket binary frames (base64 attachment decode) and the Socket.IO decoder fed
// with arbitrary bytes as attachments.
fuzz_target!(|data: &[u8]| {
    if let Ok(packet) = parse_ws_binary(data) {
        let _ = packet.encode_ws();
        let _ = packet.encode_polling();
    }
    let mut decoder = Decoder::new();
    let _ = decoder.decode_binary(bytes::Bytes::copy_from_slice(data));
});