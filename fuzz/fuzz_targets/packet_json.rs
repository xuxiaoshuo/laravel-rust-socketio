#![no_main]

use bytes::Bytes;
use laravel_socketio::packet::Decoder;
use libfuzzer_sys::fuzz_target;

// Text packets and binary attachments of the default JSON Socket.IO parser. Every byte
// becomes one binary attachment candidate after a successful header parse.
fuzz_target!(|data: &[u8]| {
    let mut decoder = Decoder::new();
    if let Ok(text) = std::str::from_utf8(data) {
        let _ = decoder.decode_text(text);
    }
    let _ = decoder.decode_binary(Bytes::copy_from_slice(data));
});