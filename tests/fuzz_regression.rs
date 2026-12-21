//! Deterministic parser regression driver mirroring the `fuzz/` cargo-fuzz targets.
//!
//! Runs on stable Rust in CI: no panic / hang on short exhaustive inputs plus seeded mutations
//! of valid Engine.IO / Socket.IO frames and MessagePack packets.
use bytes::Bytes;
use laravel_socketio::engine::{
    EnginePacket, decode_payload, parse_text_packet, parse_ws_binary, parse_ws_text,
};
use laravel_socketio::packet::Decoder;

fn exercise(input: &[u8]) {
    if let Ok(text) = std::str::from_utf8(input) {
        let _ = parse_text_packet(text);
        let _ = parse_ws_text(text);
        if let Ok(packets) = decode_payload(text, 1_000_000) {
            let mut decoder = Decoder::new();
            for packet in packets {
                if let EnginePacket::Message(message) = packet {
                    let _ = decoder.decode_text(message.as_str());
                }
            }
        }
        let mut decoder = Decoder::new();
        let _ = decoder.decode_text(text);
        let _ = decoder.decode_binary(Bytes::copy_from_slice(input));
    }
    if let Ok(packet) = parse_ws_binary(input) {
        let _ = packet.encode_ws();
        let _ = packet.encode_polling();
    }
    let mut decoder = Decoder::new();
    let _ = decoder.decode_binary(Bytes::copy_from_slice(input));
    #[cfg(feature = "msgpack")]
    if let Ok(packet) = laravel_socketio::packet::decode_msgpack(input) {
        let _ = packet.encode();
        let _ = packet.args();
    }
}

#[test]
fn short_exhaustive_inputs_never_panic() {
    const ALPHABET: &[u8] = &[
        0, 1, 2, 3, 4, 5, 6, b'/', b',', b'"', b'\\', b'{', b'}', b'[', b']', b'-', 0x1e, 0xff,
        0xc0, 0xc1, 0x81, 0x91, 0x92, 0xd9,
    ];
    for &a in ALPHABET {
        exercise(&[a]);
        for &b in ALPHABET {
            exercise(&[a, b]);
            for &c in ALPHABET {
                exercise(&[a, b, c]);
            }
        }
    }
}

#[test]
fn mutated_protocol_seeds_never_panic() {
    const SEEDS: &[&[u8]] = &[
        b"0{\"sid\":\"abc\",\"upgrades\":[\"websocket\"],\"pingInterval\":25000,\"pingTimeout\":20000}",
        b"40{\"sid\":\"s\",\"pid\":\"p\"}",
        b"42[\"hello\",{\"n\":1}]",
        b"421[\"whoami\"]",
        b"451-[\"bin\",{\"_placeholder\":true,\"num\":0}]",
        b"51-[\"ack\",{\"_placeholder\":true,\"num\":0}]",
        b"43[1,2]",
        b"42[\"a\"]\x1e42[\"b\"]",
        b"bAQIDBA==",
        b"\x83\xa1t\x01\xa3nsp\xa1/\xa4data\x90",
        b"\x85\xa1t\x02\xa3nsp\xa1/\xa4data\x92\xa1x\x01\xa2id\x01",
        b"\xc1\xc0\xff\x81\x81\x81\x81\x81\x81\x81",
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for seed in SEEDS {
        for _ in 0..400 {
            let mut input = seed.to_vec();
            let mutations = (next() % 5) as usize + 1;
            for _ in 0..mutations {
                if input.is_empty() {
                    input.push((next() & 0xff) as u8);
                    continue;
                }
                match next() % 4 {
                    0 => {
                        let index = (next() as usize) % input.len();
                        input[index] = (next() & 0xff) as u8;
                    }
                    1 => {
                        let index = (next() as usize) % input.len();
                        input.insert(index, (next() & 0xff) as u8);
                    }
                    2 => {
                        let index = (next() as usize) % input.len();
                        input.remove(index);
                    }
                    _ => {
                        let index = (next() as usize) % (input.len() + 1);
                        input.truncate(index);
                    }
                }
            }
            exercise(&input);
        }
    }
    for length in 0..48usize {
        for _ in 0..64 {
            let mut input = vec![0u8; length];
            for byte in &mut input {
                *byte = (next() & 0xff) as u8;
            }
            exercise(&input);
        }
    }
}

#[test]
fn decoder_recovers_after_malformed_packets() {
    let mut decoder = Decoder::new();
    assert!(decoder.decode_text("garbage").is_err());
    assert!(!decoder.is_pending());
    assert!(decoder.decode_binary(Bytes::from_static(b"x")).is_err());
    let packet = decoder
        .decode_text("2[\"hello\",1]")
        .expect("decoder should still accept valid packets")
        .expect("text packet completes immediately");
    assert_eq!(packet.event_name().as_deref(), Some("hello"));
}
