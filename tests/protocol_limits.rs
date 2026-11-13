use bytes::Bytes;
use omni_game_midi_relay::{config::Config, protocol::*};
fn config(extra: &str) -> Config {
    Config::from_toml(&format!("listen_addr = '127.0.0.1:0'\n{extra}")).unwrap()
}
#[test]
fn error_code_wire_names_are_stable() {
    for (code, name) in [
        (ErrorCode::InvalidRoom, "invalid_room"),
        (ErrorCode::AlreadyJoined, "already_joined"),
        (ErrorCode::NotJoined, "not_joined"),
        (ErrorCode::RoomFull, "room_full"),
        (ErrorCode::ShareRateLimited, "share_rate_limited"),
        (ErrorCode::InvalidMessage, "invalid_message"),
        (ErrorCode::MessageTooLarge, "message_too_large"),
        (ErrorCode::RateLimited, "rate_limited"),
        (ErrorCode::SlowConsumer, "slow_consumer"),
        (ErrorCode::JoinTimeout, "join_timeout"),
        (ErrorCode::HeartbeatTimeout, "heartbeat_timeout"),
        (ErrorCode::WriteTimeout, "write_timeout"),
        (ErrorCode::ServerShutdown, "server_shutdown"),
    ] {
        // Client-facing identifiers are a stable protocol contract (spec section 10).
        assert_eq!(code.as_str(), name);
        let wire = encode_server(ServerMessage::Error { code });
        assert_eq!(
            wire.to_text().unwrap(),
            format!(r#"{{"type":"error","code":"{name}"}}"#)
        );
    }
}
#[test]
fn play_bits_and_packet_shapes() {
    for n in [i64::MIN, -1, 0, 1, i64::MAX] {
        let mut raw = vec![1];
        raw.extend(n.to_be_bytes());
        let p = parse_binary(Bytes::from(raw.clone()), 32).unwrap();
        assert_eq!(p.kind, PacketKind::Play);
        assert_eq!(p.bytes.as_ref(), raw);
        raw.push(0);
        assert_eq!(
            parse_binary(raw.into(), 32).unwrap_err(),
            ErrorCode::InvalidMessage
        );
    }
    for raw in [vec![], vec![2, 0], vec![4], vec![1, 0]] {
        assert!(parse_binary(raw.into(), 32).is_err());
    }
    assert_eq!(
        parse_binary(
            Bytes::from_static(
                b"\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00"
            ),
            32
        )
        .unwrap()
        .kind,
        PacketKind::Stop
    );
}

#[test]
fn v2_stop_preserves_id_and_rejects_other_lengths() {
    let raw =
        Bytes::from_static(b"\x02\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c\x0d\x0e\x0f");
    let packet = parse_binary(raw.clone(), 1).unwrap();
    assert_eq!(packet.kind, PacketKind::Stop);
    assert_eq!(packet.bytes, raw);
    for length in [0, 1, 2, 16, 18] {
        let mut invalid = vec![2];
        invalid.resize(length, 0);
        assert_eq!(
            parse_binary(invalid.into(), 1).unwrap_err(),
            ErrorCode::InvalidMessage,
            "accepted Stop of length {length}"
        );
    }
}
#[test]
fn room_canonicalization_and_unicode_boundaries() {
    assert_eq!(
        RoomName::parse("  ĐÀN  ").unwrap(),
        RoomName::parse("đa\u{0300}n").unwrap()
    );
    assert_eq!(RoomName::parse("ΟΣ").unwrap().as_str(), "ος");
    for raw in [
        "".to_owned(),
        "a".repeat(65),
        "🎵".repeat(65),
        "İ".repeat(64),
        "a\u{200b}b".to_owned(),
        "a\u{2028}b".to_owned(),
        "a\u{2029}b".to_owned(),
    ] {
        assert!(RoomName::parse(&raw).is_err());
    }
    // Spec step 1 counts raw UTF-8 bytes before trimming: 257 are rejected, 256 trim down to "a".
    assert!(RoomName::parse(&format!("a{}", " ".repeat(256))).is_err());
    assert_eq!(
        RoomName::parse(&format!("a{}", " ".repeat(255)))
            .unwrap()
            .as_str(),
        "a"
    );
    assert_eq!(
        RoomName::parse(&"🎵".repeat(64)).unwrap().as_str(),
        "🎵".repeat(64)
    );
    assert_ne!(
        RoomName::parse("a b").unwrap(),
        RoomName::parse("a  b").unwrap()
    );
}
#[test]
fn strict_json_requests() {
    assert_eq!(
        parse_request(r#"{"type":"join","room":"a"}"#).unwrap(),
        Request::Join { room: "a".into() }
    );
    assert_eq!(
        parse_request(r#"{"type":"leave"}"#).unwrap(),
        Request::Leave
    );
    assert_eq!(
        parse_request(r#"{"type":"\u006aoin","room":"a"}"#).unwrap(),
        Request::Join { room: "a".into() }
    );
    for raw in [
        r#"{"type":"join","room":"a","room":"b"}"#,
        r#"{"type":"join","type":"leave","room":"a"}"#,
        r#"{"type":"leave","room":"a"}"#,
        r#"{"type":"join","room":"a","target":"x"}"#,
        r#"{"type":"join"}"#,
        r#"{"type":{"join":null},"room":"a"}"#,
        r#"{"type":{"leave":null}}"#,
        r#"{"type":0,"room":"a"}"#,
        r#"{"type":false,"room":"a"}"#,
        r#"{"type":["join"],"room":"a"}"#,
        r#"{"type":null,"room":"a"}"#,
        r#"[]"#,
    ] {
        assert_eq!(parse_request(raw).unwrap_err(), ErrorCode::InvalidMessage);
    }
}
fn midi(name: &[u8], data: &[u8]) -> Bytes {
    let mut b = vec![3];
    b.extend((name.len() as u16).to_be_bytes());
    b.extend(name);
    b.extend(data);
    b.into()
}
#[test]
fn midi_envelope_and_content_limits() {
    let valid = midi(b"a.mid", &[9; 32]);
    assert_eq!(parse_binary(valid.clone(), 32).unwrap().bytes, valid);
    assert_eq!(
        parse_binary(midi(b"a", &[9; 33]), 32).unwrap_err(),
        ErrorCode::MessageTooLarge
    );
    for name in [
        b"".as_slice(),
        b"/a",
        br"a\b",
        b".",
        b"..",
        b"\xff",
        b"a\x00",
        "a\u{200b}".as_bytes(),
        "a\u{2028}".as_bytes(),
        "a\u{2029}".as_bytes(),
    ] {
        assert_eq!(
            parse_binary(midi(name, b"x"), 32).unwrap_err(),
            ErrorCode::InvalidMessage
        );
    }
    assert!(parse_binary(midi(&[b'a'; 255], b"x"), 32).is_ok());
    for b in [
        midi(&[b'a'; 256], b"x"),
        midi(b"a", b""),
        Bytes::from_static(&[3, 0, 5, b'a']),
        Bytes::from_static(&[3, 0]),
    ] {
        assert!(parse_binary(b, 32).is_err());
    }
}
#[test]
fn queue_fits_encoded_unicode_text_and_binary() {
    let c = "max_connections=64\nmax_connections_per_ip=64\nmax_members_per_room=16\nmax_midi_bytes=32\noutbound_queue_bytes=";
    for n in [290, 301] {
        assert!(config(&format!("{c}{n}")).validate().is_err());
    }
    assert!(config(&format!("{c}302")).validate().is_ok());
    for room in ["🎵".repeat(64), r"\".repeat(64), r#"""#.repeat(64)] {
        assert!(
            encode_server(ServerMessage::Members {
                room: &room,
                member_count: 16
            })
            .len()
                <= 302
        );
    }
    let high = "max_members_per_room=1024\nmax_midi_bytes=32\noutbound_queue_bytes=";
    for n in [302, 303] {
        assert!(config(&format!("{high}{n}")).validate().is_err());
    }
    let high_config = config(&format!("{high}304")).validate().unwrap();
    assert!(
        encode_server(ServerMessage::Members {
            room: &"🎵".repeat(64),
            member_count: 1024
        })
        .len()
            <= high_config.config.limits.outbound_queue_bytes
    );
}
#[test]
fn queue_must_also_fit_the_largest_binary_packet() {
    // 3 + 255 + 1000 = 1258 bytes, far above the 302-byte text bound: only the binary term applies.
    let c = "max_connections=64\nmax_connections_per_ip=64\nmax_members_per_room=16\nmax_midi_bytes=1000\noutbound_queue_bytes=";
    assert!(config(&format!("{c}1257")).validate().is_err());
    assert!(config(&format!("{c}1258")).validate().is_ok());
}
#[test]
fn invalid_configuration_relationships_are_rejected() {
    for extra in [
        "max_connections=1",
        "max_connections=20\nmax_connections_per_ip=21",
        "message_burst=0",
        "max_midi_bytes=-1",
        "max_rooms=4",
        "heartbeat_timeout_seconds=20",
        "join_timeout_seconds=9223372036854775807",
    ] {
        assert!(
            Config::from_toml(&format!("listen_addr='127.0.0.1:0'\n{extra}"))
                .and_then(Config::validate)
                .is_err(),
            "{extra}"
        );
    }
    assert!(Config::from_toml("listen_addr='bad'").is_err());
    // The per-IP cap may equal the process-wide cap.
    assert!(
        config("max_connections=20\nmax_connections_per_ip=20")
            .validate()
            .is_ok()
    );
}
#[test]
fn configuration_errors_say_what_and_where() {
    let text = |extra: &str| format!("listen_addr='127.0.0.1:0'\n{extra}");
    let typo = Config::from_toml(&text("max_conections=5\n"))
        .unwrap_err()
        .to_string();
    assert!(typo.contains("max_conections"), "{typo}");
    assert!(typo.contains("line 2"), "{typo}");
    let wrong_type = Config::from_toml(&text("max_connections='many'\n"))
        .unwrap_err()
        .to_string();
    assert!(wrong_type.contains("line 2"), "{wrong_type}");
    let relation = Config::from_toml(&text("outbound_queue_bytes=1000\n"))
        .unwrap()
        .validate()
        .unwrap_err()
        .to_string();
    assert!(relation.contains("outbound_queue_bytes"), "{relation}");
}

#[test]
fn derived_write_buffer_overhead_must_fit_platform_capacity() {
    let mut c = config("");
    c.limits.max_midi_bytes = isize::MAX as usize - 258;
    c.limits.outbound_queue_bytes = isize::MAX as usize;
    assert!(c.validate().is_err());
}
