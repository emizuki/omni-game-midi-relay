mod common;
use bytes::Bytes;
use common::*;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
struct RawPeer(TlsStream<TcpStream>);
impl RawPeer {
    async fn connect(addr: std::net::SocketAddr, f: &Fixture) -> Self {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let mut tls = TlsConnector::from(f.client_tls.clone())
            .connect(
                rustls::pki_types::ServerName::try_from("localhost").unwrap(),
                tcp,
            )
            .await
            .unwrap();
        tls.write_all(format!("GET /ws HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {PROTOCOL}\r\n\r\n").as_bytes()).await.unwrap();
        tls.flush().await.unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            assert!(header.len() < 4096);
            header.push(tls.read_u8().await.unwrap());
        }
        assert!(
            std::str::from_utf8(&header)
                .unwrap()
                .contains("101 Switching Protocols")
        );
        Self(tls)
    }
    async fn frame(&mut self, fin: bool, op: u8, p: &[u8], masked: bool) {
        let mut b = vec![if fin { 0x80 | op } else { op }];
        let mask = if masked { 0x80 } else { 0 };
        if p.len() < 126 {
            b.push(mask | p.len() as u8);
        } else {
            b.push(mask | 126);
            b.extend((p.len() as u16).to_be_bytes());
        }
        if masked {
            let key = [1, 2, 3, 4];
            b.extend(key);
            b.extend(p.iter().enumerate().map(|(i, v)| v ^ key[i % 4]));
        } else {
            b.extend(p);
        }
        self.0.write_all(&b).await.unwrap();
        self.0.flush().await.unwrap();
    }
    async fn recv(&mut self) -> (u8, Vec<u8>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            let a = self.0.read_u8().await.unwrap();
            let b = self.0.read_u8().await.unwrap();
            assert_eq!(b & 128, 0);
            let n = match b & 127 {
                126 => self.0.read_u16().await.unwrap() as usize,
                127 => self.0.read_u64().await.unwrap() as usize,
                n => n as usize,
            };
            assert!(n <= 8192);
            let mut p = vec![0; n];
            self.0.read_exact(&mut p).await.unwrap();
            (a & 15, p)
        })
        .await
        .unwrap()
    }
    async fn close_code(&mut self) -> u16 {
        let (mut op, mut payload) = self.recv().await;
        if op == 1 {
            assert_eq!(
                serde_json::from_slice::<serde_json::Value>(&payload).unwrap()["type"],
                "error"
            );
            (op, payload) = self.recv().await;
        }
        assert_eq!(
            op, 8,
            "unexpected frame before close (including a second outstanding Ping)"
        );
        u16::from_be_bytes([payload[0], payload[1]])
    }
}
#[tokio::test]
async fn valid_tls_and_joined_control_echo() {
    let f = Fixture::new();
    let s = TestServer::spawn(f.config()).await;
    let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    assert_eq!(p.join("Music").await["room"], "music");
    p.send_binary(Bytes::from_static(b"\x02")).await;
    assert_eq!(p.recv_binary().await.as_ref(), b"\x02");
    p.close().await;
    s.shutdown().await;
}
#[tokio::test]
async fn upgrade_rejects_exact_path_query_and_subprotocol() {
    let f = Fixture::new();
    for (path, protocol, status) in [
        ("/wrong", Some(PROTOCOL), 404),
        ("/ws?room=x", Some(PROTOCOL), 404),
        ("/ws", None, 400),
        ("/ws", Some("wrong"), 400),
    ] {
        let s = TestServer::spawn(f.config()).await;
        let e = match WsPeer::connect(s.addr, f.client_tls.clone(), path, protocol).await {
            Ok(_) => panic!("accepted invalid upgrade"),
            Err(e) => e,
        };
        match e
            .downcast_ref::<tokio_tungstenite::tungstenite::Error>()
            .unwrap()
        {
            tokio_tungstenite::tungstenite::Error::Http(r) => {
                assert_eq!(r.status().as_u16(), status)
            }
            e => panic!("wrong failure {e}"),
        };
        s.shutdown().await;
    }
}
fn is_certificate_error(error: &(dyn std::error::Error + 'static)) -> bool {
    error
        .downcast_ref::<std::io::Error>()
        .and_then(|e| e.get_ref())
        .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        .is_some_and(|e| matches!(e, rustls::Error::InvalidCertificate(_)))
}
#[tokio::test]
async fn untrusted_root_and_wrong_hostname_fail_real_tls() {
    let f = Fixture::new();
    let other = Fixture::new();
    let s = TestServer::spawn(f.config()).await;
    let untrusted = WsPeer::connect(s.addr, other.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .err()
        .expect("untrusted certificate accepted");
    assert!(is_certificate_error(untrusted.as_ref()), "{untrusted}");
    s.shutdown().await;
    let s = TestServer::spawn(f.config()).await;
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let wrong_name = TlsConnector::from(f.client_tls.clone())
        .connect(
            rustls::pki_types::ServerName::try_from("wrong.example").unwrap(),
            tcp,
        )
        .await
        .expect_err("certificate accepted for the wrong hostname");
    assert!(is_certificate_error(&wrong_name), "{wrong_name}");
    s.shutdown().await;
}
#[test]
fn certificate_key_mismatch_and_empty_pem_fail_startup() {
    let f = Fixture::new();
    let other = Fixture::new();
    assert!(
        omni_game_midi_relay::tls::load_tls(
            &f.config().tls_cert_chain_path,
            &other.config().tls_private_key_path
        )
        .is_err()
    );
    std::fs::write(f.config().tls_cert_chain_path, "").unwrap();
    assert!(
        omni_game_midi_relay::tls::load_tls(
            &f.config().tls_cert_chain_path,
            &f.config().tls_private_key_path
        )
        .is_err()
    );
}
#[test]
fn corrupt_pem_is_reported_without_echoing_its_text() {
    use omni_game_midi_relay::tls::load_tls;
    let f = Fixture::new();
    let cert = f.config().tls_cert_chain_path;
    let key = f.config().tls_private_key_path;
    let message = |cert: &std::path::Path, key: &std::path::Path| match load_tls(cert, key) {
        Err(error) => error.to_string(),
        Ok(_) => panic!("accepted a corrupt PEM"),
    };
    // Recognisable text inside a well-formed PEM section whose body is not valid base64.
    let corrupt = |label: &str| {
        format!("-----BEGIN {label}-----\nSECRETMARKER-aaaa!!bbbb\n-----END {label}-----\n")
    };
    let bad_key = f.dir.path().join("bad-key.pem");
    std::fs::write(&bad_key, corrupt("PRIVATE KEY")).unwrap();
    assert_eq!(
        message(&cert, &bad_key),
        "tls_private_key_path: malformed PEM"
    );
    let bad_cert = f.dir.path().join("bad-cert.pem");
    std::fs::write(&bad_cert, corrupt("CERTIFICATE")).unwrap();
    assert_eq!(
        message(&bad_cert, &key),
        "tls_cert_chain_path: malformed PEM"
    );
    let no_pem = f.dir.path().join("no-pem.txt");
    std::fs::write(&no_pem, "SECRETMARKER but no PEM section at all\n").unwrap();
    assert_eq!(
        message(&cert, &no_pem),
        "tls_private_key_path: no PEM item found"
    );
    assert_eq!(
        message(&no_pem, &key),
        "tls_cert_chain_path: no certificate found"
    );
}
#[tokio::test]
async fn recoverable_errors_do_not_reset_join_deadline() {
    let f = Fixture::new();
    let mut c = f.config();
    c.timeouts.join = Duration::from_secs(3);
    let s = TestServer::spawn(c).await;
    let started = std::time::Instant::now();
    let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    p.send_text(r#"{"type":"join","room":""}"#).await;
    assert_eq!(p.recv_text().await["code"], "invalid_room");
    p.expect_fatal("join_timeout", 1008).await;
    // Restarted at the error, the deadline would land near five seconds instead of three.
    assert!(
        started.elapsed() < Duration::from_millis(4200),
        "join deadline moved: {:?}",
        started.elapsed()
    );
    s.shutdown().await;
}
#[tokio::test]
async fn wrong_pong_and_peer_ping_do_not_extend_heartbeat() {
    let f = Fixture::new();
    let mut c = f.config();
    c.timeouts.heartbeat_interval = Duration::from_secs(1);
    c.timeouts.heartbeat_timeout = Duration::from_secs(2);
    let s = TestServer::spawn(c).await;
    let mut p = RawPeer::connect(s.addr, &f).await;
    let (op, payload) = p.recv().await;
    assert_eq!(op, 9);
    assert_eq!(payload.len(), 8);
    p.frame(true, 10, b"wrong", true).await;
    p.frame(true, 9, b"peer", true).await;
    let (op, payload) = p.recv().await;
    assert_eq!((op, payload), (10, b"peer".to_vec()));
    assert_eq!(p.close_code().await, 1001);
    s.shutdown().await;
}
#[tokio::test]
async fn matching_pong_allows_next_distinct_ping() {
    let f = Fixture::new();
    let mut c = f.config();
    c.timeouts.heartbeat_interval = Duration::from_secs(1);
    c.timeouts.heartbeat_timeout = Duration::from_secs(2);
    let s = TestServer::spawn(c).await;
    let mut p = RawPeer::connect(s.addr, &f).await;
    let (_, one) = p.recv().await;
    p.frame(true, 10, &one, true).await;
    let (op, two) = p.recv().await;
    assert_eq!(op, 9);
    assert_ne!(one, two);
    p.frame(true, 10, &two, true).await;
    s.shutdown().await;
}
#[tokio::test]
async fn malformed_frames_and_invalid_utf8_use_protocol_close_codes() {
    let f = Fixture::new();
    for (op, payload, masked, want) in [
        (2, b"\x02".as_slice(), false, 1002),
        (1, b"\xff".as_slice(), true, 1007),
    ] {
        let s = TestServer::spawn(f.config()).await;
        let mut p = RawPeer::connect(s.addr, &f).await;
        p.frame(true, op, payload, masked).await;
        assert_eq!(p.close_code().await, want);
        s.shutdown().await;
    }
}
#[tokio::test]
async fn fragmented_binary_is_assembled_before_shape_validation() {
    let f = Fixture::new();
    let s = TestServer::spawn(f.config()).await;
    let mut p = RawPeer::connect(s.addr, &f).await;
    p.frame(true, 1, br#"{"type":"join","room":"a"}"#, true)
        .await;
    p.recv().await;
    let raw = [1, 0, 0, 0, 0, 0, 0, 0, 1];
    p.frame(false, 2, &raw[..4], true).await;
    p.frame(true, 0, &raw[4..], true).await;
    let (op, b) = p.recv().await;
    assert_eq!((op, b), (2, raw.to_vec()));
    s.shutdown().await;
}
#[tokio::test]
async fn app_rate_precedes_schema_and_size_precedes_rate() {
    let f = Fixture::new();
    for (oversize, want) in [(false, "rate_limited"), (true, "message_too_large")] {
        let mut c = f.config();
        c.limits.message_burst = 1;
        c.limits.messages_per_second = 1;
        c.limits.max_text_bytes = 64;
        let s = TestServer::spawn(c).await;
        let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
            .await
            .unwrap();
        p.join("a").await;
        let input = if oversize {
            "x".repeat(65)
        } else {
            "invalid".to_owned()
        };
        p.send_text(&input).await;
        assert_eq!(p.recv_text().await["code"], want);
        assert_eq!(p.close_code().await, if oversize { 1009 } else { 1008 });
        s.shutdown().await;
    }
}
#[tokio::test]
async fn additional_midi_budget_is_recoverable_and_membership_checked_first() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.midi_burst = 1;
    c.limits.midi_messages_per_5_seconds = 5;
    let s = TestServer::spawn(c).await;
    let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    let data = Bytes::from_static(b"\x03\x00\x01aX");
    p.send_binary(data.clone()).await;
    assert_eq!(p.recv_text().await["code"], "not_joined");
    p.join("a").await;
    p.send_binary(data.clone()).await;
    assert_eq!(p.recv_text().await["recipient_count"], 0);
    p.send_binary(data.clone()).await;
    assert_eq!(p.recv_text().await["code"], "share_rate_limited");
    tokio::time::sleep(Duration::from_secs(1)).await;
    p.send_binary(data).await;
    assert_eq!(p.recv_text().await["recipient_count"], 0);
    p.send_binary(Bytes::from_static(b"\x02")).await;
    p.recv_binary().await;
    p.close().await;
    s.shutdown().await;
}
#[tokio::test]
async fn combined_handshake_deadline_closes_idle_tcp() {
    let f = Fixture::new();
    let mut c = f.config();
    c.timeouts.handshake = Duration::from_secs(1);
    let s = TestServer::spawn(c).await;
    let mut tcp = TcpStream::connect(s.addr).await.unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), tcp.read_u8())
            .await
            .unwrap()
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    s.shutdown().await;
}

#[tokio::test]
async fn unfinished_fragment_sequence_is_bounded_before_final_frame() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.max_midi_bytes = 32;
    c.limits.max_text_bytes = 64;
    c.limits.message_burst = 2;
    let s = TestServer::spawn(c).await;
    let mut p = RawPeer::connect(s.addr, &f).await;
    p.frame(true, 1, br#"{"type":"join","room":"a"}"#, true)
        .await;
    p.recv().await;
    let mut midi = vec![3, 0, 255];
    midi.extend_from_slice(&[b'a'; 255]);
    midi.extend_from_slice(&[7; 32]);
    p.frame(false, 2, &midi[..200], true).await;
    p.frame(true, 0, &midi[200..], true).await;
    let (op, ack) = p.recv().await;
    assert_eq!(op, 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&ack).unwrap()["type"],
        "share_accepted"
    );
    midi.push(7);
    p.frame(false, 2, &midi[..200], true).await;
    p.frame(false, 0, &midi[200..], true).await;
    assert_eq!(p.close_code().await, 1009);
    s.shutdown().await;
}
#[tokio::test]
async fn peer_control_frames_do_not_consume_application_budget() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.message_burst = 1;
    c.limits.messages_per_second = 1;
    let s = TestServer::spawn(c).await;
    let mut p = RawPeer::connect(s.addr, &f).await;
    for value in [b"first".as_slice(), b"second".as_slice()] {
        p.frame(true, 9, value, true).await;
        let (op, pong) = p.recv().await;
        assert_eq!((op, pong), (10, value.to_vec()));
    }
    p.frame(true, 1, br#"{"type":"join","room":"a"}"#, true)
        .await;
    let (op, joined) = p.recv().await;
    assert_eq!(op, 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&joined).unwrap()["type"],
        "joined"
    );
    s.shutdown().await;
}

#[tokio::test]
async fn object_valued_operation_is_fatal_on_real_wss() {
    let f = Fixture::new();
    for request in [
        r#"{"type":{"join":null},"room":"a"}"#,
        r#"{"type":{"leave":null}}"#,
    ] {
        let s = TestServer::spawn(f.config()).await;
        let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
            .await
            .unwrap();
        p.send_text(request).await;
        let error = p.recv_text().await;
        assert_eq!(error["type"], "error");
        assert_eq!(error["code"], "invalid_message");
        assert_eq!(p.close_code().await, 1008);
        s.shutdown().await;
    }
}

#[tokio::test]
async fn handshake_deadline_also_covers_the_upgrade_after_tls() {
    let f = Fixture::new();
    let mut c = f.config();
    c.timeouts.handshake = Duration::from_secs(1);
    let s = TestServer::spawn(c).await;
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let mut tls = TlsConnector::from(f.client_tls.clone())
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            tcp,
        )
        .await
        .unwrap();
    // TLS is complete and no upgrade request follows: the server must still hang up on time.
    let mut byte = [0u8; 1];
    let hung_up = tokio::time::timeout(Duration::from_secs(4), tls.read(&mut byte)).await;
    assert!(
        matches!(hung_up, Ok(Ok(0)) | Ok(Err(_))),
        "connection stayed open after TLS without an upgrade request"
    );
    s.shutdown().await;
}
#[tokio::test]
async fn text_limit_is_inclusive() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.max_text_bytes = 64;
    let s = TestServer::spawn(c).await;
    let join = |room_len: usize| format!(r#"{{"type":"join","room":"{}"}}"#, "a".repeat(room_len));
    assert_eq!(join(39).len(), 64);
    let mut at_limit = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    at_limit.send_text(&join(39)).await;
    assert_eq!(at_limit.recv_text().await["type"], "joined");
    let mut over = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    over.send_text(&join(40)).await;
    over.expect_fatal("message_too_large", 1009).await;
    s.shutdown().await;
}
#[tokio::test]
async fn oversized_binary_is_reported_before_the_rate_limit() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.message_burst = 1;
    c.limits.messages_per_second = 1;
    c.limits.max_midi_bytes = 32;
    let s = TestServer::spawn(c).await;
    let mut p = WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap();
    p.join("a").await; // spends the only application token
    let mut oversize = vec![3, 0, 1, b'a'];
    oversize.extend_from_slice(&[7; 33]);
    p.send_binary(oversize.into()).await;
    p.expect_fatal("message_too_large", 1009).await;
    s.shutdown().await;
}
