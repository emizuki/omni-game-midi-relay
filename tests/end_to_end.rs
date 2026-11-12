mod common;
use bytes::Bytes;
use common::*;
use futures_util::StreamExt;
use omni_game_midi_relay::{server::serve, tls::load_tls};
use std::{net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::watch,
    task::JoinHandle,
};
impl WsPeer {
    async fn leave(&mut self) {
        self.send_text(r#"{"type":"leave"}"#).await;
        assert_eq!(self.recv_text().await["type"], "left");
    }
    async fn recv_members(&mut self, count: usize) {
        let v = self.recv_text().await;
        assert_eq!(v["type"], "members");
        assert_eq!(v["member_count"], count);
    }
    async fn assert_quiet(&mut self) {
        assert!(
            tokio::time::timeout(Duration::from_millis(100), self.0.next())
                .await
                .is_err(),
            "unexpected room traffic/history"
        );
    }
}
async fn peer(addr: SocketAddr, f: &Fixture) -> WsPeer {
    WsPeer::connect(addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
        .await
        .unwrap()
}
fn packet(timestamp: i64) -> Bytes {
    let mut v = vec![1];
    v.extend_from_slice(&timestamp.to_be_bytes());
    v.into()
}
#[tokio::test]
async fn share_is_transient_and_commands_are_room_local() {
    let f = Fixture::new();
    let s = TestServer::spawn(f.config()).await;
    let mut a = peer(s.addr, &f).await;
    let mut b = peer(s.addr, &f).await;
    let mut outside = peer(s.addr, &f).await;
    a.join("music").await;
    assert_eq!(b.join("MUSIC").await["member_count"], 2);
    a.recv_members(2).await;
    outside.join("other").await;
    let shared = Bytes::from_static(b"\x03\x00\x05a.midMThdopaque");
    a.send_binary(shared.clone()).await;
    assert_eq!(b.recv_binary().await, shared);
    let ack = a.recv_text().await;
    assert_eq!(ack["type"], "share_accepted");
    assert_eq!(ack["recipient_count"], 1);
    outside.assert_quiet().await;
    a.send_binary(packet(i64::MAX)).await;
    assert_eq!(a.recv_binary().await, packet(i64::MAX));
    assert_eq!(b.recv_binary().await, packet(i64::MAX));
    b.leave().await;
    a.recv_members(1).await;
    b.join("other").await;
    outside.recv_members(2).await;
    a.send_binary(Bytes::from_static(b"\x02")).await;
    a.recv_binary().await;
    b.assert_quiet().await;
    b.leave().await;
    outside.recv_members(1).await;
    b.join("music").await;
    a.recv_members(2).await;
    b.assert_quiet().await;
    a.close().await;
    b.recv_members(1).await;
    b.send_binary(Bytes::from_static(b"\x02")).await;
    assert_eq!(b.recv_binary().await.as_ref(), b"\x02");
    b.leave().await;
    assert_eq!(b.join("music").await["member_count"], 1);
    b.assert_quiet().await;
    s.shutdown().await;
}
#[tokio::test]
async fn timestamps_are_transparent_and_unicode_fits_minimum_queue() {
    let f = Fixture::new();
    let mut c = f.config();
    c.limits.max_midi_bytes = 32;
    c.limits.outbound_queue_bytes = 302;
    let s = TestServer::spawn(c).await;
    let mut p = peer(s.addr, &f).await;
    let room = "🎵".repeat(64);
    let joined = p.join(&room).await;
    assert_eq!(joined["room"], room);
    assert_eq!(joined["member_count"], 1);
    for t in [i64::MIN, -1, 0, i64::MAX] {
        p.send_binary(packet(t)).await;
        assert_eq!(p.recv_binary().await, packet(t));
    }
    p.close().await;
    s.shutdown().await;
}
#[tokio::test]
async fn concurrent_senders_have_identical_order_at_healthy_observers() {
    let f = Fixture::new();
    let s = TestServer::spawn(f.config()).await;
    let mut peers = Vec::new();
    for i in 0..4 {
        let mut p = peer(s.addr, &f).await;
        p.join("order").await;
        for old in &mut peers {
            WsPeer::recv_members(old, i + 1).await;
        }
        peers.push(p);
    }
    let mut d = peers.pop().unwrap();
    let mut c = peers.pop().unwrap();
    let mut b = peers.pop().unwrap();
    let mut a = peers.pop().unwrap();
    let left = tokio::spawn(async move {
        for t in 0..8 {
            a.send_binary(packet(t)).await;
        }
        a
    });
    let right = tokio::spawn(async move {
        for t in 100..108 {
            b.send_binary(packet(t)).await;
        }
        b
    });
    let mut seen = Vec::new();
    for _ in 0..16 {
        let one = c.recv_binary().await;
        assert_eq!(d.recv_binary().await, one);
        seen.push(one);
    }
    for t in (0..8).chain(100..108) {
        assert!(seen.contains(&packet(t)));
    }
    let _a = left.await.unwrap();
    let _b = right.await.unwrap();
    s.shutdown().await;
}
#[tokio::test]
async fn non_reader_is_evicted_without_blocking_healthy_file_recipients() {
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.outbound_queue_messages = 2;
    cfg.limits.outbound_queue_bytes = 9 * 1024 * 1024;
    cfg.limits.midi_burst = 20;
    cfg.limits.midi_messages_per_5_seconds = 20;
    let s = TestServer::spawn(cfg).await;
    let mut a = peer(s.addr, &f).await;
    let mut b = peer(s.addr, &f).await;
    let mut slow = peer(s.addr, &f).await;
    a.join("slow").await;
    b.join("slow").await;
    a.recv_members(2).await;
    slow.join("slow").await;
    a.recv_members(3).await;
    b.recv_members(3).await;
    let mut v = Vec::with_capacity(4 * 1024 * 1024 + 4);
    v.extend_from_slice(b"\x03\x00\x01a");
    v.resize(4 * 1024 * 1024 + 4, 7);
    let file = Bytes::from(v);
    let mut evicted = false;
    for _ in 0..12 {
        a.send_binary(file.clone()).await;
        let ack = a.recv_text().await;
        assert_eq!(ack["type"], "share_accepted");
        assert_eq!(b.recv_binary().await, file);
        if ack["recipient_count"] == 1 {
            a.recv_members(2).await;
            b.recv_members(2).await;
            evicted = true;
            break;
        }
        assert_eq!(ack["recipient_count"], 2);
    }
    assert!(evicted, "bounded non-reader queue never evicted");
    a.send_binary(Bytes::from_static(b"\x02")).await;
    assert_eq!(a.recv_binary().await.as_ref(), b"\x02");
    assert_eq!(b.recv_binary().await.as_ref(), b"\x02");
    s.shutdown().await;
}
#[tokio::test]
async fn handshake_and_per_ip_caps_release_expired_slots() {
    let f = Fixture::new();
    for per_ip in [1, 2] {
        let mut c = f.config();
        c.limits.max_connections = 2;
        c.limits.max_connections_per_ip = per_ip;
        c.limits.max_members_per_room = 2;
        c.timeouts.handshake = Duration::from_secs(1);
        let s = TestServer::spawn(c).await;
        let mut held = Vec::new();
        for _ in 0..per_ip {
            held.push(TcpStream::connect(s.addr).await.unwrap());
        }
        assert!(
            WsPeer::connect(s.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
                .await
                .is_err(),
            "accepted above admission cap"
        );
        for mut tcp in held {
            assert!(
                tokio::time::timeout(Duration::from_secs(3), tcp.read_u8())
                    .await
                    .unwrap()
                    .is_err()
            );
        }
        let mut replacement = peer(s.addr, &f).await;
        replacement.join("replacement").await;
        replacement.close().await;
        s.shutdown().await;
    }
}
#[tokio::test]
async fn failed_upgrade_close_eof_and_heartbeat_release_slots_and_membership() {
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.max_connections = 2;
    cfg.limits.max_connections_per_ip = 2;
    cfg.limits.max_members_per_room = 2;
    cfg.timeouts.heartbeat_interval = Duration::from_secs(1);
    cfg.timeouts.heartbeat_timeout = Duration::from_secs(2);
    let s = TestServer::spawn(cfg).await;
    assert!(
        WsPeer::connect(s.addr, f.client_tls.clone(), "/bad", Some(PROTOCOL))
            .await
            .is_err()
    );
    let mut anchor = peer(s.addr, &f).await;
    anchor.join("lifecycle").await;
    let mut a = peer(s.addr, &f).await;
    a.join("lifecycle").await;
    anchor.recv_members(2).await;
    a.close().await;
    anchor.recv_members(1).await;
    let mut b = peer(s.addr, &f).await;
    b.join("lifecycle").await;
    anchor.recv_members(2).await;
    drop(b);
    anchor.recv_members(1).await;
    let mut silent = peer(s.addr, &f).await;
    silent.join("lifecycle").await;
    anchor.recv_members(2).await;
    anchor.recv_members(1).await;
    let mut replacement = peer(s.addr, &f).await;
    assert_eq!(replacement.join("lifecycle").await["member_count"], 2);
    anchor.recv_members(2).await;
    s.shutdown().await;
}
#[tokio::test]
async fn distinct_rooms_have_no_separate_cap_and_leave_restarts_deadline() {
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.max_connections = 8;
    cfg.limits.max_connections_per_ip = 8;
    cfg.limits.max_members_per_room = 8;
    cfg.timeouts.join = Duration::from_secs(1);
    let s = TestServer::spawn(cfg).await;
    let mut peers = Vec::new();
    for i in 0..8 {
        let mut p = peer(s.addr, &f).await;
        assert_eq!(p.join(&format!("room-{i}")).await["member_count"], 1);
        peers.push(p);
    }
    let mut p = peers.pop().unwrap();
    p.leave().await;
    p.send_text(r#"{"type":"leave"}"#).await;
    assert_eq!(p.recv_text().await["code"], "not_joined");
    p.expect_fatal("join_timeout", 1008).await;
    s.shutdown().await;
}
#[tokio::test]
async fn sender_disappearance_and_server_abort_do_not_leave_live_tasks() {
    let f = Fixture::new();
    let cfg = Arc::new(f.config().validate().unwrap());
    let tls = load_tls(
        &cfg.config.tls_cert_chain_path,
        &cfg.config.tls_private_key_path,
    )
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (tx, rx) = watch::channel(false);
    drop(tx);
    tokio::time::timeout(
        Duration::from_secs(2),
        serve(listener, cfg.clone(), tls.clone(), rx),
    )
    .await
    .expect("closed shutdown sender ignored");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_tx, rx) = watch::channel(false);
    let job = tokio::spawn(serve(listener, cfg, tls, rx));
    let mut p = peer(addr, &f).await;
    p.join("abort").await;
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    let result = tokio::time::timeout(Duration::from_secs(3), p.0.next())
        .await
        .unwrap();
    assert!(result.is_none() || matches!(result, Some(Err(_))));
    let _rebound = TcpListener::bind(addr).await.unwrap();
}
fn config_text(f: &Fixture, addr: SocketAddr) -> String {
    format!(
        "listen_addr = \"{addr}\"\ntls_cert_chain_path = {:?}\ntls_private_key_path = {:?}\n",
        f.dir.path().join("cert.pem"),
        f.dir.path().join("key.pem")
    )
}
struct ProcessServer {
    addr: SocketAddr,
    child: Child,
    logs: JoinHandle<String>,
}
impl ProcessServer {
    async fn spawn(path: &Path) -> Self {
        let mut command = Command::new(env!("CARGO_BIN_EXE_omni-game-midi-relay"));
        command.arg("--config").arg(path);
        Self::start(command).await
    }
    /// Starts the relay under a lowered descriptor limit: the shell lowers it, then replaces itself.
    #[cfg(unix)]
    async fn spawn_with_fd_limit(path: &Path, limit: u32) -> Self {
        let mut command = Command::new("sh");
        command
            .arg("-c")
            .arg(format!("ulimit -n {limit} && exec \"$0\" \"$@\""))
            .arg(env!("CARGO_BIN_EXE_omni-game-midi-relay"))
            .arg("--config")
            .arg(path);
        Self::start(command).await
    }
    async fn start(mut command: Command) -> Self {
        let mut child = command
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stderr.take().unwrap()).lines();
        let first = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .expect("no listener event");
        let port: u16 = first
            .strip_prefix("event=listening port=")
            .expect("unexpected startup event")
            .parse()
            .unwrap();
        let logs = tokio::spawn(async move {
            let mut log = first;
            while let Some(line) = lines.next_line().await.unwrap() {
                log.push('\n');
                log.push_str(&line);
            }
            log
        });
        Self {
            addr: ([127, 0, 0, 1], port).into(),
            child,
            logs,
        }
    }
    async fn wait(mut self) -> (std::process::ExitStatus, String) {
        let status = tokio::time::timeout(Duration::from_secs(8), self.child.wait())
            .await
            .unwrap()
            .unwrap();
        let logs = tokio::time::timeout(Duration::from_secs(2), self.logs)
            .await
            .unwrap()
            .unwrap();
        (status, logs)
    }
    #[cfg(unix)]
    async fn stop(self) -> String {
        assert!(
            Command::new("kill")
                .arg("-TERM")
                .arg(self.child.id().unwrap().to_string())
                .status()
                .await
                .unwrap()
                .success()
        );
        let (status, log) = self.wait().await;
        assert!(status.success());
        log
    }
}
async fn run_to_exit(path: &Path) -> std::process::Output {
    tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_omni-game-midi-relay"))
            .arg("--config")
            .arg(path)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("relay kept running on a configuration that must not start")
    .unwrap()
}
#[tokio::test]
async fn bad_cli_config_tls_and_bind_are_failed_process_starts() {
    let f = Fixture::new();
    let other = Fixture::new();
    let path = f.dir.path().join("config.toml");
    let held = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let occupied = held.local_addr().unwrap();
    let chain_and_key = |cert: &Path, key: &Path| {
        format!(
            "listen_addr='127.0.0.1:0'\ntls_cert_chain_path={cert:?}\ntls_private_key_path={key:?}\n"
        )
    };
    // Each failure must say what is wrong, not only that startup failed.
    for (text, cause) in [
        ("max_connections =".to_owned(), "invalid TOML configuration"),
        (
            config_text(&f, "127.0.0.1:0".parse().unwrap()) + "max_rooms = 1\n",
            "max_rooms",
        ),
        (
            config_text(&f, "127.0.0.1:0".parse().unwrap()) + "outbound_queue_bytes = 1000\n",
            "outbound_queue_bytes",
        ),
        (config_text(&f, occupied), "kind=bind detail="),
        (
            chain_and_key(
                &f.dir.path().join("missing.pem"),
                &f.dir.path().join("key.pem"),
            ),
            "tls_cert_chain_path",
        ),
        (
            chain_and_key(
                &f.dir.path().join("cert.pem"),
                &f.dir.path().join("absent.key"),
            ),
            "tls_private_key_path",
        ),
        (
            chain_and_key(
                &f.dir.path().join("cert.pem"),
                &other.dir.path().join("key.pem"),
            ),
            "kind=tls",
        ),
    ] {
        std::fs::write(&path, text).unwrap();
        let out = run_to_exit(&path).await;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success());
        assert!(!stderr.contains("event=listening"));
        assert!(stderr.contains(cause), "stderr lacks {cause:?}: {stderr}");
    }
    let out = run_to_exit(&f.dir.path().join("absent.toml")).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(stderr.contains("cannot read configuration"), "{stderr}");
    for args in [
        vec!["--unknown"],
        vec!["--config"],
        vec!["--config", "a", "--config", "b"],
        vec![],
    ] {
        let out = tokio::time::timeout(
            Duration::from_secs(5),
            Command::new(env!("CARGO_BIN_EXE_omni-game-midi-relay"))
                .args(args)
                .kill_on_drop(true)
                .output(),
        )
        .await
        .expect("relay kept running on bad arguments")
        .unwrap();
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("Usage:"));
    }
}
#[cfg(unix)]
#[tokio::test]
async fn sigterm_restart_certificate_reload_and_log_privacy_are_real() {
    let f = Fixture::new();
    let newer = Fixture::new();
    let path = f.dir.path().join("config.toml");
    std::fs::write(&path, config_text(&f, "127.0.0.1:0".parse().unwrap())).unwrap();
    let process = ProcessServer::spawn(&path).await;
    let mut p = peer(process.addr, &f).await;
    p.join("room-sensitive-7f8ad0").await;
    p.send_binary(Bytes::from_static(
        b"\x03\x00\x16file-sensitive-7f8.midPAYLOAD-sensitive-7f8",
    ))
    .await;
    assert_eq!(p.recv_text().await["type"], "share_accepted");
    std::fs::copy(
        newer.dir.path().join("cert.pem"),
        f.dir.path().join("cert.pem"),
    )
    .unwrap();
    std::fs::copy(
        newer.dir.path().join("key.pem"),
        f.dir.path().join("key.pem"),
    )
    .unwrap();
    assert!(
        WsPeer::connect(
            process.addr,
            newer.client_tls.clone(),
            "/ws",
            Some(PROTOCOL)
        )
        .await
        .is_err()
    );
    let mut old = peer(process.addr, &f).await;
    old.join("room-sensitive-7f8ad0").await;
    p.recv_members(2).await;
    let stop = tokio::spawn(process.stop());
    assert_eq!(p.recv_text().await["code"], "server_shutdown");
    assert_eq!(p.close_code().await, 1001);
    let log = stop.await.unwrap();
    // Policy closes are not failures, and say why.
    assert!(
        log.contains("event=session_closed reason=server_shutdown"),
        "{log}"
    );
    assert!(!log.contains("kind=application_close"), "{log}");
    for marker in [
        "room-sensitive-7f8ad0",
        "file-sensitive-7f8.mid",
        "PAYLOAD-sensitive-7f8",
        "127.0.0.1",
        "PRIVATE KEY",
    ] {
        assert!(!log.contains(marker), "private data in process log");
    }
    let restarted = ProcessServer::spawn(&path).await;
    assert!(
        WsPeer::connect(restarted.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL))
            .await
            .is_err()
    );
    let mut p = peer(restarted.addr, &newer).await;
    assert_eq!(p.join("room-sensitive-7f8ad0").await["member_count"], 1);
    p.assert_quiet().await;
    restarted.stop().await;
}

#[tokio::test]
async fn malformed_non_leaf_certificate_is_rejected_before_listener_start() {
    let f = Fixture::new();
    let cert = f.dir.path().join("cert.pem");
    let mut chain = std::fs::read_to_string(&cert).unwrap();
    chain.push_str("-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n");
    std::fs::write(&cert, chain).unwrap();
    let path = f.dir.path().join("config.toml");
    std::fs::write(&path, config_text(&f, "127.0.0.1:0".parse().unwrap())).unwrap();
    let output = tokio::time::timeout(
        Duration::from_secs(5),
        Command::new(env!("CARGO_BIN_EXE_omni-game-midi-relay"))
            .arg("--config")
            .arg(&path)
            .kill_on_drop(true)
            .output(),
    )
    .await
    .expect("malformed chain started a long-lived process")
    .unwrap();
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("event=listening"));
    assert!(load_tls(&cert, &f.dir.path().join("key.pem")).is_err());
}

#[tokio::test]
async fn malformed_upgrade_multiple_offers_and_unicode_use_real_membership() {
    use tokio::io::AsyncWriteExt;
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.max_connections = 2;
    cfg.limits.max_connections_per_ip = 2;
    cfg.limits.max_members_per_room = 2;
    let cert_path = f.dir.path().join("cert.pem");
    let cert = std::fs::read_to_string(&cert_path).unwrap();
    std::io::Write::write_all(
        &mut std::fs::OpenOptions::new()
            .append(true)
            .open(&cert_path)
            .unwrap(),
        cert.as_bytes(),
    )
    .unwrap();
    let s = TestServer::spawn(cfg).await;
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let mut raw = tokio_rustls::TlsConnector::from(f.client_tls.clone())
        .connect(
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
            tcp,
        )
        .await
        .unwrap();
    raw.write_all(b"GET /ws HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut response = Vec::new();
    if let Err(error) = tokio::time::timeout(Duration::from_secs(3), raw.read_to_end(&mut response))
        .await
        .unwrap()
    {
        assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
    }
    assert!(!response.starts_with(b"HTTP/1.1 101"));
    let mut a = WsPeer::connect(
        s.addr,
        f.client_tls.clone(),
        "/ws",
        Some("unsupported, omni-game-midi-relay.v1"),
    )
    .await
    .unwrap();
    let mut b = peer(s.addr, &f).await;
    assert_eq!(a.join(" Ho\u{0302}\u{0300}ng ").await["room"], "hồng");
    assert_eq!(b.join("HỒNG").await["member_count"], 2);
    a.recv_members(2).await;
    b.leave().await;
    a.recv_members(1).await;
    assert_eq!(b.join("ΟΣ").await["room"], "ος");
    a.leave().await;
    assert_eq!(a.join("ΟΣ").await["member_count"], 2);
    b.recv_members(2).await;
    a.send_binary(Bytes::from_static(b"\x02")).await;
    assert_eq!(a.recv_binary().await.as_ref(), b"\x02");
    assert_eq!(b.recv_binary().await.as_ref(), b"\x02");
    s.shutdown().await;
}

#[tokio::test]
async fn aborting_file_delivery_repairs_surviving_membership_and_quota() {
    use omni_game_midi_relay::{
        resources::Admission,
        rooms::Rooms,
        session::{SessionContext, accept_and_run},
    };
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.max_connections = 2;
    cfg.limits.max_connections_per_ip = 2;
    cfg.limits.max_members_per_room = 2;
    let cfg = Arc::new(cfg.validate().unwrap());
    let tls = tokio_rustls::TlsAcceptor::from(
        load_tls(
            &cfg.config.tls_cert_chain_path,
            &cfg.config.tls_private_key_path,
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let admission = Admission::new(2, 2);
    let rooms = Rooms::new(2);
    let (stop, signal) = watch::channel(false);
    let connect = || async {
        let connection = WsPeer::connect(addr, f.client_tls.clone(), "/ws", Some(PROTOCOL));
        let accept = async {
            let (stream, peer) = listener.accept().await.unwrap();
            let permit = admission
                .try_acquire(peer.ip())
                .expect("aborted session leaked quota");
            let job = tokio::spawn(accept_and_run(
                stream,
                permit,
                SessionContext {
                    cfg: cfg.clone(),
                    tls: tls.clone(),
                    rooms: rooms.clone(),
                    shutdown: signal.clone(),
                },
            ));
            (job,)
        };
        let (peer, (job,)) = tokio::join!(connection, accept);
        (peer.unwrap(), job)
    };
    let (mut anchor, anchor_job) = connect().await;
    anchor.join("abort-live").await;
    let (mut victim, victim_job) = connect().await;
    victim.join("abort-live").await;
    anchor.recv_members(2).await;
    let mut file = vec![3, 0, 1, b'a'];
    file.resize(4 * 1024 * 1024 + 4, 7);
    let file = Bytes::from(file);
    anchor.send_binary(file.clone()).await;
    assert_eq!(anchor.recv_text().await["recipient_count"], 1);
    victim_job.abort();
    assert!(victim_job.await.unwrap_err().is_cancelled());
    anchor.recv_members(1).await;
    let (mut replacement, replacement_job) = connect().await;
    assert_eq!(replacement.join("abort-live").await["member_count"], 2);
    anchor.recv_members(2).await;
    replacement.send_binary(Bytes::from_static(b"\x02")).await;
    assert_eq!(anchor.recv_binary().await.as_ref(), b"\x02");
    assert_eq!(replacement.recv_binary().await.as_ref(), b"\x02");
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match victim.0.next().await {
                Some(Ok(tokio_tungstenite::tungstenite::Message::Binary(bytes))) => {
                    assert_eq!(bytes, file)
                }
                None | Some(Err(_)) => break,
                other => panic!("unexpected aborted-session frame: {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    stop.send_replace(true);
    for job in [anchor_job, replacement_job] {
        tokio::time::timeout(Duration::from_secs(5), job)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
    }
}

#[cfg(unix)]
#[tokio::test]
async fn accept_errors_do_not_stop_the_relay() {
    let f = Fixture::new();
    let path = f.dir.path().join("config.toml");
    // Raise the admission caps so the descriptor limit, not an admission cap, is what runs out.
    std::fs::write(
        &path,
        config_text(&f, "127.0.0.1:0".parse().unwrap())
            + "max_connections = 1024\nmax_connections_per_ip = 1024\n",
    )
    .unwrap();
    let mut server = ProcessServer::spawn_with_fd_limit(&path, 40).await;
    let mut idle = Vec::new();
    for _ in 0..40 {
        // Once the relay has died the remaining connects are refused; the assertion below says so.
        if let Ok(tcp) = TcpStream::connect(server.addr).await {
            idle.push(tcp);
        }
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        server.child.try_wait().unwrap().is_none(),
        "relay exited when accept ran out of file descriptors"
    );
    drop(idle);
    let mut peer = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match WsPeer::connect(server.addr, f.client_tls.clone(), "/ws", Some(PROTOCOL)).await {
                Ok(peer) => break peer,
                Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
            }
        }
    })
    .await
    .expect("relay did not resume accepting after descriptors were released");
    peer.join("alive").await;
    let log = server.stop().await;
    let failures = log.matches("event=accept_failed").count();
    // Paced by the one-second retry: exhaustion lasts a couple of seconds, so a few lines. An
    // unpaced retry loop would log one per attempt, dozens in the same time.
    assert!(
        (1..=10).contains(&failures),
        "{failures} accept failures\n{log}"
    );
}

#[tokio::test]
async fn peers_that_vanish_are_not_session_failures() {
    use omni_game_midi_relay::{
        resources::Admission,
        rooms::Rooms,
        session::{SessionContext, accept_and_run},
    };
    use tokio::io::AsyncWriteExt;
    let f = Fixture::new();
    let cfg = Arc::new(f.config().validate().unwrap());
    let tls = tokio_rustls::TlsAcceptor::from(
        load_tls(
            &cfg.config.tls_cert_chain_path,
            &cfg.config.tls_private_key_path,
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let admission = Admission::new(4, 4);
    let rooms = Rooms::new(4);
    let (_stop, signal) = watch::channel(false);
    // A joined client can leave without a WebSocket Close in two ways: its TCP connection just
    // ends, or TLS closes cleanly (close_notify) with no WebSocket Close.
    for clean_tls_close in [false, true] {
        let client = tokio::spawn(WsPeer::connect(
            addr,
            f.client_tls.clone(),
            "/ws",
            Some(PROTOCOL),
        ));
        let (stream, peer) = listener.accept().await.unwrap();
        let permit = admission.try_acquire(peer.ip()).unwrap();
        let session = tokio::spawn(accept_and_run(
            stream,
            permit,
            SessionContext {
                cfg: cfg.clone(),
                tls: tls.clone(),
                rooms: rooms.clone(),
                shutdown: signal.clone(),
            },
        ));
        let mut p = client.await.unwrap().unwrap();
        p.join("gone").await;
        if clean_tls_close {
            p.0.get_mut().shutdown().await.unwrap();
        }
        drop(p);
        let result = tokio::time::timeout(Duration::from_secs(5), session)
            .await
            .expect("session outlived its vanished peer")
            .unwrap();
        assert!(
            result.is_ok(),
            "clean_tls_close={clean_tls_close}: {result:?}"
        );
    }
}

#[tokio::test]
async fn a_peer_that_vanishes_during_a_write_is_not_a_session_failure() {
    use omni_game_midi_relay::{
        outbox::outbox,
        protocol::{RoomName, parse_binary},
        resources::Admission,
        rooms::Rooms,
        session::{SessionContext, accept_and_run},
    };
    let f = Fixture::new();
    let cfg = Arc::new(f.config().validate().unwrap());
    let tls = tokio_rustls::TlsAcceptor::from(
        load_tls(
            &cfg.config.tls_cert_chain_path,
            &cfg.config.tls_private_key_path,
        )
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let admission = Admission::new(4, 4);
    let rooms = Rooms::new(4);
    let (_stop, signal) = watch::channel(false);
    let client = tokio::spawn(WsPeer::connect_with_recv_buffer(
        addr,
        f.client_tls.clone(),
        4096,
    ));
    let (stream, peer) = listener.accept().await.unwrap();
    let permit = admission.try_acquire(peer.ip()).unwrap();
    let session = tokio::spawn(accept_and_run(
        stream,
        permit,
        SessionContext {
            cfg: cfg.clone(),
            tls: tls.clone(),
            rooms: rooms.clone(),
            shutdown: signal.clone(),
        },
    ));
    let mut p = client.await.unwrap().unwrap();
    p.join("gone").await;
    // Another member shares a file. The client never reads, so the relay's write of it blocks
    // once the small window is full, with the session inside the write rather than the read.
    let (tx, _unread) = outbox(8, 16 * 1024 * 1024);
    let member = rooms.register(tx);
    rooms
        .join(member.id, RoomName::parse("gone").unwrap())
        .unwrap();
    let mut midi = vec![3, 0, 1, b'a'];
    midi.resize(4 + 4 * 1024 * 1024, 7);
    rooms
        .relay(
            member.id,
            parse_binary(midi.into(), 4 * 1024 * 1024).unwrap(),
        )
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    // The peer leaves with unread data, which resets the connection under the blocked write.
    drop(p);
    let result = tokio::time::timeout(Duration::from_secs(5), session)
        .await
        .expect("session outlived its peer")
        .unwrap();
    assert!(result.is_ok(), "{result:?}");
}
