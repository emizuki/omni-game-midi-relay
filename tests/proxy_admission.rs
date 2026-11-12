mod common;
use common::{PROTOCOL, TestServer};
use omni_game_midi_relay::config::Config;
use tokio::net::TcpStream;
use tokio_tungstenite::{client_async, tungstenite::client::IntoClientRequest};

async fn connect(addr: std::net::SocketAddr, header: Option<&str>) -> bool {
    let stream = TcpStream::connect(addr).await.unwrap();
    let mut req = format!("ws://{addr}/ws").into_client_request().unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOCOL.parse().unwrap());
    if let Some(value) = header {
        req.headers_mut()
            .insert("x-forwarded-for", value.parse().unwrap());
    }
    client_async(req, stream).await.is_ok()
}

#[tokio::test]
async fn trusted_proxy_enforces_per_client_limit() {
    let cfg = Config::from_toml(
        "listen_addr='127.0.0.1:0'\ntrusted_proxy_ip='127.0.0.1'\nmax_connections_per_ip=1\n",
    )
    .unwrap()
    .validate()
    .unwrap();
    let s = TestServer::spawn(cfg.config).await;
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let mut req = format!("ws://{}/ws", s.addr).into_client_request().unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOCOL.parse().unwrap());
    req.headers_mut()
        .insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
    let (held, _) = client_async(req, tcp).await.unwrap();
    assert!(!connect(s.addr, Some("192.0.2.1")).await);
    assert!(!connect(s.addr, Some("::ffff:192.0.2.1")).await);
    assert!(connect(s.addr, Some("192.0.2.2")).await);
    assert!(!connect(s.addr, None).await);
    assert!(!connect(s.addr, Some("192.0.2.1, 192.0.2.2")).await);
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let mut req = format!("ws://{}/ws", s.addr).into_client_request().unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOCOL.parse().unwrap());
    req.headers_mut()
        .append("x-forwarded-for", "192.0.2.3".parse().unwrap());
    req.headers_mut()
        .append("x-forwarded-for", "192.0.2.4".parse().unwrap());
    assert!(client_async(req, tcp).await.is_err());
    drop(held);
    s.shutdown().await;
}

#[tokio::test]
async fn untrusted_peer_cannot_spoof_forwarded_ip() {
    let cfg = Config::from_toml("listen_addr='127.0.0.1:0'\nmax_connections_per_ip=1\n").unwrap();
    let s = TestServer::spawn(cfg).await;
    let tcp = TcpStream::connect(s.addr).await.unwrap();
    let mut req = format!("ws://{}/ws", s.addr).into_client_request().unwrap();
    req.headers_mut()
        .insert("Sec-WebSocket-Protocol", PROTOCOL.parse().unwrap());
    req.headers_mut()
        .insert("x-forwarded-for", "192.0.2.1".parse().unwrap());
    let (held, _) = client_async(req, tcp).await.unwrap();
    assert!(!connect(s.addr, Some("192.0.2.2")).await);
    drop(held);
    s.shutdown().await;
}
