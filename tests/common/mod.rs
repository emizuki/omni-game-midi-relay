#![allow(dead_code)]
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use omni_game_midi_relay::{
    config::{Config, Limits, Timeouts},
    server::serve,
    tls::load_tls,
};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinHandle,
};
use tokio_rustls::{TlsConnector, client::TlsStream};
use tokio_tungstenite::{
    WebSocketStream, client_async,
    tungstenite::{Message, client::IntoClientRequest},
};
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;
pub const PROTOCOL: &str = "omni-game-midi-relay.v1";
pub struct Fixture {
    pub dir: tempfile::TempDir,
    pub client_tls: Arc<rustls::ClientConfig>,
}
impl Fixture {
    pub fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        std::fs::write(dir.path().join("cert.pem"), cert.pem()).unwrap();
        std::fs::write(dir.path().join("key.pem"), signing_key.serialize_pem()).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert.der().clone()).unwrap();
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
        Self {
            dir,
            client_tls: Arc::new(client),
        }
    }
    pub fn config(&self) -> Config {
        Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            tls_cert_chain_path: self.dir.path().join("cert.pem"),
            tls_private_key_path: self.dir.path().join("key.pem"),
            limits: Limits::default(),
            timeouts: Timeouts::default(),
        }
    }
}
pub struct TestServer {
    pub addr: SocketAddr,
    stop: watch::Sender<bool>,
    job: JoinHandle<()>,
}
impl TestServer {
    pub async fn spawn(cfg: Config) -> Self {
        let cfg = Arc::new(cfg.validate().unwrap());
        let tls = load_tls(
            &cfg.config.tls_cert_chain_path,
            &cfg.config.tls_private_key_path,
        )
        .unwrap();
        let listener = TcpListener::bind(cfg.config.listen_addr).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (stop, shutdown) = watch::channel(false);
        let job = tokio::spawn(async move {
            serve(listener, cfg, tls, shutdown).await;
        });
        Self { addr, stop, job }
    }
    pub async fn shutdown(self) {
        self.stop.send_replace(true);
        tokio::time::timeout(Duration::from_secs(5), self.job)
            .await
            .unwrap()
            .unwrap();
    }
}
pub struct WsPeer(pub WebSocketStream<TlsStream<TcpStream>>);
impl WsPeer {
    pub async fn connect(
        addr: SocketAddr,
        client: Arc<rustls::ClientConfig>,
        path: &str,
        protocol: Option<&str>,
    ) -> Result<Self, BoxError> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let tcp = TcpStream::connect(addr).await?;
            Self::upgrade(tcp, addr, client, path, protocol).await
        })
        .await?
    }
    /// A client whose small receive window fills quickly, so the relay's writes to it block
    /// once it stops reading.
    pub async fn connect_with_recv_buffer(
        addr: SocketAddr,
        client: Arc<rustls::ClientConfig>,
        bytes: u32,
    ) -> Result<Self, BoxError> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let socket = tokio::net::TcpSocket::new_v4()?;
            socket.set_recv_buffer_size(bytes)?;
            let tcp = socket.connect(addr).await?;
            Self::upgrade(tcp, addr, client, "/ws", Some(PROTOCOL)).await
        })
        .await?
    }
    async fn upgrade(
        tcp: TcpStream,
        addr: SocketAddr,
        client: Arc<rustls::ClientConfig>,
        path: &str,
        protocol: Option<&str>,
    ) -> Result<Self, BoxError> {
        let tls = TlsConnector::from(client)
            .connect(rustls::pki_types::ServerName::try_from("localhost")?, tcp)
            .await?;
        let mut request = format!("wss://localhost:{}{path}", addr.port()).into_client_request()?;
        if let Some(p) = protocol {
            request
                .headers_mut()
                .insert("Sec-WebSocket-Protocol", p.parse()?);
        }
        let (ws, _) = client_async(request, tls).await?;
        Ok(Self(ws))
    }
    pub async fn send_text(&mut self, s: &str) {
        self.0
            .send(Message::Text(s.to_owned().into()))
            .await
            .unwrap();
    }
    pub async fn send_binary(&mut self, b: Bytes) {
        self.0.send(Message::Binary(b)).await.unwrap();
    }
    pub async fn recv(&mut self) -> Message {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let m = self.0.next().await.unwrap().unwrap();
                if matches!(m, Message::Ping(_)) {
                    self.0.flush().await.unwrap();
                    continue;
                }
                return m;
            }
        })
        .await
        .unwrap()
    }
    pub async fn recv_text(&mut self) -> serde_json::Value {
        serde_json::from_str(self.recv().await.to_text().unwrap()).unwrap()
    }
    pub async fn recv_binary(&mut self) -> Bytes {
        match self.recv().await {
            Message::Binary(b) => b,
            m => panic!("expected binary: {m:?}"),
        }
    }
    pub async fn join(&mut self, room: &str) -> serde_json::Value {
        self.send_text(&serde_json::json!({"type":"join","room":room}).to_string())
            .await;
        let v = self.recv_text().await;
        assert_eq!(v["type"], "joined");
        v
    }
    pub async fn close_code(&mut self) -> u16 {
        let mut message = self.recv().await;
        if let Message::Text(text) = &message {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(text).unwrap()["type"],
                "error"
            );
            message = self.recv().await;
        }
        match message {
            Message::Close(Some(frame)) => frame.code.into(),
            other => panic!("expected close, got {other:?}"),
        }
    }
    /// A fatal violation: the static error response with `code`, then Close with `close`.
    pub async fn expect_fatal(&mut self, code: &str, close: u16) {
        let error = self.recv_text().await;
        assert_eq!(error["type"], "error");
        assert_eq!(error["code"], code);
        match self.recv().await {
            Message::Close(Some(frame)) => assert_eq!(u16::from(frame.code), close),
            other => panic!("expected close, got {other:?}"),
        }
    }
    pub async fn close(&mut self) {
        self.0.close(None).await.unwrap();
    }
}
