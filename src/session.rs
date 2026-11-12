use crate::{
    config::ValidatedConfig,
    outbox::outbox,
    protocol::*,
    resources::ConnectionPermit,
    rooms::{RoomError, Rooms},
};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::{net::TcpStream, sync::watch};
use tokio_tungstenite::{
    accept_hdr_async_with_config,
    tungstenite::{
        Message,
        handshake::server::{Request as HttpRequest, Response},
    },
};
pub struct SessionContext {
    pub cfg: Arc<ValidatedConfig>,
    pub rooms: Arc<Rooms>,
    pub shutdown: watch::Receiver<bool>,
}
#[derive(Debug, thiserror::Error)]
pub enum SessionError {
    #[error("transport I/O failed")]
    Io(#[from] std::io::Error),
    #[error("WebSocket failed")]
    WebSocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("invalid buffer size")]
    InvalidBufferSize,
    #[error("handshake timed out")]
    HandshakeTimeout,
    #[error("connection closed by policy")]
    Fatal(ErrorCode),
    #[error("write interrupted")]
    WriteFailed(ErrorCode),
    #[error("heartbeat counter exhausted")]
    CounterExhausted,
}
impl SessionError {
    pub fn class(&self) -> &'static str {
        match self {
            Self::Io(_) => "io",
            Self::WebSocket(_) => "websocket",
            Self::InvalidBufferSize => "buffer_size",
            Self::HandshakeTimeout => "handshake_timeout",
            Self::Fatal(_) => "application_close",
            Self::WriteFailed(_) => "write_failure",
            Self::CounterExhausted => "heartbeat_counter",
        }
    }
}
const SUBPROTOCOL: &str = "omni-game-midi-relay.v1";
async fn shutdown(signal: &mut watch::Receiver<bool>) {
    loop {
        let stopping = *signal.borrow_and_update();
        if stopping || signal.changed().await.is_err() {
            return;
        }
    }
}
async fn closed(signal: &mut watch::Receiver<Option<crate::outbox::CloseReason>>) -> ErrorCode {
    loop {
        let reason = *signal.borrow_and_update();
        if let Some(reason) = reason {
            return reason.code;
        }
        if signal.changed().await.is_err() {
            return ErrorCode::ServerShutdown;
        }
    }
}
async fn deadline(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}
fn write_deadline(
    now: tokio::time::Instant,
    budget: std::time::Duration,
    join: Option<tokio::time::Instant>,
    pong: Option<tokio::time::Instant>,
) -> (tokio::time::Instant, ErrorCode) {
    let mut result = (now + budget, ErrorCode::WriteTimeout);
    for (at, code) in [
        (join, ErrorCode::JoinTimeout),
        (pong, ErrorCode::HeartbeatTimeout),
    ] {
        if let Some(at) = at
            && at <= result.0
        {
            result = (at, code);
        }
    }
    result
}
enum End {
    Application(ErrorCode),
    Protocol(u16),
    /// The peer closed the WebSocket: flush our Close reply.
    Peer,
    /// The transport ended without a WebSocket Close, so nobody is left to answer.
    Gone,
}
enum Event {
    Input(Option<Result<Message, tokio_tungstenite::tungstenite::Error>>),
    Output(Option<crate::outbox::Delivery>),
    End(ErrorCode),
    Ping,
}
fn binary_size_exceeded(b: &[u8], cfg: &ValidatedConfig) -> bool {
    if b.len() > cfg.max_binary_bytes {
        return true;
    }
    if b.first() == Some(&3)
        && let Some(n) = b.get(1..3)
    {
        let end = 3 + u16::from_be_bytes([n[0], n[1]]) as usize;
        if let Some(data) = b.get(end..) {
            return data.len() > cfg.config.limits.max_midi_bytes;
        }
    }
    false
}
/// tungstenite hands out message payloads as slices of the connection's read buffer. A queued
/// 9-byte Play would otherwise keep a multi-MiB allocation alive while being charged 9 bytes
/// against the recipient's queue limits, so an accepted packet is copied once before fanout.
fn detach(packet: BinaryPacket) -> BinaryPacket {
    BinaryPacket {
        kind: packet.kind,
        bytes: bytes::Bytes::copy_from_slice(&packet.bytes),
    }
}
/// The transport ended without a WebSocket Close: the peer left (closed, reset, or crashed) and
/// nobody is left to answer. A timeout or a malformed record is not that.
fn vanished(error: &tokio_tungstenite::tungstenite::Error) -> bool {
    use std::io::ErrorKind;
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
    match error {
        Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => true,
        Error::Io(error) => matches!(
            error.kind(),
            ErrorKind::UnexpectedEof
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
                | ErrorKind::BrokenPipe
        ),
        _ => false,
    }
}
struct Upgrade<'a> {
    proxy_permit: Option<&'a mut ConnectionPermit>,
}
impl tokio_tungstenite::tungstenite::handshake::server::Callback for Upgrade<'_> {
    fn on_request(
        self,
        request: &HttpRequest,
        mut response: Response,
    ) -> Result<Response, tokio_tungstenite::tungstenite::handshake::server::ErrorResponse> {
        use tokio_tungstenite::tungstenite::{
            handshake::server::ErrorResponse,
            http::{HeaderValue, StatusCode},
        };
        let status = if request.uri().path() != "/ws" || request.uri().query().is_some() {
            Some(StatusCode::NOT_FOUND)
        } else if !request
            .headers()
            .get_all("Sec-WebSocket-Protocol")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|v| v.split(',').any(|token| token.trim() == SUBPROTOCOL))
        {
            Some(StatusCode::BAD_REQUEST)
        } else {
            None
        };
        if let Some(status) = status {
            let mut error = ErrorResponse::new(None);
            *error.status_mut() = status;
            return Err(error);
        }
        if let Some(permit) = self.proxy_permit {
            let mut values = request.headers().get_all("x-forwarded-for").iter();
            let ip = values
                .next()
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<std::net::IpAddr>().ok());
            let status = match (ip, values.next()) {
                (Some(ip), None) if permit.assign_ip(ip) => None,
                (Some(_), None) => Some(StatusCode::TOO_MANY_REQUESTS),
                _ => Some(StatusCode::BAD_REQUEST),
            };
            if let Some(status) = status {
                let mut error = ErrorResponse::new(None);
                *error.status_mut() = status;
                return Err(error);
            }
        }
        response.headers_mut().insert(
            "Sec-WebSocket-Protocol",
            HeaderValue::from_static(SUBPROTOCOL),
        );
        Ok(response)
    }
}
pub async fn accept_and_run(
    stream: TcpStream,
    mut permit: ConnectionPermit,
    mut c: SessionContext,
) -> Result<(), SessionError> {
    // Locals drop in reverse order: registration, WS stream, then admission permit.
    let proxy = permit.needs_ip();
    stream.set_nodelay(true)?;
    let config = tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
        .read_buffer_size(16 * 1024)
        .write_buffer_size(0)
        .max_message_size(Some(c.cfg.assembly_limit))
        .max_frame_size(Some(c.cfg.assembly_limit))
        .max_write_buffer_size(
            c.cfg
                .assembly_limit
                .checked_add(4096)
                .ok_or(SessionError::InvalidBufferSize)?,
        );
    let handshake = accept_hdr_async_with_config(
        stream,
        Upgrade {
            proxy_permit: if proxy { Some(&mut permit) } else { None },
        },
        Some(config),
    );
    let mut ws = tokio::select! {
        biased;
        _=shutdown(&mut c.shutdown)=>return Ok(()),
        result=tokio::time::timeout(c.cfg.config.timeouts.handshake,handshake)=>result.map_err(|_|SessionError::HandshakeTimeout)??,
    };
    let l = &c.cfg.config.limits;
    let t = &c.cfg.config.timeouts;
    let (tx, mut rx) = outbox(l.outbound_queue_messages, l.outbound_queue_bytes);
    let mut close_signal = rx.close_signal();
    let reg = c.rooms.register(tx.clone());
    let now = tokio::time::Instant::now();
    let mut join = Some(now + t.join);
    let mut heartbeat = Heartbeat::new(t.heartbeat_interval, t.heartbeat_timeout, now);
    let mut app = crate::resources::TokenBucket::new(
        l.messages_per_second,
        std::time::Duration::from_secs(1),
        l.message_burst,
        now,
    );
    let mut midi = crate::resources::TokenBucket::new(
        l.midi_messages_per_5_seconds,
        std::time::Duration::from_secs(5),
        l.midi_burst,
        now,
    );
    let ending: Result<End, SessionError> = loop {
        let ping = if heartbeat.pending.is_none() {
            Some(heartbeat.next)
        } else {
            None
        };
        let event = tokio::select! {
            biased;
            code=closed(&mut close_signal)=>Event::End(code),
            _=shutdown(&mut c.shutdown)=>Event::End(ErrorCode::ServerShutdown),
            _=deadline(join)=>Event::End(ErrorCode::JoinTimeout),
            _=deadline(heartbeat.deadline())=>Event::End(ErrorCode::HeartbeatTimeout),
            _=deadline(ping)=>Event::Ping,
            event=async {tokio::select!{msg=ws.next()=>Event::Input(msg),lease=rx.recv()=>Event::Output(lease)}}=>event,
        };
        let now = tokio::time::Instant::now();
        let limit = write_deadline(now, t.write, join, heartbeat.deadline());
        match event {
            Event::End(code) => break Ok(End::Application(code)),
            Event::Output(Some(lease)) => {
                let result = bounded_io(
                    &mut ws,
                    Some(lease.message().clone()),
                    limit,
                    &mut close_signal,
                    &mut c.shutdown,
                )
                .await;
                drop(lease);
                if let Err(e) = result {
                    break Err(e);
                }
            }
            Event::Output(None) => {
                break Ok(End::Application(
                    rx.close_reason()
                        .map_or(ErrorCode::ServerShutdown, |r| r.code),
                ));
            }
            Event::Ping => {
                if !heartbeat.due(now) {
                    continue;
                }
                let payload = match heartbeat.next_payload() {
                    Ok(p) => p,
                    Err(e) => break Err(e),
                };
                if let Err(e) = bounded_io(
                    &mut ws,
                    Some(Message::Ping(payload.clone())),
                    limit,
                    &mut close_signal,
                    &mut c.shutdown,
                )
                .await
                {
                    break Err(e);
                }
                heartbeat.sent(payload, tokio::time::Instant::now());
            }
            Event::Input(Some(Ok(Message::Pong(payload)))) => {
                heartbeat.observe_pong(&payload);
            }
            Event::Input(Some(Ok(Message::Ping(_)))) => {
                // tungstenite already queued exactly one Pong. Flush it; never replace it.
                if let Err(e) =
                    bounded_io(&mut ws, None, limit, &mut close_signal, &mut c.shutdown).await
                {
                    break Err(e);
                }
            }
            Event::Input(Some(Ok(Message::Close(_)))) => break Ok(End::Peer),
            Event::Input(None) => break Ok(End::Peer),
            Event::Input(Some(Err(e))) => {
                use tokio_tungstenite::tungstenite::Error;
                if vanished(&e) {
                    break Ok(End::Gone);
                }
                match &e {
                    Error::Capacity(_) => break Ok(End::Application(ErrorCode::MessageTooLarge)),
                    Error::Utf8(_) => break Ok(End::Protocol(1007)),
                    Error::Protocol(_) => break Ok(End::Protocol(1002)),
                    Error::ConnectionClosed | Error::AlreadyClosed => break Ok(End::Peer),
                    _ => break Err(e.into()),
                }
            }
            Event::Input(Some(Ok(message))) => {
                let oversized = match &message {
                    Message::Text(s) => s.len() > l.max_text_bytes,
                    Message::Binary(b) => binary_size_exceeded(b, &c.cfg),
                    _ => false,
                };
                if oversized {
                    break Ok(End::Application(ErrorCode::MessageTooLarge));
                }
                if !app.take(now) {
                    break Ok(End::Application(ErrorCode::RateLimited));
                }
                let result: Result<(), RoomError> = match message {
                    Message::Text(s) => match parse_request(&s) {
                        Ok(Request::Join { room }) => match RoomName::parse(&room) {
                            Ok(room) => {
                                let result = c.rooms.join(reg.id, room);
                                if result.is_ok() {
                                    join = None;
                                }
                                result
                            }
                            Err(code) => Err(RoomError::Recoverable(code)),
                        },
                        Ok(Request::Leave) => {
                            let result = c.rooms.leave(reg.id);
                            if result.is_ok() {
                                join = Some(now + t.join);
                            }
                            result
                        }
                        Err(code) => break Ok(End::Application(code)),
                    },
                    Message::Binary(b) => match parse_binary(b, l.max_midi_bytes) {
                        Ok(packet) => {
                            if !c.rooms.is_joined(reg.id) {
                                Err(RoomError::Recoverable(ErrorCode::NotJoined))
                            } else if packet.kind == PacketKind::Midi && !midi.take(now) {
                                Err(RoomError::Recoverable(ErrorCode::ShareRateLimited))
                            } else {
                                c.rooms.relay(reg.id, detach(packet))
                            }
                        }
                        Err(code) => break Ok(End::Application(code)),
                    },
                    _ => continue,
                };
                match result {
                    Ok(()) => {}
                    Err(RoomError::Gone) => {
                        break Ok(End::Application(
                            rx.close_reason()
                                .map_or(ErrorCode::SlowConsumer, |r| r.code),
                        ));
                    }
                    Err(RoomError::Recoverable(code)) => {
                        if tx
                            .try_push(encode_server(ServerMessage::Error { code }))
                            .is_err()
                        {
                            break Ok(End::Application(ErrorCode::SlowConsumer));
                        }
                    }
                }
            }
        }
    };
    // A write that failed because the peer left is a departure too, not a failure.
    let ending = if matches!(&ending, Err(SessionError::WebSocket(e)) if vanished(e)) {
        Ok(End::Gone)
    } else {
        ending
    };
    c.rooms.remove(reg.id);
    tx.request_close(crate::outbox::CloseReason {
        code: match &ending {
            Ok(End::Application(code)) => *code,
            _ => ErrorCode::ServerShutdown,
        },
    });
    // No queued/in-flight application item remains. Terminal output is one static
    // response/close, bounded independently. Never reuse a cancelled write.
    let end = ending?;
    let cause = match &end {
        End::Application(code) => Some(*code),
        _ => None,
    };
    let result = tokio::time::timeout(t.write, async {
        match end {
            End::Application(code) => {
                ws.send(encode_server(ServerMessage::Error { code }))
                    .await?;
                ws.send(Message::Close(Some(
                    tokio_tungstenite::tungstenite::protocol::CloseFrame {
                        code: code.close_code().expect("fatal close").into(),
                        reason: "".into(),
                    },
                )))
                .await?;
            }
            End::Protocol(code) => {
                ws.send(Message::Close(Some(
                    tokio_tungstenite::tungstenite::protocol::CloseFrame {
                        code: code.into(),
                        reason: "".into(),
                    },
                )))
                .await?
            }
            End::Peer => ws.flush().await?,
            End::Gone => {}
        }
        Ok::<_, tokio_tungstenite::tungstenite::Error>(())
    })
    .await;
    match result {
        Ok(Ok(())) => match cause {
            Some(code) => Err(SessionError::Fatal(code)),
            None => Ok(()),
        },
        Ok(Err(e)) => Err(e.into()),
        Err(_) => Err(SessionError::WriteFailed(ErrorCode::WriteTimeout)),
    }
}

async fn bounded_io<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    ws: &mut tokio_tungstenite::WebSocketStream<S>,
    message: Option<Message>,
    limit: (tokio::time::Instant, ErrorCode),
    close_signal: &mut watch::Receiver<Option<crate::outbox::CloseReason>>,
    stop: &mut watch::Receiver<bool>,
) -> Result<(), SessionError> {
    tokio::select! {
        biased;
        code=closed(close_signal)=>Err(SessionError::WriteFailed(code)),
        _=shutdown(stop)=>Err(SessionError::WriteFailed(ErrorCode::ServerShutdown)),
        result=tokio::time::timeout_at(limit.0,async {match message{Some(message)=>ws.send(message).await,None=>ws.flush().await}})=>
            result.map_err(|_|SessionError::WriteFailed(limit.1))?.map_err(SessionError::from),
    }
}

struct Heartbeat {
    interval: std::time::Duration,
    timeout: std::time::Duration,
    next: tokio::time::Instant,
    pending: Option<(bytes::Bytes, tokio::time::Instant)>,
    counter: u64,
}
impl Heartbeat {
    fn new(
        interval: std::time::Duration,
        timeout: std::time::Duration,
        now: tokio::time::Instant,
    ) -> Self {
        Self {
            interval,
            timeout,
            next: now + interval,
            pending: None,
            counter: 0,
        }
    }
    fn due(&self, now: tokio::time::Instant) -> bool {
        self.pending.is_none() && now >= self.next
    }
    fn next_payload(&mut self) -> Result<bytes::Bytes, SessionError> {
        self.counter = self
            .counter
            .checked_add(1)
            .ok_or(SessionError::CounterExhausted)?;
        Ok(bytes::Bytes::copy_from_slice(&self.counter.to_be_bytes()))
    }
    fn sent(&mut self, payload: bytes::Bytes, now: tokio::time::Instant) {
        self.next = now + self.interval;
        self.pending = Some((payload, now + self.timeout));
    }
    fn observe_pong(&mut self, bytes: &[u8]) -> bool {
        if self
            .pending
            .as_ref()
            .is_some_and(|(p, _)| p.as_ref() == bytes)
        {
            self.pending = None;
            true
        } else {
            false
        }
    }
    fn deadline(&self) -> Option<tokio::time::Instant> {
        self.pending.as_ref().map(|(_, deadline)| *deadline)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;
    use tokio::time::Instant;
    #[test]
    fn wrong_pong_cannot_clear_deadline() {
        let now = Instant::now();
        let mut h = Heartbeat::new(Duration::from_secs(1), Duration::from_secs(2), now);
        let p = h.next_payload().unwrap();
        h.sent(p.clone(), now);
        let d = h.deadline();
        assert!(!h.observe_pong(b"wrong"));
        assert_eq!(h.deadline(), d);
        assert!(h.observe_pong(&p));
        assert_eq!(h.deadline(), None);
    }
    #[test]
    fn only_one_outstanding_ping() {
        let now = Instant::now();
        let mut h = Heartbeat::new(Duration::from_secs(1), Duration::from_secs(2), now);
        assert!(!h.due(now));
        assert!(h.due(now + Duration::from_secs(1)));
        let p = h.next_payload().unwrap();
        h.sent(p, now + Duration::from_secs(1));
        assert!(!h.due(now + Duration::from_secs(2)));
    }
    #[test]
    fn write_budget_yields_to_an_earlier_join_or_pong_deadline() {
        let now = Instant::now();
        let budget = Duration::from_secs(15);
        let after = |secs| Some(now + Duration::from_secs(secs));
        let expect = |join, pong, secs, code| {
            assert_eq!(
                write_deadline(now, budget, join, pong),
                (now + Duration::from_secs(secs), code)
            );
        };
        expect(None, None, 15, ErrorCode::WriteTimeout);
        expect(after(5), None, 5, ErrorCode::JoinTimeout);
        expect(None, after(7), 7, ErrorCode::HeartbeatTimeout);
        expect(after(9), after(7), 7, ErrorCode::HeartbeatTimeout);
        expect(after(5), after(7), 5, ErrorCode::JoinTimeout);
        // A later deadline never stretches the write budget.
        expect(after(30), after(40), 15, ErrorCode::WriteTimeout);
    }
    #[test]
    fn only_a_peer_that_left_counts_as_vanished() {
        use std::io::{Error as IoError, ErrorKind};
        use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};
        for kind in [
            ErrorKind::UnexpectedEof,
            ErrorKind::ConnectionReset,
            ErrorKind::ConnectionAborted,
            ErrorKind::BrokenPipe,
        ] {
            assert!(vanished(&Error::Io(IoError::from(kind))), "{kind:?}");
        }
        assert!(vanished(&Error::Protocol(
            ProtocolError::ResetWithoutClosingHandshake
        )));
        // A timeout, a malformed record, or a protocol violation is not a peer leaving.
        assert!(!vanished(&Error::Io(IoError::from(ErrorKind::TimedOut))));
        assert!(!vanished(&Error::Io(IoError::from(ErrorKind::InvalidData))));
        assert!(!vanished(&Error::Protocol(
            ProtocolError::ReceivedAfterClosing
        )));
    }
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn blocked_write_obeys_earlier_join_deadline() {
    use std::time::Duration;
    let (io, _peer) = tokio::io::duplex(16);
    let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
        io,
        tokio_tungstenite::tungstenite::protocol::Role::Server,
        Some(
            tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
                .write_buffer_size(0),
        ),
    )
    .await;
    let (_tx, rx) = outbox(2, 8192);
    let mut closed = rx.close_signal();
    let (_stop, mut shutdown) = watch::channel(false);
    let result = tokio::time::timeout(
        Duration::from_secs(2),
        bounded_io(
            &mut ws,
            Some(Message::Binary(bytes::Bytes::from(vec![0; 4096]))),
            (
                tokio::time::Instant::now() + Duration::from_secs(1),
                ErrorCode::JoinTimeout,
            ),
            &mut closed,
            &mut shutdown,
        ),
    )
    .await
    .expect("earlier deadline ignored");
    assert!(matches!(
        result,
        Err(SessionError::WriteFailed(ErrorCode::JoinTimeout))
    ));
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn shutdown_cancels_write_and_releases_in_flight_charge() {
    use std::time::Duration;
    let (io, _peer) = tokio::io::duplex(16);
    let mut ws = tokio_tungstenite::WebSocketStream::from_raw_socket(
        io,
        tokio_tungstenite::tungstenite::protocol::Role::Server,
        Some(
            tokio_tungstenite::tungstenite::protocol::WebSocketConfig::default()
                .write_buffer_size(0),
        ),
    )
    .await;
    let (tx, mut rx) = outbox(1, 4096);
    tx.try_push(Message::Binary(bytes::Bytes::from(vec![0; 4096])))
        .unwrap();
    let lease = rx.recv().await.unwrap();
    let mut signal = rx.close_signal();
    let (stop, mut stopping) = watch::channel(false);
    let job = tokio::spawn(async move {
        let result = bounded_io(
            &mut ws,
            Some(lease.message().clone()),
            (
                tokio::time::Instant::now() + Duration::from_secs(15),
                ErrorCode::WriteTimeout,
            ),
            &mut signal,
            &mut stopping,
        )
        .await;
        drop(lease);
        result
    });
    tokio::task::yield_now().await;
    assert!(
        tx.try_push(Message::Binary(bytes::Bytes::from_static(b"x")))
            .is_err()
    );
    stop.send_replace(true);
    let result = tokio::time::timeout(Duration::from_secs(1), job)
        .await
        .expect("shutdown ignored")
        .unwrap();
    assert!(matches!(
        result,
        Err(SessionError::WriteFailed(ErrorCode::ServerShutdown))
    ));
    tx.try_push(Message::Binary(bytes::Bytes::from_static(b"x")))
        .unwrap();
}
