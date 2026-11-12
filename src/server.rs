use crate::{
    config::ValidatedConfig,
    resources::Admission,
    rooms::Rooms,
    session::{SessionContext, SessionError, accept_and_run},
};
use std::{io::ErrorKind, sync::Arc, time::Duration};
fn session_log_line(
    done: Option<Result<Result<(), SessionError>, tokio::task::JoinError>>,
) -> Option<String> {
    match done {
        // The relay ended the session by policy, whether or not its final response got out.
        Some(Ok(Err(SessionError::Fatal(code) | SessionError::WriteFailed(code)))) => {
            Some(format!("event=session_closed reason={}", code.as_str()))
        }
        Some(Ok(Err(error))) => Some(format!("event=session_failed kind={}", error.class())),
        Some(Err(error)) => Some(format!(
            "event=session_task_failed kind={}",
            if error.is_panic() {
                "panic"
            } else {
                "cancelled"
            }
        )),
        _ => None,
    }
}
fn log_session_result(done: Option<Result<Result<(), SessionError>, tokio::task::JoinError>>) {
    if let Some(line) = session_log_line(done) {
        eprintln!("{line}");
    }
}
/// Pause after a failed accept. Resource errors such as descriptor exhaustion last until some
/// connection closes, so retrying at once would spin (on Linux the failed connection stays queued
/// and the listener stays ready).
const ACCEPT_RETRY_DELAY: Duration = Duration::from_secs(1);
pub async fn serve(
    listener: tokio::net::TcpListener,
    cfg: Arc<ValidatedConfig>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    let limits = &cfg.config.limits;
    let admission = Admission::new(limits.max_connections, limits.max_connections_per_ip);
    let rooms = Rooms::new(limits.max_members_per_room);
    let mut sessions = tokio::task::JoinSet::new();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    loop {
        if *shutdown.borrow() {
            break;
        }
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
            }
            done = sessions.join_next(), if !sessions.is_empty() => log_session_result(done),
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    // One connection died before it was accepted; the listener is fine.
                    Err(error) if matches!(
                        error.kind(),
                        ErrorKind::ConnectionAborted
                            | ErrorKind::ConnectionReset
                            | ErrorKind::Interrupted
                    ) => continue,
                    Err(error) => {
                        eprintln!(
                            "event=accept_failed os_error={}",
                            error.raw_os_error().unwrap_or(-1)
                        );
                        tokio::select! {
                            biased;
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    break;
                                }
                            }
                            () = tokio::time::sleep(ACCEPT_RETRY_DELAY) => {}
                        }
                        continue;
                    }
                };
                let permit = if cfg.config.trusted_proxy_ip.is_some_and(|ip| ip.to_canonical() == peer.ip().to_canonical()) {
                    admission.try_acquire_proxy()
                } else {
                    admission.try_acquire(peer.ip())
                };
                if let Some(permit) = permit {
                    let context = SessionContext {
                        cfg: cfg.clone(),
                        rooms: rooms.clone(),
                        shutdown: stop_rx.clone(),
                    };
                    sessions.spawn(async move { accept_and_run(stream, permit, context).await });
                }
            }
        }
    }
    drop(listener);
    stop_tx.send_replace(true);
    let drain = async {
        while let Some(done) = sessions.join_next().await {
            log_session_result(Some(done));
        }
    };
    if tokio::time::timeout(Duration::from_secs(5), drain)
        .await
        .is_err()
    {
        sessions.abort_all();
        while let Some(done) = sessions.join_next().await {
            log_session_result(Some(done));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ErrorCode;
    #[test]
    fn policy_closes_log_their_reason_and_other_errors_log_a_class() {
        let line = |error| session_log_line(Some(Ok(Err(error))));
        // Both a final response that was sent and a write cut short by the same decision.
        assert_eq!(
            line(SessionError::Fatal(ErrorCode::RateLimited)).as_deref(),
            Some("event=session_closed reason=rate_limited")
        );
        assert_eq!(
            line(SessionError::WriteFailed(ErrorCode::SlowConsumer)).as_deref(),
            Some("event=session_closed reason=slow_consumer")
        );
        assert_eq!(
            line(SessionError::HandshakeTimeout).as_deref(),
            Some("event=session_failed kind=handshake_timeout")
        );
        assert_eq!(session_log_line(Some(Ok(Ok(())))), None);
        assert_eq!(session_log_line(None), None);
    }
}
