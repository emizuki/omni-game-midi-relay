use crate::{
    config::ValidatedConfig,
    resources::Admission,
    rooms::Rooms,
    session::{SessionContext, accept_and_run},
};
use std::{io, sync::Arc};
fn log_session_result(
    done: Option<Result<Result<(), crate::session::SessionError>, tokio::task::JoinError>>,
) {
    match done {
        Some(Ok(Err(error))) => eprintln!("event=session_failed kind={}", error.class()),
        Some(Err(error)) => eprintln!(
            "event=session_task_failed kind={}",
            if error.is_panic() {
                "panic"
            } else {
                "cancelled"
            }
        ),
        _ => {}
    }
}
pub async fn serve(
    listener: tokio::net::TcpListener,
    cfg: Arc<ValidatedConfig>,
    tls: Arc<rustls::ServerConfig>,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) -> io::Result<()> {
    let limits = &cfg.config.limits;
    let admission = Admission::new(limits.max_connections, limits.max_connections_per_ip);
    let rooms = Rooms::new(limits.max_members_per_room);
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let mut sessions = tokio::task::JoinSet::new();
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    let outcome = loop {
        if *shutdown.borrow() {
            break Ok(());
        }
        tokio::select! {
            biased;
            changed=shutdown.changed()=>{if changed.is_err() || *shutdown.borrow(){break Ok(());}},
            done=sessions.join_next(),if !sessions.is_empty()=>log_session_result(done),
            accepted=listener.accept()=>{
                let(stream,peer)=match accepted{Ok(pair)=>pair,Err(e)=>break Err(e)};
                if let Some(permit)=admission.try_acquire(peer.ip()) {
                    let context=SessionContext{cfg:cfg.clone(),tls:acceptor.clone(),rooms:rooms.clone(),shutdown:stop_rx.clone()};
                    sessions.spawn(async move{accept_and_run(stream,permit,context).await});
                }
            }
        }
    };
    drop(listener);
    stop_tx.send_replace(true);
    let drain = async {
        while let Some(done) = sessions.join_next().await {
            log_session_result(Some(done));
        }
    };
    if tokio::time::timeout(std::time::Duration::from_secs(5), drain)
        .await
        .is_err()
    {
        sessions.abort_all();
        while let Some(done) = sessions.join_next().await {
            log_session_result(Some(done));
        }
    }
    outcome
}
