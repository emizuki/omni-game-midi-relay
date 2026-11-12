use omni_game_midi_relay::{config::ConfigError, tls::TlsError};
use std::sync::Arc;
use std::{path::PathBuf, process::ExitCode};
const USAGE: &str = "Usage: omni-game-midi-relay --config PATH\n       omni-game-midi-relay --help";
enum Cli {
    Help,
    Config(PathBuf),
}
fn arguments(mut args: impl Iterator<Item = std::ffi::OsString>) -> Result<Cli, StartupError> {
    let mut config = None;
    while let Some(arg) = args.next() {
        if arg == "--help" && config.is_none() && args.next().is_none() {
            return Ok(Cli::Help);
        }
        if arg != "--config" || config.is_some() {
            return Err(StartupError::Usage);
        }
        let path = args
            .next()
            .filter(|s| !s.as_encoded_bytes().starts_with(b"--"))
            .ok_or(StartupError::Usage)?;
        config = Some(PathBuf::from(path));
    }
    config.map(Cli::Config).ok_or(StartupError::Usage)
}
enum StartupError {
    Usage,
    Config(ConfigError),
    Tls(TlsError),
    Signal(std::io::Error),
    Bind(std::io::Error),
}
impl StartupError {
    fn class(&self) -> &'static str {
        match self {
            Self::Usage => "usage",
            Self::Config(_) => "config",
            Self::Tls(_) => "tls",
            Self::Signal(_) => "signal",
            Self::Bind(_) => "bind",
        }
    }
    /// Why startup failed: fixed texts, setting names, and OS error strings. A TOML error may
    /// quote the offending key or value; PEM text is never included.
    fn cause(&self) -> Option<String> {
        match self {
            Self::Usage => None,
            Self::Config(error) => Some(error.to_string()),
            Self::Tls(error) => Some(error.to_string()),
            Self::Signal(error) | Self::Bind(error) => Some(error.to_string()),
        }
    }
}
#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            match error.cause() {
                Some(cause) => {
                    eprintln!(
                        "event=startup_failed kind={} detail={cause:?}",
                        error.class()
                    );
                }
                None => eprintln!("event=startup_failed kind={}", error.class()),
            }
            if matches!(error, StartupError::Usage) {
                eprintln!("{USAGE}");
            }
            ExitCode::FAILURE
        }
    }
}
async fn run() -> Result<(), StartupError> {
    let path = match arguments(std::env::args_os().skip(1))? {
        Cli::Help => {
            println!("{USAGE}");
            return Ok(());
        }
        Cli::Config(path) => path,
    };
    let cfg = omni_game_midi_relay::config::load_config(&path).map_err(StartupError::Config)?;
    let tls = omni_game_midi_relay::tls::load_tls(
        &cfg.config.tls_cert_chain_path,
        &cfg.config.tls_private_key_path,
    )
    .map_err(StartupError::Tls)?;
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(StartupError::Signal)?;
    #[cfg(unix)]
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
        .map_err(StartupError::Signal)?;
    let listener = tokio::net::TcpListener::bind(cfg.config.listen_addr)
        .await
        .map_err(StartupError::Bind)?;
    eprintln!(
        "event=listening port={}",
        listener.local_addr().map_err(StartupError::Bind)?.port()
    );
    let (stop, rx) = tokio::sync::watch::channel(false);
    let server = omni_game_midi_relay::server::serve(listener, Arc::new(cfg), tls, rx);
    tokio::pin!(server);
    let signal = async {
        #[cfg(unix)]
        {
            tokio::select! {_=terminate.recv()=>{},_=interrupt.recv()=>{}}
            Ok::<_, StartupError>(())
        }
        #[cfg(not(unix))]
        {
            tokio::signal::ctrl_c().await.map_err(StartupError::Signal)
        }
    };
    tokio::select! {
        () = &mut server => Ok(()),
        result = signal => {
            result?;
            stop.send_replace(true);
            server.await;
            Ok(())
        }
    }
}
