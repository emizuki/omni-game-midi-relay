use crate::protocol::server_text_response_bound;
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot read configuration: {0}")]
    Read(#[from] std::io::Error),
    #[error("invalid TOML configuration: {0}")]
    Parse(String),
    #[error("invalid configuration field: {0}")]
    InvalidField(&'static str),
}
#[derive(Clone, Debug)]
pub struct Limits {
    pub max_connections: usize,
    pub max_connections_per_ip: usize,
    pub max_members_per_room: usize,
    pub max_text_bytes: usize,
    pub max_midi_bytes: usize,
    pub outbound_queue_messages: usize,
    pub outbound_queue_bytes: usize,
    pub messages_per_second: usize,
    pub message_burst: usize,
    pub midi_messages_per_5_seconds: usize,
    pub midi_burst: usize,
}
impl Default for Limits {
    fn default() -> Self {
        Self {
            max_connections: 1024,
            max_connections_per_ip: 32,
            max_members_per_room: 16,
            max_text_bytes: 1024,
            max_midi_bytes: 4_194_304,
            outbound_queue_messages: 64,
            outbound_queue_bytes: 8_388_608,
            messages_per_second: 20,
            message_burst: 40,
            midi_messages_per_5_seconds: 1,
            midi_burst: 2,
        }
    }
}
#[derive(Clone, Debug)]
pub struct Timeouts {
    pub handshake: Duration,
    pub join: Duration,
    pub write: Duration,
    pub heartbeat_interval: Duration,
    pub heartbeat_timeout: Duration,
}
impl Default for Timeouts {
    fn default() -> Self {
        Self {
            handshake: Duration::from_secs(10),
            join: Duration::from_secs(30),
            write: Duration::from_secs(15),
            heartbeat_interval: Duration::from_secs(20),
            heartbeat_timeout: Duration::from_secs(40),
        }
    }
}
#[derive(Clone, Debug)]
pub struct Config {
    pub listen_addr: SocketAddr,
    pub tls_cert_chain_path: PathBuf,
    pub tls_private_key_path: PathBuf,
    pub limits: Limits,
    pub timeouts: Timeouts,
}
#[derive(Clone, Debug)]
pub struct ValidatedConfig {
    pub config: Config,
    pub max_binary_bytes: usize,
    pub assembly_limit: usize,
    pub server_text_response_bound: usize,
    pub min_queue_bytes: usize,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Raw {
    listen_addr: SocketAddr,
    tls_cert_chain_path: PathBuf,
    tls_private_key_path: PathBuf,
    max_connections: Option<usize>,
    max_connections_per_ip: Option<usize>,
    max_members_per_room: Option<usize>,
    max_text_bytes: Option<usize>,
    max_midi_bytes: Option<usize>,
    outbound_queue_messages: Option<usize>,
    outbound_queue_bytes: Option<usize>,
    messages_per_second: Option<usize>,
    message_burst: Option<usize>,
    midi_messages_per_5_seconds: Option<usize>,
    midi_burst: Option<usize>,
    handshake_timeout_seconds: Option<u64>,
    join_timeout_seconds: Option<u64>,
    write_timeout_seconds: Option<u64>,
    heartbeat_interval_seconds: Option<u64>,
    heartbeat_timeout_seconds: Option<u64>,
}
/// One-line reason for a TOML error: the line it is on and the message, never the file's text.
fn describe(text: &str, error: &toml::de::Error) -> String {
    match error.span() {
        Some(span) => {
            let before = &text.as_bytes()[..span.start.min(text.len())];
            let line = before.iter().filter(|byte| **byte == b'\n').count() + 1;
            format!("line {line}: {}", error.message())
        }
        None => error.message().to_owned(),
    }
}
impl Config {
    pub fn from_toml(text: &str) -> Result<Self, ConfigError> {
        let r: Raw =
            toml::from_str(text).map_err(|error| ConfigError::Parse(describe(text, &error)))?;
        let d = Limits::default();
        let t = Timeouts::default();
        Ok(Self {
            listen_addr: r.listen_addr,
            tls_cert_chain_path: r.tls_cert_chain_path,
            tls_private_key_path: r.tls_private_key_path,
            limits: Limits {
                max_connections: r.max_connections.unwrap_or(d.max_connections),
                max_connections_per_ip: r
                    .max_connections_per_ip
                    .unwrap_or(d.max_connections_per_ip),
                max_members_per_room: r.max_members_per_room.unwrap_or(d.max_members_per_room),
                max_text_bytes: r.max_text_bytes.unwrap_or(d.max_text_bytes),
                max_midi_bytes: r.max_midi_bytes.unwrap_or(d.max_midi_bytes),
                outbound_queue_messages: r
                    .outbound_queue_messages
                    .unwrap_or(d.outbound_queue_messages),
                outbound_queue_bytes: r.outbound_queue_bytes.unwrap_or(d.outbound_queue_bytes),
                messages_per_second: r.messages_per_second.unwrap_or(d.messages_per_second),
                message_burst: r.message_burst.unwrap_or(d.message_burst),
                midi_messages_per_5_seconds: r
                    .midi_messages_per_5_seconds
                    .unwrap_or(d.midi_messages_per_5_seconds),
                midi_burst: r.midi_burst.unwrap_or(d.midi_burst),
            },
            timeouts: Timeouts {
                handshake: r
                    .handshake_timeout_seconds
                    .map(Duration::from_secs)
                    .unwrap_or(t.handshake),
                join: r
                    .join_timeout_seconds
                    .map(Duration::from_secs)
                    .unwrap_or(t.join),
                write: r
                    .write_timeout_seconds
                    .map(Duration::from_secs)
                    .unwrap_or(t.write),
                heartbeat_interval: r
                    .heartbeat_interval_seconds
                    .map(Duration::from_secs)
                    .unwrap_or(t.heartbeat_interval),
                heartbeat_timeout: r
                    .heartbeat_timeout_seconds
                    .map(Duration::from_secs)
                    .unwrap_or(t.heartbeat_timeout),
            },
        })
    }
    pub fn validate(self) -> Result<ValidatedConfig, ConfigError> {
        let l = &self.limits;
        for (field, value) in [
            ("max_connections", l.max_connections),
            ("max_connections_per_ip", l.max_connections_per_ip),
            ("max_members_per_room", l.max_members_per_room),
            ("max_text_bytes", l.max_text_bytes),
            ("max_midi_bytes", l.max_midi_bytes),
            ("outbound_queue_messages", l.outbound_queue_messages),
            ("outbound_queue_bytes", l.outbound_queue_bytes),
            ("messages_per_second", l.messages_per_second),
            ("message_burst", l.message_burst),
            ("midi_messages_per_5_seconds", l.midi_messages_per_5_seconds),
            ("midi_burst", l.midi_burst),
        ] {
            if value == 0 {
                return Err(ConfigError::InvalidField(field));
            }
        }
        if l.max_members_per_room > l.max_connections {
            return Err(ConfigError::InvalidField("max_members_per_room"));
        }
        if l.max_connections_per_ip > l.max_connections {
            return Err(ConfigError::InvalidField("max_connections_per_ip"));
        }
        let now = Instant::now();
        for (field, duration) in [
            ("handshake_timeout_seconds", self.timeouts.handshake),
            ("join_timeout_seconds", self.timeouts.join),
            ("write_timeout_seconds", self.timeouts.write),
            (
                "heartbeat_interval_seconds",
                self.timeouts.heartbeat_interval,
            ),
            ("heartbeat_timeout_seconds", self.timeouts.heartbeat_timeout),
        ] {
            if duration.is_zero() || now.checked_add(duration).is_none() {
                return Err(ConfigError::InvalidField(field));
            }
        }
        if self.timeouts.heartbeat_timeout <= self.timeouts.heartbeat_interval {
            return Err(ConfigError::InvalidField("heartbeat_timeout_seconds"));
        }
        if self.tls_cert_chain_path.as_os_str().is_empty() {
            return Err(ConfigError::InvalidField("tls_cert_chain_path"));
        }
        if self.tls_private_key_path.as_os_str().is_empty() {
            return Err(ConfigError::InvalidField("tls_private_key_path"));
        }
        let max_binary_bytes = 258usize
            .checked_add(self.limits.max_midi_bytes)
            .ok_or(ConfigError::InvalidField("max_midi_bytes"))?;
        let text = server_text_response_bound(self.limits.max_members_per_room);
        if max_binary_bytes > isize::MAX as usize
            || self.limits.max_text_bytes > isize::MAX as usize
            || self.limits.outbound_queue_bytes > isize::MAX as usize
        {
            return Err(ConfigError::InvalidField("buffer_size"));
        }
        if self.limits.outbound_queue_bytes < max_binary_bytes.max(text) {
            return Err(ConfigError::InvalidField("outbound_queue_bytes"));
        }
        let assembly_limit = max_binary_bytes.max(self.limits.max_text_bytes);
        if assembly_limit
            .checked_add(4096)
            .is_none_or(|n| n > isize::MAX as usize)
        {
            return Err(ConfigError::InvalidField("buffer_size"));
        }
        Ok(ValidatedConfig {
            assembly_limit,
            min_queue_bytes: max_binary_bytes.max(text),
            max_binary_bytes,
            server_text_response_bound: text,
            config: self,
        })
    }
}
pub fn load_config(path: &Path) -> Result<ValidatedConfig, ConfigError> {
    Config::from_toml(&std::fs::read_to_string(path)?)?.validate()
}
