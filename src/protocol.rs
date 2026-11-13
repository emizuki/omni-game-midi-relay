use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use tokio_tungstenite::tungstenite::Message;
use unicode_general_category::{GeneralCategory, get_general_category};
use unicode_normalization::UnicodeNormalization;

fn forbidden(ch: char) -> bool {
    matches!(
        get_general_category(ch),
        GeneralCategory::Control
            | GeneralCategory::Format
            | GeneralCategory::LineSeparator
            | GeneralCategory::ParagraphSeparator
    )
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ErrorCode {
    InvalidRoom,
    AlreadyJoined,
    NotJoined,
    RoomFull,
    ShareRateLimited,
    InvalidMessage,
    MessageTooLarge,
    RateLimited,
    SlowConsumer,
    JoinTimeout,
    HeartbeatTimeout,
    WriteTimeout,
    ServerShutdown,
}
impl ErrorCode {
    /// The client-facing identifier: sent as `"code"` in error responses and logged as `reason=`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::InvalidRoom => "invalid_room",
            Self::AlreadyJoined => "already_joined",
            Self::NotJoined => "not_joined",
            Self::RoomFull => "room_full",
            Self::ShareRateLimited => "share_rate_limited",
            Self::InvalidMessage => "invalid_message",
            Self::MessageTooLarge => "message_too_large",
            Self::RateLimited => "rate_limited",
            Self::SlowConsumer => "slow_consumer",
            Self::JoinTimeout => "join_timeout",
            Self::HeartbeatTimeout => "heartbeat_timeout",
            Self::WriteTimeout => "write_timeout",
            Self::ServerShutdown => "server_shutdown",
        }
    }
    pub fn close_code(self) -> Option<u16> {
        match self {
            Self::InvalidMessage | Self::RateLimited | Self::JoinTimeout => Some(1008),
            Self::MessageTooLarge => Some(1009),
            Self::SlowConsumer | Self::WriteTimeout => Some(1013),
            Self::HeartbeatTimeout | Self::ServerShutdown => Some(1001),
            _ => None,
        }
    }
}
impl Serialize for ErrorCode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PacketKind {
    Play,
    Stop,
    Midi,
}
#[derive(Clone, Debug)]
pub struct BinaryPacket {
    pub kind: PacketKind,
    pub bytes: Bytes,
}
#[derive(Clone, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct RoomName(Arc<str>);
impl RoomName {
    pub fn parse(raw: &str) -> Result<Self, ErrorCode> {
        if raw.len() > 256 {
            return Err(ErrorCode::InvalidRoom);
        }
        let mut name: String = raw.trim().nfc().collect();
        let lower = name.to_lowercase();
        name.clear();
        name.extend(lower.nfc());
        if name.is_empty() || name.len() > 256 {
            return Err(ErrorCode::InvalidRoom);
        }
        let mut count = 0;
        for ch in name.chars() {
            count += 1;
            if count > 64 || forbidden(ch) {
                return Err(ErrorCode::InvalidRoom);
            }
        }
        Ok(Self(Arc::from(name)))
    }
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
#[derive(Debug, Eq, PartialEq)]
pub enum Request {
    Join { room: String },
    Leave,
}
impl<'de> Deserialize<'de> for Request {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Field {
            Type,
            Room,
        }
        enum Operation {
            Join,
            Leave,
        }
        impl<'de> Deserialize<'de> for Operation {
            fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct OperationVisitor;
                impl serde::de::Visitor<'_> for OperationVisitor {
                    type Value = Operation;
                    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                        f.write_str("join or leave string")
                    }
                    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Operation, E> {
                        match value {
                            "join" => Ok(Operation::Join),
                            "leave" => Ok(Operation::Leave),
                            _ => Err(E::custom("unknown operation")),
                        }
                    }
                }
                d.deserialize_str(OperationVisitor)
            }
        }
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Request;
            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("join or leave object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Request, A::Error> {
                use serde::de::Error;
                let mut op = None;
                let mut room = None;
                while let Some(key) = map.next_key::<Field>()? {
                    match key {
                        Field::Type if op.is_none() => op = Some(map.next_value::<Operation>()?),
                        Field::Room if room.is_none() => room = Some(map.next_value::<String>()?),
                        _ => return Err(A::Error::custom("duplicate field")),
                    }
                }
                match (op, room) {
                    (Some(Operation::Join), Some(room)) => Ok(Request::Join { room }),
                    (Some(Operation::Leave), None) => Ok(Request::Leave),
                    _ => Err(A::Error::custom("invalid request schema")),
                }
            }
        }
        d.deserialize_map(Visitor)
    }
}
pub fn parse_request(text: &str) -> Result<Request, ErrorCode> {
    serde_json::from_str(text).map_err(|_| ErrorCode::InvalidMessage)
}
/// Everything before a MIDI file's content: type byte, u16 filename length, and a 255-byte name.
pub const MIDI_ENVELOPE_MAX_BYTES: usize = 3 + 255;
pub fn parse_binary(bytes: Bytes, limit: usize) -> Result<BinaryPacket, ErrorCode> {
    if bytes.len() > limit.saturating_add(MIDI_ENVELOPE_MAX_BYTES) {
        return Err(ErrorCode::MessageTooLarge);
    }
    let kind = match bytes.first() {
        Some(1) if bytes.len() == 9 => PacketKind::Play,
        Some(2) if bytes.len() == 17 => PacketKind::Stop,
        Some(3) => {
            let length = bytes.get(1..3).ok_or(ErrorCode::InvalidMessage)?;
            let n = u16::from_be_bytes([length[0], length[1]]) as usize;
            if !(1..=255).contains(&n) {
                return Err(ErrorCode::InvalidMessage);
            }
            let end = 3 + n;
            let data = bytes.get(end..).ok_or(ErrorCode::InvalidMessage)?;
            if data.len() > limit {
                return Err(ErrorCode::MessageTooLarge);
            }
            if data.is_empty() {
                return Err(ErrorCode::InvalidMessage);
            }
            let name =
                std::str::from_utf8(&bytes[3..end]).map_err(|_| ErrorCode::InvalidMessage)?;
            if matches!(name, "." | "..")
                || name
                    .chars()
                    .any(|ch| ch == '/' || ch == '\\' || forbidden(ch))
            {
                return Err(ErrorCode::InvalidMessage);
            }
            PacketKind::Midi
        }
        _ => return Err(ErrorCode::InvalidMessage),
    };
    Ok(BinaryPacket { kind, bytes })
}
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage<'a> {
    Joined { room: &'a str, member_count: usize },
    Members { room: &'a str, member_count: usize },
    Left,
    ShareAccepted { recipient_count: usize },
    Error { code: ErrorCode },
}
pub fn encode_server(message: ServerMessage<'_>) -> Message {
    Message::Text(
        serde_json::to_string(&message)
            .expect("static response serialization")
            .into(),
    )
}
pub fn server_text_response_bound(n: usize) -> usize {
    let room = "🎵".repeat(64);
    [
        encode_server(ServerMessage::Joined {
            room: &room,
            member_count: n,
        })
        .len(),
        encode_server(ServerMessage::Members {
            room: &room,
            member_count: n,
        })
        .len(),
        encode_server(ServerMessage::ShareAccepted { recipient_count: n }).len(),
        encode_server(ServerMessage::Left).len(),
        encode_server(ServerMessage::Error {
            code: ErrorCode::ShareRateLimited,
        })
        .len(),
    ]
    .into_iter()
    .max()
    .unwrap()
}
