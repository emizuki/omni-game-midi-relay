use crate::{
    outbox::{CloseReason, OutboxTx},
    protocol::{BinaryPacket, ErrorCode, PacketKind, RoomName, ServerMessage, encode_server},
};
use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, Mutex},
};
use tokio_tungstenite::tungstenite::Message;
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Ord, PartialOrd)]
pub struct PeerId(pub u64);
#[derive(Debug, Eq, PartialEq)]
pub enum RoomError {
    Recoverable(ErrorCode),
    Gone,
}
struct Peer {
    room: Option<RoomName>,
    tx: OutboxTx,
}
#[derive(Default)]
struct State {
    next: u64,
    peers: HashMap<PeerId, Peer>,
    rooms: HashMap<RoomName, BTreeSet<PeerId>>,
}
pub struct Rooms {
    max_members: usize,
    state: Mutex<State>,
}
pub struct Registration {
    pub id: PeerId,
    owner: Arc<Rooms>,
}
impl State {
    fn detach_membership(&mut self, id: PeerId, room: &RoomName) {
        if let Some(members) = self.rooms.get_mut(room) {
            members.remove(&id);
            if members.is_empty() {
                self.rooms.remove(room);
            }
        }
    }
    fn remove_peer(&mut self, id: PeerId, evict: bool) -> Option<RoomName> {
        let peer = self.peers.remove(&id)?;
        if evict {
            peer.tx.request_close(CloseReason {
                code: ErrorCode::SlowConsumer,
            });
        }
        if let Some(room) = peer.room {
            self.detach_membership(id, &room);
            Some(room)
        } else {
            None
        }
    }
    fn notify(&self, room: &RoomName, skip: Option<PeerId>) -> Vec<PeerId> {
        let Some(members) = self.rooms.get(room) else {
            return Vec::new();
        };
        let message = encode_server(ServerMessage::Members {
            room: room.as_str(),
            member_count: members.len(),
        });
        members
            .iter()
            .copied()
            .filter(|id| Some(*id) != skip)
            .filter(|id| self.peers[id].tx.try_push(message.clone()).is_err())
            .collect()
    }
    fn repair(&mut self, failed: Vec<PeerId>, mut changed: BTreeSet<RoomName>) {
        for id in failed {
            if let Some(room) = self.remove_peer(id, true) {
                changed.insert(room);
            }
        }
        while let Some(room) = changed.pop_first() {
            let failed = self.notify(&room, None);
            for id in failed {
                if let Some(room) = self.remove_peer(id, true) {
                    changed.insert(room);
                }
            }
        }
    }
}
impl Rooms {
    pub fn new(max_members: usize) -> Arc<Self> {
        Arc::new(Self {
            max_members,
            state: Mutex::new(State::default()),
        })
    }
    pub fn register(self: &Arc<Self>, tx: OutboxTx) -> Registration {
        let mut s = self.state.lock().unwrap();
        s.next = s
            .next
            .checked_add(1)
            .expect("connection identity exhausted");
        let id = PeerId(s.next);
        s.peers.insert(id, Peer { room: None, tx });
        Registration {
            id,
            owner: self.clone(),
        }
    }
    pub fn join(&self, id: PeerId, room: RoomName) -> Result<(), RoomError> {
        let mut s = self.state.lock().unwrap();
        let peer = s.peers.get(&id).ok_or(RoomError::Gone)?;
        if peer.room.is_some() {
            return Err(RoomError::Recoverable(ErrorCode::AlreadyJoined));
        }
        let count = s.rooms.get(&room).map_or(0, BTreeSet::len);
        if count >= self.max_members {
            return Err(RoomError::Recoverable(ErrorCode::RoomFull));
        }
        if peer
            .tx
            .try_push(encode_server(ServerMessage::Joined {
                room: room.as_str(),
                member_count: count + 1,
            }))
            .is_err()
        {
            s.repair(vec![id], BTreeSet::new());
            return Err(RoomError::Gone);
        }
        s.peers.get_mut(&id).unwrap().room = Some(room.clone());
        s.rooms.entry(room.clone()).or_default().insert(id);
        let failed = s.notify(&room, Some(id));
        s.repair(failed, BTreeSet::new());
        if s.peers.contains_key(&id) {
            Ok(())
        } else {
            Err(RoomError::Gone)
        }
    }
    pub fn leave(&self, id: PeerId) -> Result<(), RoomError> {
        let mut s = self.state.lock().unwrap();
        let room = s
            .peers
            .get_mut(&id)
            .ok_or(RoomError::Gone)?
            .room
            .take()
            .ok_or(RoomError::Recoverable(ErrorCode::NotJoined))?;
        s.detach_membership(id, &room);
        let failed = if s.peers[&id]
            .tx
            .try_push(encode_server(ServerMessage::Left))
            .is_err()
        {
            vec![id]
        } else {
            Vec::new()
        };
        s.repair(failed, BTreeSet::from([room]));
        if s.peers.contains_key(&id) {
            Ok(())
        } else {
            Err(RoomError::Gone)
        }
    }
    pub fn is_joined(&self, id: PeerId) -> bool {
        self.state
            .lock()
            .unwrap()
            .peers
            .get(&id)
            .is_some_and(|p| p.room.is_some())
    }
    pub fn relay(&self, id: PeerId, packet: BinaryPacket) -> Result<(), RoomError> {
        let mut s = self.state.lock().unwrap();
        let room = s
            .peers
            .get(&id)
            .ok_or(RoomError::Gone)?
            .room
            .clone()
            .ok_or(RoomError::Recoverable(ErrorCode::NotJoined))?;
        let message = Message::Binary(packet.bytes);
        let midi = packet.kind == PacketKind::Midi;
        let mut count = 0;
        let mut failed = Vec::new();
        for target in &s.rooms[&room] {
            if midi && *target == id {
                continue;
            }
            if s.peers[target].tx.try_push(message.clone()).is_err() {
                failed.push(*target);
            } else {
                count += 1;
            }
        }
        if midi
            && s.peers[&id]
                .tx
                .try_push(encode_server(ServerMessage::ShareAccepted {
                    recipient_count: count,
                }))
                .is_err()
        {
            failed.push(id);
        }
        s.repair(failed, BTreeSet::new());
        if s.peers.contains_key(&id) {
            Ok(())
        } else {
            Err(RoomError::Gone)
        }
    }
    pub fn remove(&self, id: PeerId) {
        let mut s = self.state.lock().unwrap();
        if let Some(room) = s.remove_peer(id, false) {
            s.repair(Vec::new(), BTreeSet::from([room]));
        }
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.owner.remove(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::outbox::outbox;
    #[test]
    fn last_departure_releases_room_map_entries() {
        let rooms = Rooms::new(2);
        let (tx, _rx) = outbox(32, 4096);
        let peer = rooms.register(tx);
        for n in 0..10 {
            rooms
                .join(peer.id, RoomName::parse(&format!("room-{n}")).unwrap())
                .unwrap();
            rooms.leave(peer.id).unwrap();
            assert!(rooms.state.lock().unwrap().rooms.is_empty());
        }
    }
    #[test]
    fn rejected_first_join_creates_no_room_and_removes_saturated_peer() {
        let rooms = Rooms::new(2);
        let (tx, rx) = outbox(1, 1);
        let peer = rooms.register(tx);
        assert_eq!(
            rooms.join(peer.id, RoomName::parse("a").unwrap()),
            Err(RoomError::Gone)
        );
        assert!(rooms.state.lock().unwrap().rooms.is_empty());
        assert_eq!(rx.close_reason().unwrap().code, ErrorCode::SlowConsumer);
    }
}
