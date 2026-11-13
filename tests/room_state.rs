use bytes::Bytes;
use omni_game_midi_relay::{outbox::*, protocol::*, rooms::*};
use serde_json::{Value, json};
use std::{
    sync::{Arc, Barrier},
    time::Duration,
};
use tokio_tungstenite::tungstenite::Message;
async fn next(rx: &mut OutboxRx) -> Message {
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap()
        .message()
        .clone()
}
async fn text(rx: &mut OutboxRx) -> Value {
    serde_json::from_str(next(rx).await.to_text().unwrap()).unwrap()
}
const STOP: &[u8] = b"\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00";

fn stop() -> BinaryPacket {
    parse_binary(Bytes::from_static(STOP), 32).unwrap()
}
fn share() -> BinaryPacket {
    parse_binary(Bytes::from_static(b"\x03\x00\x01aX"), 32).unwrap()
}
#[tokio::test]
async fn equal_authority_and_creator_departure() {
    let r = Rooms::new(3);
    let (tx, mut a) = outbox(32, 4096);
    let ra = r.register(tx);
    let (tx, mut b) = outbox(32, 4096);
    let rb = r.register(tx);
    r.join(ra.id, RoomName::parse("music").unwrap()).unwrap();
    assert_eq!(text(&mut a).await["member_count"], 1);
    r.join(rb.id, RoomName::parse("MUSIC").unwrap()).unwrap();
    assert_eq!(text(&mut b).await["member_count"], 2);
    text(&mut a).await;
    r.relay(rb.id, stop()).unwrap();
    assert_eq!(
        next(&mut a).await,
        Message::Binary(Bytes::from_static(STOP))
    );
    next(&mut b).await;
    drop(ra);
    assert_eq!(text(&mut b).await["member_count"], 1);
    r.relay(rb.id, share()).unwrap();
    assert_eq!(
        text(&mut b).await,
        json!({"type":"share_accepted","recipient_count":0})
    );
    r.relay(rb.id, stop()).unwrap();
    assert_eq!(
        next(&mut b).await,
        Message::Binary(Bytes::from_static(STOP))
    );
}
#[tokio::test]
async fn leave_orders_old_packets_before_left_and_new_room() {
    let r = Rooms::new(2);
    let (tx, mut a) = outbox(32, 4096);
    let ra = r.register(tx);
    let (tx, mut b) = outbox(32, 4096);
    let rb = r.register(tx);
    r.join(ra.id, RoomName::parse("a").unwrap()).unwrap();
    text(&mut a).await;
    r.join(rb.id, RoomName::parse("a").unwrap()).unwrap();
    text(&mut b).await;
    text(&mut a).await;
    r.relay(ra.id, share()).unwrap();
    assert_eq!(text(&mut a).await["recipient_count"], 1);
    r.leave(rb.id).unwrap();
    r.join(rb.id, RoomName::parse("b").unwrap()).unwrap();
    assert_eq!(next(&mut b).await, Message::Binary(share().bytes));
    assert_eq!(text(&mut b).await["type"], "left");
    assert_eq!(text(&mut b).await["room"], "b");
    text(&mut a).await;
    r.relay(ra.id, stop()).unwrap();
    next(&mut a).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), b.recv())
            .await
            .is_err()
    );
    r.leave(rb.id).unwrap();
    text(&mut b).await;
    r.join(rb.id, RoomName::parse("a").unwrap()).unwrap();
    text(&mut b).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(10), b.recv())
            .await
            .is_err()
    );
}
#[tokio::test]
async fn member_limit_and_rejected_join_leave_membership_unchanged() {
    let r = Rooms::new(1);
    let (tx, mut a) = outbox(32, 4096);
    let a_reg = r.register(tx);
    let (tx, mut b) = outbox(32, 4096);
    let b_reg = r.register(tx);
    r.join(a_reg.id, RoomName::parse("a").unwrap()).unwrap();
    text(&mut a).await;
    assert_eq!(
        r.join(a_reg.id, RoomName::parse("b").unwrap()),
        Err(RoomError::Recoverable(ErrorCode::AlreadyJoined))
    );
    assert_eq!(
        r.join(b_reg.id, RoomName::parse("a").unwrap()),
        Err(RoomError::Recoverable(ErrorCode::RoomFull))
    );
    assert_eq!(
        r.leave(b_reg.id),
        Err(RoomError::Recoverable(ErrorCode::NotJoined))
    );
    drop(a_reg);
    r.join(b_reg.id, RoomName::parse("a").unwrap()).unwrap();
    assert_eq!(text(&mut b).await["member_count"], 1);
}
#[tokio::test]
async fn saturation_evicts_slow_peer_without_stalling_healthy_peer() {
    let r = Rooms::new(2);
    let (tx, mut a) = outbox(32, 4096);
    let ra = r.register(tx);
    let (tx, mut b) = outbox(1, 4096);
    let rb = r.register(tx);
    r.join(ra.id, RoomName::parse("a").unwrap()).unwrap();
    text(&mut a).await;
    r.join(rb.id, RoomName::parse("a").unwrap()).unwrap();
    let held = b.recv().await.unwrap();
    text(&mut a).await;
    r.relay(ra.id, stop()).unwrap();
    assert_eq!(next(&mut a).await, Message::Binary(stop().bytes));
    assert_eq!(text(&mut a).await["member_count"], 1);
    assert_eq!(b.close_reason().unwrap().code, ErrorCode::SlowConsumer);
    assert!(!r.is_joined(rb.id));
    drop(held);
    r.relay(ra.id, stop()).unwrap();
    next(&mut a).await;
}
#[tokio::test]
async fn concurrent_senders_have_identical_observer_order() {
    let r = Rooms::new(5);
    let mut regs = Vec::new();
    let mut receivers = Vec::new();
    for _ in 0..4 {
        let (tx, rx) = outbox(64, 4096);
        let reg = r.register(tx);
        r.join(reg.id, RoomName::parse("a").unwrap()).unwrap();
        regs.push(reg);
        receivers.push(rx);
    }
    for (i, rx) in receivers.iter_mut().enumerate() {
        for _ in 0..(4 - i) {
            text(rx).await;
        }
    }
    let (tx, mut slow) = outbox(1, 4096);
    let slow_reg = r.register(tx);
    r.join(slow_reg.id, RoomName::parse("a").unwrap()).unwrap();
    let held = slow.recv().await.unwrap();
    for rx in &mut receivers {
        assert_eq!(text(rx).await["member_count"], 5);
    }
    let barrier = Arc::new(Barrier::new(2));
    std::thread::scope(|scope| {
        for (i, reg) in regs.iter().take(2).enumerate() {
            let r = r.clone();
            let barrier = barrier.clone();
            let id = reg.id;
            scope.spawn(move || {
                barrier.wait();
                for n in 0..8 {
                    let mut b = vec![1];
                    b.extend(((i * 100 + n) as i64).to_be_bytes());
                    r.relay(id, parse_binary(b.into(), 32).unwrap()).unwrap();
                    r.relay(id, stop()).unwrap();
                }
                if i == 0 {
                    r.leave(id).unwrap();
                }
            });
        }
    });
    let mut vectors = Vec::new();
    for rx in receivers.iter_mut().skip(2) {
        let mut v = Vec::new();
        for _ in 0..34 {
            v.push(next(rx).await);
        }
        vectors.push(v);
    }
    assert_eq!(vectors[0], vectors[1]);
    assert_eq!(
        vectors[0]
            .iter()
            .filter(|m| matches!(m,Message::Binary(b) if b.as_ref()==STOP))
            .count(),
        16
    );
    for i in 0..2 {
        for n in 0..8 {
            let mut bytes = vec![1];
            bytes.extend(((i * 100 + n) as i64).to_be_bytes());
            assert!(vectors[0].contains(&Message::Binary(bytes.into())));
        }
    }
    assert_eq!(slow.close_reason().unwrap().code, ErrorCode::SlowConsumer);
    assert!(!r.is_joined(slow_reg.id));
    drop(held);
    loop {
        if next(&mut receivers[0]).await == encode_server(ServerMessage::Left) {
            break;
        }
    }
    r.relay(regs[1].id, stop()).unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), receivers[0].recv())
            .await
            .is_err()
    );
}
#[tokio::test]
async fn simultaneous_first_join_and_many_distinct_rooms() {
    let r = Rooms::new(2);
    let (tx, mut a) = outbox(32, 4096);
    let ra = r.register(tx);
    let (tx, mut b) = outbox(32, 4096);
    let rb = r.register(tx);
    let barrier = Arc::new(Barrier::new(2));
    std::thread::scope(|s| {
        for id in [ra.id, rb.id] {
            let r = r.clone();
            let bar = barrier.clone();
            s.spawn(move || {
                bar.wait();
                r.join(id, RoomName::parse("a").unwrap()).unwrap();
            });
        }
    });
    let mut counts = vec![
        text(&mut a).await["member_count"].as_u64().unwrap(),
        text(&mut b).await["member_count"].as_u64().unwrap(),
    ];
    counts.sort();
    assert_eq!(counts, vec![1, 2]);
    let mut regs = Vec::new();
    for i in 0..128 {
        let (tx, mut rx) = outbox(2, 4096);
        let reg = r.register(tx);
        r.join(reg.id, RoomName::parse(&format!("room-{i}")).unwrap())
            .unwrap();
        assert_eq!(text(&mut rx).await["member_count"], 1);
        regs.push(reg);
    }
}
