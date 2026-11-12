use bytes::Bytes;
use omni_game_midi_relay::{
    outbox::{CloseReason, QueueError, outbox},
    protocol::ErrorCode,
    resources::{Admission, TokenBucket},
};
use std::{net::IpAddr, time::Duration};
use tokio::{sync::Barrier, time::Instant};
use tokio_tungstenite::tungstenite::Message;
fn data() -> Message {
    Message::Binary(Bytes::from_static(b"1234"))
}
#[tokio::test]
async fn writing_lease_retains_item_and_byte_budget() {
    for (items, bytes) in [(1, 100), (4, 4)] {
        let (tx, mut rx) = outbox(items, bytes);
        tx.try_push(data()).unwrap();
        let held = rx.recv().await.unwrap();
        assert_eq!(tx.try_push(data()), Err(QueueError::Full));
        drop(held);
        tx.try_push(data()).unwrap();
        drop(rx.recv().await.unwrap());
    }
}
#[test]
fn monotonic_fractional_refill_preserves_burst_ceiling() {
    let now = Instant::now();
    let mut b = TokenBucket::new(1, Duration::from_secs(5), 2, now);
    assert!(b.take(now));
    assert!(b.take(now));
    assert!(!b.take(now));
    assert!(!b.take(now + Duration::from_millis(4999)));
    assert!(b.take(now + Duration::from_secs(5)));
    assert!(!b.take(now + Duration::from_secs(5)));
    assert!(b.take(now + Duration::from_secs(100)));
    assert!(b.take(now + Duration::from_secs(100)));
    assert!(!b.take(now + Duration::from_secs(100)));
}
#[test]
fn admission_counts_nat_addresses_and_releases_both_limits() {
    let gate = Admission::new(2, 1);
    let a: IpAddr = "192.0.2.1".parse().unwrap();
    let first = gate.try_acquire(a).unwrap();
    assert!(
        gate.try_acquire("::ffff:192.0.2.1".parse().unwrap())
            .is_none()
    );
    let second = gate.try_acquire("192.0.2.2".parse().unwrap()).unwrap();
    assert!(gate.try_acquire("192.0.2.3".parse().unwrap()).is_none());
    drop(first);
    assert!(gate.try_acquire(a).is_some());
    drop(second);
}
#[tokio::test]
async fn closed_empty_queue_wakes_and_preserves_first_reason() {
    let (tx, mut rx) = outbox(2, 8);
    let signal = rx.close_signal();
    let reader = tokio::spawn(async move { rx.recv().await.is_none() });
    tx.request_close(CloseReason {
        code: ErrorCode::SlowConsumer,
    });
    tx.request_close(CloseReason {
        code: ErrorCode::ServerShutdown,
    });
    assert_eq!(signal.borrow().unwrap().code, ErrorCode::SlowConsumer);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), reader)
            .await
            .unwrap()
            .unwrap()
    );
}
#[tokio::test]
async fn close_discards_queued_but_guard_releases_its_own_charge() {
    let (tx, mut rx) = outbox(2, 8);
    tx.try_push(data()).unwrap();
    let held = rx.recv().await.unwrap();
    tx.try_push(data()).unwrap();
    tx.request_close(CloseReason {
        code: ErrorCode::ServerShutdown,
    });
    drop(held);
    assert!(rx.recv().await.is_none());
    assert_eq!(tx.try_push(data()), Err(QueueError::Closed));
    let (tx, rx) = outbox(2, 8);
    drop(rx);
    assert_eq!(tx.try_push(data()), Err(QueueError::Closed));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_admission_never_overbooks() {
    let gate = Admission::new(4, 4);
    let barrier = std::sync::Arc::new(Barrier::new(16));
    let release = std::sync::Arc::new(Barrier::new(16));
    let mut jobs = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let (g, b, r) = (gate.clone(), barrier.clone(), release.clone());
        jobs.spawn(async move {
            b.wait().await;
            let p = g.try_acquire("192.0.2.1".parse().unwrap());
            let accepted = p.is_some();
            r.wait().await;
            drop(p);
            accepted
        });
    }
    let mut n = 0;
    while let Some(r) = jobs.join_next().await {
        n += usize::from(r.unwrap());
    }
    assert_eq!(n, 4);
    assert!(gate.try_acquire("192.0.2.1".parse().unwrap()).is_some());
}
