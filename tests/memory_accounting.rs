//! Queue byte accounting must reflect the memory a queued message keeps alive.
//!
//! tungstenite hands out message payloads as slices of the connection's read buffer. A relayed
//! 9-byte Play that still points into a multi-MiB buffer would be charged 9 bytes against the
//! recipient's queue while pinning the whole allocation. This test observes live heap bytes, so it
//! does not depend on how the relay avoids that.
mod common;
use bytes::Bytes;
use common::*;
use omni_game_midi_relay::{
    outbox::outbox,
    protocol::RoomName,
    resources::Admission,
    rooms::Rooms,
    session::{SessionContext, accept_and_run},
};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::tungstenite::Message;

/// Counts live heap bytes; this test binary has no other global allocator concerns.
struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
// SAFETY: every method forwards to `System` unchanged and only maintains the counter.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(layout.size(), Relaxed);
        }
        ptr
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Relaxed);
    }
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, new_size) };
        if !moved.is_null() {
            LIVE.fetch_add(new_size, Relaxed);
            LIVE.fetch_sub(layout.size(), Relaxed);
        }
        moved
    }
}
#[global_allocator]
static ALLOC: Counting = Counting;

const MIDI_CONTENT: usize = 512 * 1024;
const CYCLES: usize = 40;

fn play(n: i64) -> Bytes {
    let mut raw = vec![1];
    raw.extend_from_slice(&n.to_be_bytes());
    raw.into()
}

#[tokio::test]
async fn queued_play_does_not_pin_the_senders_read_buffer() {
    let f = Fixture::new();
    let mut cfg = f.config();
    cfg.limits.max_midi_bytes = MIDI_CONTENT;
    // One MIDI token: the first share is admitted, every later one is the recoverable
    // `share_rate_limited` (the loop finishes well inside the five-second refill).
    cfg.limits.midi_burst = 1;
    cfg.limits.messages_per_second = 10_000;
    cfg.limits.message_burst = 10_000;
    let cfg = Arc::new(cfg.validate().unwrap());
    let tls = TlsAcceptor::from(
        omni_game_midi_relay::tls::load_tls(
            &cfg.config.tls_cert_chain_path,
            &cfg.config.tls_private_key_path,
        )
        .unwrap(),
    );
    let rooms = Rooms::new(4);
    let admission = Admission::new(4, 4);

    // A member that never reads: its queue keeps every message it is given.
    let (tx, mut stalled) = outbox(256, 64 * 1024 * 1024);
    let member = rooms.register(tx);
    rooms
        .join(member.id, RoomName::parse("pin").unwrap())
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_stop, signal) = watch::channel(false);
    let client = tokio::spawn(WsPeer::connect(
        addr,
        f.client_tls.clone(),
        "/ws",
        Some(PROTOCOL),
    ));
    let (stream, peer) = listener.accept().await.unwrap();
    let permit = admission.try_acquire(peer.ip()).unwrap();
    let _session = tokio::spawn(accept_and_run(
        stream,
        permit,
        SessionContext {
            cfg: cfg.clone(),
            tls: tls.clone(),
            rooms: rooms.clone(),
            shutdown: signal.clone(),
        },
    ));
    let mut sender = client.await.unwrap().unwrap();
    assert_eq!(sender.join("pin").await["member_count"], 2);

    let mut midi = vec![3, 0, 1, b'a'];
    midi.resize(4 + MIDI_CONTENT, 7);
    let midi = Bytes::from(midi);
    sender.send_binary(midi.clone()).await;
    assert_eq!(sender.recv_text().await["recipient_count"], 1);

    let before = LIVE.load(Relaxed);
    for n in 0..CYCLES as i64 {
        // A rejected share makes the server read another large frame, then a tiny Play follows.
        sender.send_binary(midi.clone()).await;
        assert_eq!(sender.recv_text().await["code"], "share_rate_limited");
        sender.send_binary(play(n)).await;
        assert_eq!(sender.recv_binary().await, play(n));
    }
    let growth = LIVE.load(Relaxed).saturating_sub(before);

    let mut queued_plays = 0;
    while let Ok(Some(lease)) =
        tokio::time::timeout(Duration::from_millis(50), stalled.recv()).await
    {
        if matches!(lease.message(), Message::Binary(b) if b.len() == 9) {
            queued_plays += 1;
        }
    }
    assert_eq!(
        queued_plays, CYCLES,
        "the stalled member must still hold every Play for this test to model a slow reader"
    );
    assert!(
        growth < 4 * MIDI_CONTENT,
        "{CYCLES} queued 9-byte Plays kept {growth} bytes alive (about {} per Play); \
         they pin the sender's read buffers instead of owning their bytes",
        growth / CYCLES
    );
}
