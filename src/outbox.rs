use crate::protocol::ErrorCode;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
use tokio::sync::{Notify, watch};
use tokio_tungstenite::tungstenite::Message;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CloseReason {
    pub code: ErrorCode,
}
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueueError {
    Closed,
    Full,
}
#[derive(Default)]
struct State {
    pending: VecDeque<Message>,
    items: usize,
    bytes: usize,
    closed: bool,
}
struct Inner {
    state: Mutex<State>,
    items: usize,
    bytes: usize,
    ready: Notify,
    close: watch::Sender<Option<CloseReason>>,
}
#[derive(Clone)]
pub struct OutboxTx {
    inner: Arc<Inner>,
}
pub struct OutboxRx {
    inner: Arc<Inner>,
}
pub struct Delivery {
    message: Message,
    inner: Arc<Inner>,
}
pub fn outbox(items: usize, bytes: usize) -> (OutboxTx, OutboxRx) {
    let (close, _) = watch::channel(None);
    let inner = Arc::new(Inner {
        state: Mutex::new(State::default()),
        items,
        bytes,
        ready: Notify::new(),
        close,
    });
    (
        OutboxTx {
            inner: inner.clone(),
        },
        OutboxRx { inner },
    )
}
fn discard(s: &mut State) {
    while let Some(m) = s.pending.pop_front() {
        s.items -= 1;
        s.bytes -= m.len();
    }
}
impl OutboxTx {
    pub fn try_push(&self, message: Message) -> Result<(), QueueError> {
        let mut s = self.inner.state.lock().unwrap();
        if s.closed {
            return Err(QueueError::Closed);
        }
        let next = s.bytes.checked_add(message.len()).ok_or(QueueError::Full)?;
        if s.items >= self.inner.items || next > self.inner.bytes {
            return Err(QueueError::Full);
        }
        s.items += 1;
        s.bytes = next;
        s.pending.push_back(message);
        drop(s);
        self.inner.ready.notify_one();
        Ok(())
    }
    pub fn request_close(&self, reason: CloseReason) {
        let mut s = self.inner.state.lock().unwrap();
        if s.closed {
            return;
        }
        s.closed = true;
        discard(&mut s);
        self.inner.close.send_replace(Some(reason));
        drop(s);
        self.inner.ready.notify_one();
    }
}
impl OutboxRx {
    pub async fn recv(&mut self) -> Option<Delivery> {
        loop {
            let ready = self.inner.ready.notified();
            {
                let mut s = self.inner.state.lock().unwrap();
                if let Some(message) = s.pending.pop_front() {
                    return Some(Delivery {
                        message,
                        inner: self.inner.clone(),
                    });
                }
                if s.closed {
                    return None;
                }
            }
            ready.await;
        }
    }
    pub fn close_signal(&self) -> watch::Receiver<Option<CloseReason>> {
        self.inner.close.subscribe()
    }
    pub fn close_reason(&self) -> Option<CloseReason> {
        *self.inner.close.borrow()
    }
}
impl Drop for OutboxRx {
    fn drop(&mut self) {
        let mut s = self.inner.state.lock().unwrap();
        s.closed = true;
        discard(&mut s);
    }
}
impl Delivery {
    pub fn message(&self) -> &Message {
        &self.message
    }
}
impl Drop for Delivery {
    fn drop(&mut self) {
        let mut s = self.inner.state.lock().unwrap();
        s.items -= 1;
        s.bytes -= self.message.len();
    }
}
