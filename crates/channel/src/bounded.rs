//! Bounded MPSC channel (single-thread, no atomics).

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

struct Inner<T> {
    queue: VecDeque<T>,
    capacity: usize,
    /// Waker for the receiver (notified when data is pushed).
    recv_waker: Option<Waker>,
    /// Wakers for senders blocked on a full channel.
    send_wakers: VecDeque<Waker>,
    /// True once all senders are dropped.
    closed: bool,
    /// Number of live `Sender` clones.
    sender_count: usize,
}

/// Create a bounded MPSC channel with the given capacity.
/// Both halves are `!Send` — they can only be used on the core that created them.
pub fn bounded<T>(capacity: usize) -> (Sender<T>, Receiver<T>) {
    let inner = Rc::new(RefCell::new(Inner {
        queue: VecDeque::with_capacity(capacity.min(64)),
        capacity,
        recv_waker: None,
        send_wakers: VecDeque::new(),
        closed: false,
        sender_count: 1,
    }));
    (
        Sender { inner: inner.clone() },
        Receiver { inner },
    )
}

// ── Sender ────────────────────────────────────────────────────────────────────

pub struct Sender<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        self.inner.borrow_mut().sender_count += 1;
        Sender { inner: self.inner.clone() }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.sender_count -= 1;
        if inner.sender_count == 0 {
            inner.closed = true;
            if let Some(w) = inner.recv_waker.take() {
                w.wake();
            }
        }
    }
}

impl<T: 'static> Sender<T> {
    /// Send a value, suspending if the channel is full.
    /// Returns `Err` if the receiver has been dropped.
    pub async fn send(&self, value: T) -> Result<(), SendError<T>> {
        SendFuture { inner: self.inner.clone(), value: Some(value) }.await
    }

    /// Try to send without suspending.
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        let mut inner = self.inner.borrow_mut();
        if inner.closed {
            return Err(TrySendError::Closed(value));
        }
        if inner.queue.len() >= inner.capacity {
            return Err(TrySendError::Full(value));
        }
        inner.queue.push_back(value);
        if let Some(w) = inner.recv_waker.take() {
            w.wake();
        }
        Ok(())
    }
}

struct SendFuture<T> {
    inner: Rc<RefCell<Inner<T>>>,
    value: Option<T>,
}

// SAFETY: SendFuture holds no self-referential data and doesn't need to stay
// in place — it just holds an Rc<RefCell<>> and Option<T>.
impl<T> Unpin for SendFuture<T> {}

impl<T: 'static> Future for SendFuture<T> {
    type Output = Result<(), SendError<T>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Check closed and capacity without holding the borrow across self.value access.
        let (closed, has_space) = {
            let inner = self.inner.borrow();
            (inner.closed, inner.queue.len() < inner.capacity)
        };

        if closed {
            return Poll::Ready(Err(SendError(self.value.take().unwrap())));
        }
        if has_space {
            let value = self.value.take().unwrap();
            let mut inner = self.inner.borrow_mut();
            inner.queue.push_back(value);
            if let Some(w) = inner.recv_waker.take() {
                w.wake();
            }
            return Poll::Ready(Ok(()));
        }
        // Channel is full — register waker and suspend.
        self.inner.borrow_mut().send_wakers.push_back(cx.waker().clone());
        Poll::Pending
    }
}

// ── Receiver ──────────────────────────────────────────────────────────────────

pub struct Receiver<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T: 'static> Receiver<T> {
    /// Receive the next value, suspending if the channel is empty.
    /// Returns `None` when all senders are dropped and the channel is drained.
    pub async fn recv(&mut self) -> Option<T> {
        RecvFuture { inner: self.inner.clone() }.await
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let mut inner = self.inner.borrow_mut();
        if let Some(val) = inner.queue.pop_front() {
            // Wake a blocked sender if there is one.
            if let Some(w) = inner.send_wakers.pop_front() {
                w.wake();
            }
            Ok(val)
        } else if inner.closed {
            Err(TryRecvError::Closed)
        } else {
            Err(TryRecvError::Empty)
        }
    }
}

struct RecvFuture<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T: 'static> Future for RecvFuture<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut inner = self.inner.borrow_mut();
        if let Some(val) = inner.queue.pop_front() {
            if let Some(w) = inner.send_wakers.pop_front() {
                w.wake();
            }
            return Poll::Ready(Some(val));
        }
        if inner.closed {
            return Poll::Ready(None);
        }
        inner.recv_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

// ── Error types ───────────────────────────────────────────────────────────────

#[derive(Debug)]
pub struct SendError<T>(pub T);

impl<T> std::fmt::Display for SendError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "send on closed channel")
    }
}
impl<T: std::fmt::Debug> std::error::Error for SendError<T> {}

#[derive(Debug)]
pub enum TrySendError<T> {
    Full(T),
    Closed(T),
}

impl<T> std::fmt::Display for TrySendError<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Full(_) => write!(f, "channel full"),
            Self::Closed(_) => write!(f, "channel closed"),
        }
    }
}
impl<T: std::fmt::Debug> std::error::Error for TrySendError<T> {}

#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    Empty,
    Closed,
}

impl std::fmt::Display for TryRecvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "channel empty"),
            Self::Closed => write!(f, "channel closed"),
        }
    }
}
impl std::error::Error for TryRecvError {}
