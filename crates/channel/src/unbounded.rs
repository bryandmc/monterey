//! Unbounded MPSC channel (single-thread, no atomics).
//!
//! Senders never suspend — the queue grows without limit.
//! Use when backpressure isn't needed or the consumer is always fast enough.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::bounded::SendError;

struct Inner<T> {
    queue: VecDeque<T>,
    recv_waker: Option<Waker>,
    closed: bool,
    sender_count: usize,
}

/// Create an unbounded MPSC channel. Both halves are `!Send`.
pub fn unbounded<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let inner = Rc::new(RefCell::new(Inner {
        queue: VecDeque::new(),
        recv_waker: None,
        closed: false,
        sender_count: 1,
    }));
    (
        UnboundedSender { inner: inner.clone() },
        UnboundedReceiver { inner },
    )
}

// ── UnboundedSender ───────────────────────────────────────────────────────────

pub struct UnboundedSender<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T> Clone for UnboundedSender<T> {
    fn clone(&self) -> Self {
        self.inner.borrow_mut().sender_count += 1;
        UnboundedSender { inner: self.inner.clone() }
    }
}

impl<T> Drop for UnboundedSender<T> {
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

impl<T> UnboundedSender<T> {
    /// Send a value. Never suspends. Returns `Err` only if receiver is dropped.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let mut inner = self.inner.borrow_mut();
        if inner.closed {
            return Err(SendError(value));
        }
        inner.queue.push_back(value);
        if let Some(w) = inner.recv_waker.take() {
            w.wake();
        }
        Ok(())
    }
}

// ── UnboundedReceiver ─────────────────────────────────────────────────────────

pub struct UnboundedReceiver<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T: 'static> UnboundedReceiver<T> {
    /// Receive the next value. Suspends if the channel is empty.
    /// Returns `None` when all senders are dropped.
    pub async fn recv(&mut self) -> Option<T> {
        UnboundedRecvFuture { inner: self.inner.clone() }.await
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Option<T> {
        self.inner.borrow_mut().queue.pop_front()
    }
}

struct UnboundedRecvFuture<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T: 'static> Future for UnboundedRecvFuture<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut inner = self.inner.borrow_mut();
        if let Some(val) = inner.queue.pop_front() {
            return Poll::Ready(Some(val));
        }
        if inner.closed {
            return Poll::Ready(None);
        }
        inner.recv_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}
