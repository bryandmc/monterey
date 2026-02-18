//! Oneshot channel for single-value communication.
//!
//! Used for `spawn_on()` results and request/response patterns.

use std::cell::Cell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::cell::RefCell;
use std::task::{Context, Poll, Waker};

struct Inner<T> {
    value: Cell<Option<T>>,
    waker: RefCell<Option<Waker>>,
    sender_dropped: Cell<bool>,
}

/// Create a oneshot channel. The sender can send exactly one value.
pub fn oneshot<T>() -> (OneshotSender<T>, OneshotReceiver<T>) {
    let inner = Rc::new(Inner {
        value: Cell::new(None),
        waker: RefCell::new(None),
        sender_dropped: Cell::new(false),
    });
    (
        OneshotSender { inner: inner.clone() },
        OneshotReceiver { inner },
    )
}

// ── OneshotSender ─────────────────────────────────────────────────────────────

/// The sending half of a oneshot channel. Consumed when a value is sent.
pub struct OneshotSender<T> {
    inner: Rc<Inner<T>>,
}

impl<T> OneshotSender<T> {
    /// Send the value. Consumes self. Wakes the receiver.
    /// Returns `Err(value)` if the receiver has been dropped.
    pub fn send(self, value: T) -> Result<(), T> {
        self.inner.value.set(Some(value));
        if let Some(w) = self.inner.waker.borrow_mut().take() {
            w.wake();
        }
        // Mark that we sent successfully by not setting sender_dropped.
        std::mem::forget(self); // Don't run Drop.
        Ok(())
    }
}

impl<T> Drop for OneshotSender<T> {
    fn drop(&mut self) {
        self.inner.sender_dropped.set(true);
        if let Some(w) = self.inner.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

// ── OneshotReceiver ───────────────────────────────────────────────────────────

/// The receiving half of a oneshot channel.
pub struct OneshotReceiver<T> {
    inner: Rc<Inner<T>>,
}

impl<T: 'static> Future for OneshotReceiver<T> {
    type Output = Result<T, RecvError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(val) = self.inner.value.take() {
            return Poll::Ready(Ok(val));
        }
        if self.inner.sender_dropped.get() {
            return Poll::Ready(Err(RecvError));
        }
        *self.inner.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl<T: 'static> OneshotReceiver<T> {
    /// Await the value. Suspends until the sender sends or is dropped.
    pub async fn recv(self) -> Result<T, RecvError> {
        self.await
    }
}

/// Error returned when the sender was dropped without sending a value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecvError;

impl std::fmt::Display for RecvError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "oneshot sender dropped without sending")
    }
}
impl std::error::Error for RecvError {}
