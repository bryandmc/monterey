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
    receiver_dropped: bool,
    sender_count: usize,
}

/// Create an unbounded MPSC channel. Both halves are `!Send`.
///
/// # Examples
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         let (tx, mut rx) = monterey_channel::unbounded::<String>();
///         tx.send("hello".into()).unwrap();
///         let msg = rx.recv().await.unwrap();
///         assert_eq!(msg, "hello");
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub fn unbounded<T>() -> (UnboundedSender<T>, UnboundedReceiver<T>) {
    let inner = Rc::new(RefCell::new(Inner {
        queue: VecDeque::new(),
        recv_waker: None,
        closed: false,
        receiver_dropped: false,
        sender_count: 1,
    }));
    (
        UnboundedSender {
            inner: inner.clone(),
        },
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
        UnboundedSender {
            inner: self.inner.clone(),
        }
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
    /// Send a value. Never suspends. Returns `Err` if the receiver is dropped.
    pub fn send(&self, value: T) -> Result<(), SendError<T>> {
        let mut inner = self.inner.borrow_mut();
        if inner.closed || inner.receiver_dropped {
            return Err(SendError(value));
        }
        inner.queue.push_back(value);
        if let Some(w) = inner.recv_waker.take() {
            w.wake();
        }
        Ok(())
    }
}

impl<T> UnboundedSender<T> {
    /// Returns true if the receiver has been dropped and this channel is closed.
    pub fn is_closed(&self) -> bool {
        self.inner.borrow().receiver_dropped
    }

    /// Returns the number of messages currently in the channel.
    pub fn len(&self) -> usize {
        self.inner.borrow().queue.len()
    }

    /// Returns true if the channel has no pending messages.
    pub fn is_empty(&self) -> bool {
        self.inner.borrow().queue.is_empty()
    }
}

// ── UnboundedReceiver ─────────────────────────────────────────────────────────

pub struct UnboundedReceiver<T> {
    inner: Rc<RefCell<Inner<T>>>,
}

impl<T> Drop for UnboundedReceiver<T> {
    fn drop(&mut self) {
        self.inner.borrow_mut().receiver_dropped = true;
    }
}

impl<T: 'static> UnboundedReceiver<T> {
    /// Receive the next value. Suspends if the channel is empty.
    /// Returns `None` when all senders are dropped.
    pub async fn recv(&mut self) -> Option<T> {
        UnboundedRecvFuture {
            inner: self.inner.clone(),
        }
        .await
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<T, crate::bounded::TryRecvError> {
        let mut inner = self.inner.borrow_mut();
        if let Some(val) = inner.queue.pop_front() {
            Ok(val)
        } else if inner.closed {
            Err(crate::bounded::TryRecvError::Closed)
        } else {
            Err(crate::bounded::TryRecvError::Empty)
        }
    }
}

impl<T> UnboundedReceiver<T> {
    /// Returns the number of messages currently in the channel.
    pub fn len(&self) -> usize {
        self.inner.borrow().queue.len()
    }

    /// Returns true if the channel has no pending messages.
    pub fn is_empty(&self) -> bool {
        self.inner.borrow().queue.is_empty()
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{RawWaker, RawWakerVTable};

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_once<F: Future>(f: &mut F) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        unsafe { Pin::new_unchecked(f).poll(&mut cx) }
    }

    #[test]
    fn unbounded_send_recv() {
        let (tx, mut rx) = unbounded::<i32>();
        tx.send(42).unwrap();
        assert_eq!(rx.try_recv().unwrap(), 42);
    }

    #[test]
    fn unbounded_try_recv_empty() {
        let (_tx, mut rx) = unbounded::<i32>();
        assert_eq!(rx.try_recv(), Err(crate::bounded::TryRecvError::Empty));
    }

    #[test]
    fn unbounded_recv_closed() {
        let (tx, mut rx) = unbounded::<i32>();
        drop(tx);
        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(None));
    }

    #[test]
    fn unbounded_send_after_recv_dropped() {
        // Dropping receiver closes the channel from sender's perspective.
        let (tx, rx) = unbounded::<i32>();
        assert!(!tx.is_closed());
        drop(rx);
        assert!(tx.is_closed());
        assert!(tx.send(1).is_err());
    }

    #[test]
    fn unbounded_send_closed_sender_side() {
        let (tx, mut rx) = unbounded::<i32>();
        tx.send(1).unwrap();
        drop(tx);
        assert_eq!(rx.try_recv().unwrap(), 1);
        // Channel drained and closed — recv returns None.
        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(None));
    }

    #[test]
    fn unbounded_many_values() {
        let (tx, mut rx) = unbounded::<i32>();
        for i in 0..1000 {
            tx.send(i).unwrap();
        }
        for i in 0..1000 {
            assert_eq!(rx.try_recv().unwrap(), i);
        }
        assert_eq!(rx.try_recv(), Err(crate::bounded::TryRecvError::Empty));
    }

    #[test]
    fn unbounded_clone_sender() {
        let (tx, mut rx) = unbounded::<i32>();
        let tx2 = tx.clone();
        tx.send(1).unwrap();
        tx2.send(2).unwrap();
        drop(tx);
        assert_eq!(rx.try_recv().unwrap(), 1);
        assert_eq!(rx.try_recv().unwrap(), 2);
        // Channel still open.
        assert_eq!(rx.try_recv(), Err(crate::bounded::TryRecvError::Empty));
        drop(tx2);
        // Now closed.
        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(None));
    }
}
