//! Oneshot channel for single-value communication.
//!
//! Used for `spawn_on()` results and request/response patterns.

use std::cell::Cell;
use std::cell::RefCell;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

struct Inner<T> {
    value: Cell<Option<T>>,
    waker: RefCell<Option<Waker>>,
    sender_dropped: Cell<bool>,
    receiver_dropped: Cell<bool>,
}

/// Create a oneshot channel. The sender can send exactly one value.
///
/// # Examples
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         let (tx, rx) = monterey_channel::oneshot::<u64>();
///         tx.send(42).unwrap();
///         let val = rx.await.unwrap();
///         assert_eq!(val, 42);
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub fn oneshot<T>() -> (OneshotSender<T>, OneshotReceiver<T>) {
    let inner = Rc::new(Inner {
        value: Cell::new(None),
        waker: RefCell::new(None),
        sender_dropped: Cell::new(false),
        receiver_dropped: Cell::new(false),
    });
    (
        OneshotSender {
            inner: inner.clone(),
        },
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
        if self.inner.receiver_dropped.get() {
            return Err(value);
        }
        self.inner.value.set(Some(value));
        if let Some(w) = self.inner.waker.borrow_mut().take() {
            w.wake();
        }
        // Skip our Drop impl (which would set sender_dropped) but still
        // drop the Rc<Inner> to properly decrement the refcount.
        let mut this = ManuallyDrop::new(self);
        // SAFETY: We drop the Rc field directly to decrement the refcount
        // without running OneshotSender::drop (which would incorrectly set
        // sender_dropped). The ManuallyDrop wrapper prevents double-drop.
        unsafe { std::ptr::drop_in_place(&mut this.inner) };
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

impl<T> Drop for OneshotReceiver<T> {
    fn drop(&mut self) {
        self.inner.receiver_dropped.set(true);
    }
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
    fn oneshot_send_recv() {
        let (tx, mut rx) = oneshot::<i32>();
        tx.send(42).unwrap();
        match poll_once(&mut rx) {
            Poll::Ready(Ok(42)) => {}
            other => panic!("expected Ready(Ok(42)), got {:?}", other),
        }
    }

    #[test]
    fn oneshot_recv_before_send() {
        let (tx, mut rx) = oneshot::<i32>();
        assert!(matches!(poll_once(&mut rx), Poll::Pending));
        tx.send(99).unwrap();
        match poll_once(&mut rx) {
            Poll::Ready(Ok(99)) => {}
            other => panic!("expected Ready(Ok(99)), got {:?}", other),
        }
    }

    #[test]
    fn oneshot_drop_sender() {
        let (tx, mut rx) = oneshot::<i32>();
        drop(tx);
        match poll_once(&mut rx) {
            Poll::Ready(Err(RecvError)) => {}
            other => panic!("expected Ready(Err(RecvError)), got {:?}", other),
        }
    }

    #[test]
    fn oneshot_send_drop_receiver() {
        let (tx, rx) = oneshot::<i32>();
        drop(rx);
        // send returns Err because the receiver has been dropped.
        let result = tx.send(42);
        assert_eq!(result, Err(42));
    }

    #[test]
    fn oneshot_send_before_recv_drop_succeeds() {
        let (tx, rx) = oneshot::<i32>();
        // Receiver is still alive, so send succeeds.
        assert!(tx.send(99).is_ok());
        // Dropping receiver after send is fine — value was already stored.
        drop(rx);
    }
}
