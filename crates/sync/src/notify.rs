//! Task notification primitive (similar to `tokio::sync::Notify`).

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

/// Allows tasks to wait for a notification signal.
///
/// `!Send`, `!Sync`, no atomics.
pub struct Notify {
    waiters: RefCell<VecDeque<Waker>>,
}

impl Notify {
    pub fn new() -> Self {
        Self {
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    /// Suspend the current task until `notify_one()` or `notify_all()` is called.
    pub async fn notified(&self) {
        NotifiedFuture {
            notify: self,
            registered: false,
        }
        .await
    }

    /// Wake one waiting task (FIFO order).
    pub fn notify_one(&self) {
        if let Some(w) = self.waiters.borrow_mut().pop_front() {
            w.wake();
        }
    }

    /// Wake all waiting tasks.
    pub fn notify_all(&self) {
        let wakers: Vec<_> = self.waiters.borrow_mut().drain(..).collect();
        for w in wakers {
            w.wake();
        }
    }
}

impl Default for Notify {
    fn default() -> Self {
        Self::new()
    }
}

struct NotifiedFuture<'a> {
    notify: &'a Notify,
    /// `false` = not yet registered, `true` = waker is in the waiter queue.
    ///
    /// In monterey's thread-per-core model, a task is only re-polled when its
    /// waker is invoked (no spurious wakes). So if we're polled again after
    /// registering, it means notify_one/notify_all consumed our waker.
    registered: bool,
}

impl<'a> Future for NotifiedFuture<'a> {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.registered {
            // We've been polled again — this means we were woken.
            Poll::Ready(())
        } else {
            self.notify
                .waiters
                .borrow_mut()
                .push_back(cx.waker().clone());
            self.registered = true;
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{RawWaker, RawWakerVTable, Waker};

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
    fn notify_one() {
        let n = Notify::new();
        let mut fut = n.notified();
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        n.notify_one();
        assert!(matches!(poll_once(&mut fut), Poll::Ready(())));
    }

    #[test]
    fn notify_all() {
        let n = Notify::new();
        let mut f1 = n.notified();
        let mut f2 = n.notified();
        assert!(matches!(poll_once(&mut f1), Poll::Pending));
        assert!(matches!(poll_once(&mut f2), Poll::Pending));
        n.notify_all();
        assert!(matches!(poll_once(&mut f1), Poll::Ready(())));
        assert!(matches!(poll_once(&mut f2), Poll::Ready(())));
    }

    #[test]
    fn notify_before_wait() {
        let n = Notify::new();
        // notify_one before anyone waits — no one to wake.
        n.notify_one();
        // Now create a future and poll it — first poll always registers, returns Pending.
        let mut fut = n.notified();
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }

    #[test]
    fn notify_multiple_waiters_one() {
        let n = Notify::new();
        let mut f1 = n.notified();
        let mut f2 = n.notified();
        assert!(matches!(poll_once(&mut f1), Poll::Pending));
        assert!(matches!(poll_once(&mut f2), Poll::Pending));
        // notify_one pops one waker from the queue (FIFO).
        n.notify_one();
        // Verify exactly one waker was removed from the queue.
        assert_eq!(n.waiters.borrow().len(), 1);
    }

    #[test]
    fn notify_default() {
        let n = Notify::default();
        let mut fut = n.notified();
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }
}
