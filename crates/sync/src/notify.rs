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
        NotifiedFuture { notify: self, registered: false }.await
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
