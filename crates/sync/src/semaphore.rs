//! Counting semaphore (single-thread, no atomics).

use std::cell::Cell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

/// Counting semaphore. Suspends tasks that request more permits than available.
///
/// `!Send`, `!Sync`, no atomics.
pub struct Semaphore {
    permits: Cell<usize>,
    waiters: std::cell::RefCell<VecDeque<(usize, Waker)>>,
}

impl Semaphore {
    pub fn new(permits: usize) -> Self {
        Self {
            permits: Cell::new(permits),
            waiters: std::cell::RefCell::new(VecDeque::new()),
        }
    }

    /// Acquire `n` permits, suspending until they are available.
    pub async fn acquire(&self, n: usize) -> SemaphorePermit<'_> {
        AcquireFuture { sem: self, n }.await
    }

    /// Try to acquire `n` permits without suspending.
    pub fn try_acquire(&self, n: usize) -> Option<SemaphorePermit<'_>> {
        if self.permits.get() >= n {
            self.permits.set(self.permits.get() - n);
            Some(SemaphorePermit { sem: self, n })
        } else {
            None
        }
    }

    fn release(&self, n: usize) {
        self.permits.set(self.permits.get() + n);
        // Wake waiting tasks in FIFO order if they can now proceed.
        let mut waiters = self.waiters.borrow_mut();
        while let Some((needed, _)) = waiters.front() {
            if self.permits.get() >= *needed {
                let (needed, waker) = waiters.pop_front().unwrap();
                self.permits.set(self.permits.get() - needed);
                drop(waiters);
                waker.wake();
                waiters = self.waiters.borrow_mut();
            } else {
                break;
            }
        }
    }

    pub fn available_permits(&self) -> usize {
        self.permits.get()
    }
}

struct AcquireFuture<'a> {
    sem: &'a Semaphore,
    n: usize,
}

impl<'a> Future for AcquireFuture<'a> {
    type Output = SemaphorePermit<'a>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<SemaphorePermit<'a>> {
        if self.sem.permits.get() >= self.n {
            self.sem.permits.set(self.sem.permits.get() - self.n);
            Poll::Ready(SemaphorePermit { sem: self.sem, n: self.n })
        } else {
            self.sem
                .waiters
                .borrow_mut()
                .push_back((self.n, cx.waker().clone()));
            Poll::Pending
        }
    }
}

/// RAII permit — releases permits on drop.
pub struct SemaphorePermit<'a> {
    sem: &'a Semaphore,
    n: usize,
}

impl<'a> Drop for SemaphorePermit<'a> {
    fn drop(&mut self) {
        self.sem.release(self.n);
    }
}
