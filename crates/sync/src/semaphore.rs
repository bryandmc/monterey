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
                let (_needed, waker) = waiters.pop_front().unwrap();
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
            Poll::Ready(SemaphorePermit {
                sem: self.sem,
                n: self.n,
            })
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
    fn semaphore_acquire_release() {
        let sem = Semaphore::new(2);
        let permit = sem.try_acquire(1).unwrap();
        assert_eq!(sem.available_permits(), 1);
        drop(permit);
        assert_eq!(sem.available_permits(), 2);
    }

    #[test]
    fn semaphore_try_acquire() {
        let sem = Semaphore::new(3);
        // Must hold onto the permit to keep it acquired.
        let _permit = sem.try_acquire(3).unwrap();
        assert!(sem.try_acquire(1).is_none());
    }

    #[test]
    fn semaphore_exhaust() {
        let sem = Semaphore::new(2);
        let _p1 = sem.try_acquire(1).unwrap();
        let _p2 = sem.try_acquire(1).unwrap();
        assert_eq!(sem.available_permits(), 0);
        let mut fut = sem.acquire(1);
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }

    #[test]
    fn semaphore_available_permits() {
        let sem = Semaphore::new(5);
        assert_eq!(sem.available_permits(), 5);
        let p = sem.try_acquire(3).unwrap();
        assert_eq!(sem.available_permits(), 2);
        drop(p);
        assert_eq!(sem.available_permits(), 5);
    }

    #[test]
    fn semaphore_acquire_release_cycle() {
        let sem = Semaphore::new(1);
        // Task A acquires the permit.
        let permit = sem.try_acquire(1).unwrap();
        assert_eq!(sem.available_permits(), 0);
        // Task B tries to acquire — goes pending.
        let mut fut = sem.acquire(1);
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        // Task A releases → should wake Task B.
        drop(permit);
        // Task B re-polls — should now acquire successfully.
        let result = poll_once(&mut fut);
        match result {
            Poll::Ready(permit) => {
                assert_eq!(sem.available_permits(), 0);
                drop(permit);
                assert_eq!(sem.available_permits(), 1);
            }
            Poll::Pending => panic!("expected Ready, got Pending — deadlock!"),
        };
    }

    #[test]
    fn semaphore_try_acquire_multi() {
        let sem = Semaphore::new(3);
        let _p1 = sem.try_acquire(2).unwrap();
        assert_eq!(sem.available_permits(), 1);
        // Can't get 2 more.
        assert!(sem.try_acquire(2).is_none());
        // But can get 1.
        let _p2 = sem.try_acquire(1).unwrap();
        assert_eq!(sem.available_permits(), 0);
    }
}
