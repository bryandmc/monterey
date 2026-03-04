//! Single-thread async mutex (no atomics, no kernel involvement).

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

/// Async mutex for protecting shared state across `.await` points.
///
/// `!Send` and `!Sync` — only usable on the core that created it.
/// Uses no atomics. The lock word is a simple `Cell<bool>`.
pub struct Mutex<T> {
    inner: UnsafeCell<T>,
    locked: Cell<bool>,
    waiters: RefCell<VecDeque<Waker>>,
}

impl<T> Mutex<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: UnsafeCell::new(value),
            locked: Cell::new(false),
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    /// Acquire the lock. Suspends if already held by another task.
    pub async fn lock(&self) -> MutexGuard<'_, T> {
        LockFuture { mutex: self }.await
    }

    /// Try to acquire without suspending.
    pub fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        if self.locked.get() {
            None
        } else {
            self.locked.set(true);
            Some(MutexGuard { mutex: self })
        }
    }

    fn unlock(&self) {
        self.locked.set(false);
        if let Some(w) = self.waiters.borrow_mut().pop_front() {
            w.wake();
        }
    }
}

// SAFETY: Mutex<T> is !Send and !Sync because it uses Cell/UnsafeCell.
// The raw pointer from UnsafeCell is only dereferenced while the lock is held.

struct LockFuture<'a, T> {
    mutex: &'a Mutex<T>,
}

impl<'a, T> Future for LockFuture<'a, T> {
    type Output = MutexGuard<'a, T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<MutexGuard<'a, T>> {
        if !self.mutex.locked.get() {
            self.mutex.locked.set(true);
            Poll::Ready(MutexGuard { mutex: self.mutex })
        } else {
            self.mutex
                .waiters
                .borrow_mut()
                .push_back(cx.waker().clone());
            Poll::Pending
        }
    }
}

/// RAII guard that releases the mutex on drop.
pub struct MutexGuard<'a, T> {
    mutex: &'a Mutex<T>,
}

impl<'a, T> Deref for MutexGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &T {
        // SAFETY: we hold the lock exclusively.
        unsafe { &*self.mutex.inner.get() }
    }
}

impl<'a, T> DerefMut for MutexGuard<'a, T> {
    fn deref_mut(&mut self) -> &mut T {
        // SAFETY: we hold the lock exclusively.
        unsafe { &mut *self.mutex.inner.get() }
    }
}

impl<'a, T> Drop for MutexGuard<'a, T> {
    fn drop(&mut self) {
        self.mutex.unlock();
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
    fn mutex_lock_unlock() {
        let m = Mutex::new(42);
        let mut lock_fut = m.lock();
        let result = poll_once(&mut lock_fut);
        match result {
            Poll::Ready(guard) => {
                assert_eq!(*guard, 42);
                drop(guard);
            }
            Poll::Pending => panic!("expected Ready"),
        };
    }

    #[test]
    fn mutex_try_lock_success() {
        let m = Mutex::new(10);
        let guard = m.try_lock().expect("should succeed");
        assert_eq!(*guard, 10);
    }

    #[test]
    fn mutex_try_lock_fail() {
        let m = Mutex::new(0);
        let _guard = m.try_lock().unwrap();
        assert!(m.try_lock().is_none());
    }

    #[test]
    fn mutex_guard_deref() {
        let m = Mutex::new(vec![1, 2, 3]);
        let mut guard = m.try_lock().unwrap();
        guard.push(4);
        assert_eq!(&*guard, &[1, 2, 3, 4]);
    }

    #[test]
    fn mutex_contention() {
        let m = Mutex::new(0);
        let guard = m.try_lock().unwrap();
        let mut lock2_fut = m.lock();
        assert!(matches!(poll_once(&mut lock2_fut), Poll::Pending));
        drop(guard);
        let result = poll_once(&mut lock2_fut);
        match result {
            Poll::Ready(g) => {
                assert_eq!(*g, 0);
                drop(g);
            }
            Poll::Pending => panic!("expected Ready after guard dropped"),
        };
    }
}
