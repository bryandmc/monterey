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
            self.mutex.waiters.borrow_mut().push_back(cx.waker().clone());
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
