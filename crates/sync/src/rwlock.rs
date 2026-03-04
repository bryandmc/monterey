//! Single-thread async RwLock (no atomics).

use std::cell::{Cell, RefCell, UnsafeCell};
use std::collections::VecDeque;
use std::future::Future;
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

#[derive(Clone, Copy, PartialEq, Eq)]
enum RwState {
    Unlocked,
    Reading(usize),
    Writing,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WaiterKind {
    Reader,
    Writer,
}

/// Async RwLock — multiple concurrent readers or one exclusive writer.
///
/// `!Send`, `!Sync`, no atomics.
pub struct RwLock<T> {
    inner: UnsafeCell<T>,
    state: Cell<RwState>,
    waiters: RefCell<VecDeque<(WaiterKind, Waker)>>,
}

impl<T> RwLock<T> {
    pub fn new(value: T) -> Self {
        Self {
            inner: UnsafeCell::new(value),
            state: Cell::new(RwState::Unlocked),
            waiters: RefCell::new(VecDeque::new()),
        }
    }

    /// Acquire a shared read lock.
    pub async fn read(&self) -> ReadGuard<'_, T> {
        ReadLockFuture { lock: self }.await
    }

    /// Acquire an exclusive write lock.
    pub async fn write(&self) -> WriteGuard<'_, T> {
        WriteLockFuture { lock: self }.await
    }

    fn release_read(&self) {
        match self.state.get() {
            RwState::Reading(1) => {
                self.state.set(RwState::Unlocked);
                self.wake_next();
            }
            RwState::Reading(n) => {
                self.state.set(RwState::Reading(n - 1));
            }
            _ => unreachable!("release_read called in wrong state"),
        }
    }

    fn release_write(&self) {
        self.state.set(RwState::Unlocked);
        self.wake_next();
    }

    fn wake_next(&self) {
        let mut waiters = self.waiters.borrow_mut();
        if let Some((kind, waker)) = waiters.pop_front() {
            drop(waiters); // release borrow before wake
            waker.wake();
            // If the first waiter is a reader, wake all consecutive readers too.
            if kind == WaiterKind::Reader {
                loop {
                    let mut waiters = self.waiters.borrow_mut();
                    match waiters.front() {
                        Some((WaiterKind::Reader, _)) => {
                            let (_, w) = waiters.pop_front().unwrap();
                            drop(waiters);
                            w.wake();
                        }
                        _ => break,
                    }
                }
            }
        }
    }
}

struct ReadLockFuture<'a, T> {
    lock: &'a RwLock<T>,
}

impl<'a, T> Future for ReadLockFuture<'a, T> {
    type Output = ReadGuard<'a, T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<ReadGuard<'a, T>> {
        match self.lock.state.get() {
            RwState::Writing => {
                self.lock
                    .waiters
                    .borrow_mut()
                    .push_back((WaiterKind::Reader, cx.waker().clone()));
                Poll::Pending
            }
            RwState::Unlocked => {
                self.lock.state.set(RwState::Reading(1));
                Poll::Ready(ReadGuard { lock: self.lock })
            }
            RwState::Reading(n) => {
                // Writers waiting? Queue behind them to prevent starvation.
                if self
                    .lock
                    .waiters
                    .borrow()
                    .iter()
                    .any(|(k, _)| *k == WaiterKind::Writer)
                {
                    self.lock
                        .waiters
                        .borrow_mut()
                        .push_back((WaiterKind::Reader, cx.waker().clone()));
                    Poll::Pending
                } else {
                    self.lock.state.set(RwState::Reading(n + 1));
                    Poll::Ready(ReadGuard { lock: self.lock })
                }
            }
        }
    }
}

struct WriteLockFuture<'a, T> {
    lock: &'a RwLock<T>,
}

impl<'a, T> Future for WriteLockFuture<'a, T> {
    type Output = WriteGuard<'a, T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<WriteGuard<'a, T>> {
        if self.lock.state.get() == RwState::Unlocked {
            self.lock.state.set(RwState::Writing);
            Poll::Ready(WriteGuard { lock: self.lock })
        } else {
            self.lock
                .waiters
                .borrow_mut()
                .push_back((WaiterKind::Writer, cx.waker().clone()));
            Poll::Pending
        }
    }
}

pub struct ReadGuard<'a, T> {
    lock: &'a RwLock<T>,
}

impl<'a, T> Deref for ReadGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &T {
        unsafe { &*self.lock.inner.get() }
    }
}

impl<'a, T> Drop for ReadGuard<'a, T> {
    fn drop(&mut self) {
        self.lock.release_read();
    }
}

pub struct WriteGuard<'a, T> {
    lock: &'a RwLock<T>,
}

impl<'a, T> Deref for WriteGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &T {
        unsafe { &*self.lock.inner.get() }
    }
}

impl<'a, T> DerefMut for WriteGuard<'a, T> {
    fn deref_mut(&mut self) -> &mut T {
        unsafe { &mut *self.lock.inner.get() }
    }
}

impl<'a, T> Drop for WriteGuard<'a, T> {
    fn drop(&mut self) {
        self.lock.release_write();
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
    fn rwlock_read() {
        let lock = RwLock::new(42);
        let mut read_fut = lock.read();
        let result = poll_once(&mut read_fut);
        match result {
            Poll::Ready(guard) => {
                assert_eq!(*guard, 42);
                drop(guard);
            }
            Poll::Pending => panic!("expected Ready"),
        };
    }

    #[test]
    fn rwlock_multiple_readers() {
        let lock = RwLock::new(10);
        let mut r1 = lock.read();
        let g1 = match poll_once(&mut r1) {
            Poll::Ready(g) => g,
            _ => panic!("expected Ready"),
        };
        let mut r2 = lock.read();
        let g2 = match poll_once(&mut r2) {
            Poll::Ready(g) => g,
            _ => panic!("expected Ready"),
        };
        assert_eq!(*g1, 10);
        assert_eq!(*g2, 10);
        drop(g2);
        drop(g1);
    }

    #[test]
    fn rwlock_write_exclusive() {
        let lock = RwLock::new(0);
        let mut w = lock.write();
        let wguard = match poll_once(&mut w) {
            Poll::Ready(g) => g,
            _ => panic!("expected Ready"),
        };
        // Read should block while write is held.
        let mut r = lock.read();
        assert!(matches!(poll_once(&mut r), Poll::Pending));
        drop(wguard);
    }

    #[test]
    fn rwlock_read_blocks_writer() {
        let lock = RwLock::new(0);
        let mut r = lock.read();
        let rguard = match poll_once(&mut r) {
            Poll::Ready(g) => g,
            _ => panic!("expected Ready"),
        };
        let mut w = lock.write();
        assert!(matches!(poll_once(&mut w), Poll::Pending));
        drop(rguard);
        let result = poll_once(&mut w);
        match result {
            Poll::Ready(mut guard) => {
                *guard = 99;
                drop(guard);
            }
            Poll::Pending => panic!("expected Ready after read released"),
        };
    }

    #[test]
    fn rwlock_guard_deref() {
        let lock = RwLock::new(vec![1, 2]);
        let mut w = lock.write();
        let mut guard = match poll_once(&mut w) {
            Poll::Ready(g) => g,
            _ => panic!("expected Ready"),
        };
        guard.push(3);
        assert_eq!(&*guard, &[1, 2, 3]);
        drop(guard);
    }
}
