//! Async acquire-on-exhaustion wrapper for any BufferPool.

use std::collections::VecDeque;
use std::rc::Rc;
use std::cell::RefCell;
use std::task::Waker;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::fixed::FixedBufferPool;
use crate::pool::{BufferPool, OwnedBuf, SharedBufferPool, acquire_buf};

/// Ref-counted handle to the per-core `WaitingBufferPool<FixedBufferPool>`.
pub type SharedWaitingPool = Rc<RefCell<WaitingBufferPool<FixedBufferPool>>>;

thread_local! {
    /// The current core's buffer pool (single source of truth).
    /// Set by `core_main` after initializing the pool.
    /// `current_buf_pool()` coerces from this to `SharedBufferPool`.
    pub static CURRENT_WAITING_POOL: RefCell<Option<SharedWaitingPool>> = const { RefCell::new(None) };
}

/// Get the current core's `SharedWaitingPool`.
///
/// # Panics
/// Panics if called outside a monterey core thread.
pub fn current_waiting_pool() -> SharedWaitingPool {
    CURRENT_WAITING_POOL.with(|p| {
        p.borrow()
            .clone()
            .expect("current_waiting_pool: not on a monterey core thread")
    })
}

/// Acquire a buffer from the current core's waiting pool, suspending if
/// the pool is exhausted until another task releases a buffer.
pub fn acquire_buf_async() -> AcquireFuture<FixedBufferPool> {
    let pool = current_waiting_pool();
    WaitingBufferPool::acquire_async(pool)
}

/// Wraps any `BufferPool` and adds an async wait queue.
/// When the pool is exhausted, `acquire_async()` suspends the calling task
/// until another task releases a buffer.
pub struct WaitingBufferPool<P: BufferPool> {
    inner: Rc<RefCell<P>>,
    waiters: VecDeque<Waker>,
}

impl<P: BufferPool + 'static> WaitingBufferPool<P> {
    pub fn new(inner: Rc<RefCell<P>>) -> Rc<RefCell<Self>> {
        Rc::new(RefCell::new(Self {
            inner,
            waiters: VecDeque::new(),
        }))
    }

    /// Acquire a buffer, suspending if the pool is exhausted.
    /// The calling task is woken when another task releases a buffer.
    pub fn acquire_async(pool: Rc<RefCell<Self>>) -> AcquireFuture<P> {
        AcquireFuture { pool }
    }
}

impl<P: BufferPool + 'static> BufferPool for WaitingBufferPool<P> {
    fn try_acquire_raw(&mut self) -> Option<(u16, *mut u8, usize)> {
        self.inner.borrow_mut().try_acquire_raw()
    }

    fn release(&mut self, index: u16) {
        self.inner.borrow_mut().release(index);
        // Wake one waiter now that a buffer is available.
        if let Some(w) = self.waiters.pop_front() {
            w.wake();
        }
    }

    fn buf_size(&self) -> usize {
        self.inner.borrow().buf_size()
    }

    fn available(&self) -> usize {
        self.inner.borrow().available()
    }

    fn capacity(&self) -> usize {
        self.inner.borrow().capacity()
    }

    fn as_iovecs(&self) -> Vec<libc::iovec> {
        self.inner.borrow().as_iovecs()
    }
}

/// Future returned by [`WaitingBufferPool::acquire_async`].
pub struct AcquireFuture<P: BufferPool + 'static> {
    pool: Rc<RefCell<WaitingBufferPool<P>>>,
}

impl<P: BufferPool + 'static> Future for AcquireFuture<P> {
    type Output = OwnedBuf;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<OwnedBuf> {
        let shared: SharedBufferPool = self.pool.clone();
        if let Some(buf) = acquire_buf(&shared) {
            Poll::Ready(buf)
        } else {
            // Register waker so we are notified when a buffer is released.
            self.pool
                .borrow_mut()
                .waiters
                .push_back(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::FixedBufferPool;
    use crate::BufferConfig;
    use std::task::{RawWaker, RawWakerVTable};

    fn noop_waker() -> std::task::Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { std::task::Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_once<F: Future + Unpin>(f: &mut F) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        Pin::new(f).poll(&mut cx)
    }

    fn small_config() -> BufferConfig {
        BufferConfig {
            fixed_count: 2,
            fixed_buf_size: 4096,
            alignment: 4096,
            ..BufferConfig::default()
        }
    }

    #[test]
    fn waiting_pool_acquire_immediate() {
        let inner = FixedBufferPool::new_shared(&small_config(), 0);
        let pool = WaitingBufferPool::new(inner);
        let mut fut = WaitingBufferPool::acquire_async(pool);
        match poll_once(&mut fut) {
            Poll::Ready(buf) => assert_eq!(buf.capacity(), 4096),
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test]
    fn waiting_pool_acquire_pending_then_ready() {
        let inner = FixedBufferPool::new_shared(&small_config(), 0);
        let pool = WaitingBufferPool::new(inner);
        // Acquire both buffers.
        let shared: SharedBufferPool = pool.clone();
        let b1 = acquire_buf(&shared).unwrap();
        let _b2 = acquire_buf(&shared).unwrap();
        // Pool exhausted — acquire_async should pend.
        let mut fut = WaitingBufferPool::acquire_async(pool.clone());
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        // Release one buffer.
        drop(b1);
        // Now it should succeed.
        assert!(matches!(poll_once(&mut fut), Poll::Ready(_)));
    }
}
