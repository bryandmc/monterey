//! Async acquire-on-exhaustion wrapper for any BufferPool.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Waker;
use std::task::{Context, Poll};

use crate::fixed::FixedBufferPool;
use crate::pool::{try_acquire_buf, BufferPool, FixedBuf};

/// Ref-counted handle to the per-core `WaitingBufferPool<FixedBufferPool>`.
pub type SharedWaitingPool = Rc<RefCell<WaitingBufferPool<FixedBufferPool>>>;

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
}

impl WaitingBufferPool<FixedBufferPool> {
    /// Acquire a buffer, suspending if the pool is exhausted.
    /// The calling task is woken when another task releases a buffer.
    pub fn acquire_async(pool: SharedWaitingPool) -> AcquireFuture {
        AcquireFuture {
            pool,
            logged_block: false,
        }
    }

    /// Check whether a buffer index belongs to this pool's range.
    pub fn owns_index(&self, index: u16) -> bool {
        self.inner.borrow().owns_index(index)
    }

    /// Human-readable name of the underlying pool.
    pub fn name(&self) -> &'static str {
        self.inner.borrow().name()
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
pub struct AcquireFuture {
    pool: SharedWaitingPool,
    /// True after the first poll returns Pending (used to log only once per block).
    logged_block: bool,
}

impl Future for AcquireFuture {
    type Output = FixedBuf;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<FixedBuf> {
        let this = self.get_mut();
        if let Some(buf) = try_acquire_buf(&this.pool) {
            Poll::Ready(buf)
        } else {
            if !this.logged_block {
                this.logged_block = true;
                let pool = this.pool.borrow();
                let name = pool.name();
                tracing::warn!(
                    pool = name,
                    buf_size = pool.buf_size(),
                    capacity = pool.capacity(),
                    waiters = pool.waiters.len() + 1,
                    "buffer pool exhausted, task suspended"
                );
            }
            // Register waker so we are notified when a buffer is released.
            this.pool.borrow_mut().waiters.push_back(cx.waker().clone());
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixed::FixedBufferPool;
    use crate::HugePages;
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

    fn make_pool(count: usize) -> SharedWaitingPool {
        let inner =
            FixedBufferPool::new_shared_with_size(count, 4096, 4096, HugePages::Never, 0, "test");
        WaitingBufferPool::new(inner)
    }

    #[test]
    fn waiting_pool_acquire_immediate() {
        let pool = make_pool(2);
        let mut fut = WaitingBufferPool::acquire_async(pool);
        match poll_once(&mut fut) {
            Poll::Ready(buf) => assert_eq!(buf.capacity(), 4096),
            Poll::Pending => panic!("expected Ready"),
        }
    }

    #[test]
    fn waiting_pool_acquire_pending_then_ready() {
        let pool = make_pool(2);
        // Acquire both buffers.
        let b1 = try_acquire_buf(&pool).unwrap();
        let _b2 = try_acquire_buf(&pool).unwrap();
        // Pool exhausted — acquire_async should pend.
        let mut fut = WaitingBufferPool::acquire_async(pool.clone());
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        // Release one buffer.
        drop(b1);
        // Now it should succeed.
        assert!(matches!(poll_once(&mut fut), Poll::Ready(_)));
    }
}
