//! Async acquire-on-exhaustion wrapper for any BufferPool.

use std::collections::VecDeque;
use std::rc::Rc;
use std::cell::RefCell;
use std::task::Waker;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::pool::{BufferPool, OwnedBuf, SharedBufferPool, acquire_buf};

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
