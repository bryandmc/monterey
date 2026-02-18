//! Kernel futex-backed async mutex.
//!
//! Uses `IORING_OP_FUTEX_WAIT` to sleep and `FUTEX_WAKE` to wake.
//! `Send + Sync` — can be used across cores (unlike the userspace `Mutex`).
//! For same-core-only use, prefer `Mutex` which is faster.

use std::cell::UnsafeCell;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicU32, Ordering};

use monterey_reactor::{CURRENT_REACTOR, CompletionSlot, OpType};
use monterey_reactor::submit::YieldOnCompletion;

/// Kernel futex-backed async mutex.
///
/// Lock word semantics:
/// - `0` = unlocked
/// - `1` = locked, no waiters
/// - `2` = locked, waiters present
pub struct FutexMutex<T> {
    futex_word: AtomicU32,
    inner: UnsafeCell<T>,
}

// SAFETY: FutexMutex<T> is Send + Sync because the futex word mediates all access.
unsafe impl<T: Send> Send for FutexMutex<T> {}
unsafe impl<T: Send> Sync for FutexMutex<T> {}

impl<T> FutexMutex<T> {
    pub const fn new(value: T) -> Self {
        Self {
            futex_word: AtomicU32::new(0),
            inner: UnsafeCell::new(value),
        }
    }

    /// Acquire the lock.
    ///
    /// Fast path: CAS `0 → 1` (uncontended, no kernel involvement).
    /// Slow path: set to `2` (waiters), submit `FUTEX_WAIT` SQE, await CQE.
    pub async fn lock(&self) -> FutexMutexGuard<'_, T> {
        // Fast path — try to acquire uncontended.
        if self
            .futex_word
            .compare_exchange(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
        {
            return FutexMutexGuard { mutex: self };
        }

        // Slow path — use the kernel futex via io_uring.
        self.lock_slow().await;
        FutexMutexGuard { mutex: self }
    }

    async fn lock_slow(&self) {
        loop {
            // Mark the mutex as having waiters.
            let old = self.futex_word.swap(2, Ordering::Acquire);
            if old == 0 {
                // Acquired: the swap atomically changed 0 → 2 (locked + waiters).
                return;
            }

            // Submit IORING_OP_FUTEX_WAIT and suspend until the futex word
            // changes away from 2. The kernel wakes us when `unlock()` calls
            // FUTEX_WAKE after setting the word to 0.
            futex_wait_io_uring(self.futex_word.as_ptr() as *const u32, 2).await;
            // Loop back and retry — another task may have re-locked first.
        }
    }

    fn unlock(&self) {
        // Swap to 0; if old value was 2 (waiters), wake one.
        let old = self.futex_word.swap(0, Ordering::Release);
        if old == 2 {
            // Wake one waiter via FUTEX_WAKE (cheap raw syscall; no io_uring
            // overhead needed for the wake path).
            unsafe {
                libc::syscall(
                    libc::SYS_futex,
                    self.futex_word.as_ptr(),
                    libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                    1i32, // wake one
                    0usize,
                    0usize,
                    0u32,
                );
            }
        }
    }
}

/// Submit an `IORING_OP_FUTEX_WAIT` SQE and yield until the CQE arrives.
///
/// Suspends the current task without blocking the OS thread. The kernel
/// wakes the SQE (via FUTEX_WAKE) when the futex word changes from `expected`.
/// A spurious wake-up (result = -EAGAIN) is normal — callers must re-check.
async fn futex_wait_io_uring(addr: *const u32, expected: u32) {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("futex_wait: not on a monterey core");

        let ud = reactor.next_user_data(OpType::FutexWait);
        let slot = CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::FutexWait::new(
            addr,
            expected as u64,
            !0u64, // mask = FUTEX_BITSET_MATCH_ANY (wake from any FUTEX_WAKE)
            libc::FUTEX_PRIVATE_FLAG as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    // Suspend until the kernel completes the FUTEX_WAIT.
    YieldOnCompletion::new(slot).await;
}

/// RAII guard for `FutexMutex`.
pub struct FutexMutexGuard<'a, T> {
    pub(crate) mutex: &'a FutexMutex<T>,
}

impl<'a, T> Deref for FutexMutexGuard<'a, T> {
    type Target = T;
    fn deref(&self) -> &T {
        unsafe { &*self.mutex.inner.get() }
    }
}

impl<'a, T> DerefMut for FutexMutexGuard<'a, T> {
    fn deref_mut(&mut self) -> &mut T {
        unsafe { &mut *self.mutex.inner.get() }
    }
}

impl<'a, T> Drop for FutexMutexGuard<'a, T> {
    fn drop(&mut self) {
        self.mutex.unlock();
    }
}
