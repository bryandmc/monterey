//! Kernel futex-backed condition variable.

use std::sync::atomic::{AtomicU32, Ordering};

use monterey_reactor::{CURRENT_REACTOR, CompletionSlot, OpType};
use monterey_reactor::submit::YieldOnCompletion;

use crate::futex_mutex::FutexMutexGuard;

/// Kernel futex-backed condition variable.
///
/// `Send + Sync`. Uses `IORING_OP_FUTEX_WAIT` / `FUTEX_WAKE` for suspension
/// without blocking the OS thread.
pub struct FutexCondvar {
    futex_word: AtomicU32,
}

impl FutexCondvar {
    pub const fn new() -> Self {
        Self { futex_word: AtomicU32::new(0) }
    }

    /// Wait on the condvar.
    ///
    /// Atomically releases `guard` and suspends via `IORING_OP_FUTEX_WAIT`
    /// until notified. Re-acquires the lock before returning.
    pub async fn wait<'a, T: Send>(&self, guard: FutexMutexGuard<'a, T>) -> FutexMutexGuard<'a, T> {
        let mutex = guard.mutex;
        // Snapshot the sequence counter before releasing the lock.
        let seq = self.futex_word.load(Ordering::SeqCst);

        drop(guard); // Release the lock so other tasks can signal us.

        // Submit IORING_OP_FUTEX_WAIT on the sequence counter.
        // The kernel will wake us when `notify_one` / `notify_all` increments
        // `futex_word` and calls FUTEX_WAKE. If the word already differs from
        // `seq` (signal came before we slept), the SQE completes immediately
        // with -EAGAIN — the re-lock below handles that correctly.
        let slot = CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().expect("FutexCondvar::wait: not on a monterey core");

            let ud = reactor.next_user_data(OpType::FutexWait);
            let slot = CompletionSlot::new();
            reactor.completion_map_insert(ud, slot.clone());

            let sqe = io_uring::opcode::FutexWait::new(
                self.futex_word.as_ptr() as *const u32,
                seq as u64,
                !0u64, // mask = FUTEX_BITSET_MATCH_ANY
                libc::FUTEX_PRIVATE_FLAG as u32,
            )
            .build()
            .user_data(ud);

            reactor.push_sqe(sqe);
            slot
        });

        // Yield until the kernel wakes us (or returns -EAGAIN).
        YieldOnCompletion::new(slot).await;

        // Re-acquire the lock.
        mutex.lock().await
    }

    /// Wake one waiting task.
    pub fn notify_one(&self) {
        self.futex_word.fetch_add(1, Ordering::SeqCst);
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                self.futex_word.as_ptr(),
                libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                1i32,
                0usize,
                0usize,
                0u32,
            );
        }
    }

    /// Wake all waiting tasks.
    pub fn notify_all(&self) {
        self.futex_word.fetch_add(1, Ordering::SeqCst);
        unsafe {
            libc::syscall(
                libc::SYS_futex,
                self.futex_word.as_ptr(),
                libc::FUTEX_WAKE | libc::FUTEX_PRIVATE_FLAG,
                i32::MAX,
                0usize,
                0usize,
                0u32,
            );
        }
    }
}

impl Default for FutexCondvar {
    fn default() -> Self {
        Self::new()
    }
}
