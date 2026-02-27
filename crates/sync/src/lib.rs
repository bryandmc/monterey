//! Async synchronization primitives for the monterey runtime.
//!
//! Two tiers:
//! - **Userspace primitives** (`Mutex`, `RwLock`, `Semaphore`, `Notify`, `Barrier`):
//!   `!Send`, no atomics, no kernel involvement.
//! - **Futex-backed primitives** (`FutexMutex`, `FutexCondvar`):
//!   `Send + Sync`, kernel-mediated via `IORING_OP_FUTEX_WAIT`/`IORING_OP_FUTEX_WAKE`.

use monterey_reactor::CURRENT_REACTOR;

pub mod mutex;
pub mod rwlock;
pub mod semaphore;
pub mod notify;
pub mod barrier;
pub mod futex_mutex;
pub mod futex_condvar;

pub use mutex::{Mutex, MutexGuard};
pub use rwlock::{RwLock, ReadGuard, WriteGuard};
pub use semaphore::{Semaphore, SemaphorePermit};
pub use notify::Notify;
pub use barrier::{Barrier, BarrierWaitResult};
pub use futex_mutex::{FutexMutex, FutexMutexGuard};
pub use futex_condvar::FutexCondvar;

/// Submit an `IORING_OP_FUTEX_WAKE` SQE as fire-and-forget (`user_data=0`).
///
/// Wakes at most `count` waiters on the futex at `addr`. The CQE is silently
/// discarded by the reactor (fire-and-forget sentinel). This is used by
/// `FutexMutex::unlock()` and `FutexCondvar::notify_one/all()`.
fn futex_wake_io_uring(addr: *const u32, count: u64) {
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("futex_wake: not on a monterey core");

        let sqe = io_uring::opcode::FutexWake::new(
            addr,
            count,
            !0u64, // mask = FUTEX_BITSET_MATCH_ANY
            libc::FUTEX_PRIVATE_FLAG as u32,
        )
        .build()
        .user_data(0); // fire-and-forget

        reactor.push_sqe(sqe);
    });
}
