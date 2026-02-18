//! Async synchronization primitives for the monterey runtime.
//!
//! Two tiers:
//! - **Userspace primitives** (`Mutex`, `RwLock`, `Semaphore`, `Notify`):
//!   `!Send`, no atomics, no kernel involvement.
//! - **Futex-backed primitives** (`FutexMutex`, `FutexCondvar`):
//!   `Send + Sync`, kernel-mediated via `IORING_OP_FUTEX_WAIT`/`FUTEX_WAKE`.

pub mod mutex;
pub mod rwlock;
pub mod semaphore;
pub mod notify;
pub mod futex_mutex;
pub mod futex_condvar;

pub use mutex::{Mutex, MutexGuard};
pub use rwlock::{RwLock, ReadGuard, WriteGuard};
pub use semaphore::{Semaphore, SemaphorePermit};
pub use notify::Notify;
pub use futex_mutex::{FutexMutex, FutexMutexGuard};
pub use futex_condvar::FutexCondvar;
