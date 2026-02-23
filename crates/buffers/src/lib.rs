//! Buffer management for the monterey runtime.
//!
//! Provides two buffer systems:
//! - **Fixed registered buffers** (`FixedBufferPool`): pre-allocated, kernel-pinned
//!   buffers used for NVMe passthrough and O_DIRECT I/O.
//! - **Provided buffer rings** (`ProvidedBufRing`): kernel-selected buffers for
//!   network recv and multishot operations.

pub mod aligned;
pub mod fixed;
pub mod pool;
pub mod provided;
pub mod waiting;

use std::cell::RefCell;
use std::rc::Rc;

pub use pool::{BufferPool, OwnedBuf, BufferRef, SharedBufferPool, FixedBufSlice, acquire_buf,
               current_buf_pool};
pub use fixed::FixedBufferPool;
pub use provided::{ProvidedBufRing, ProvidedBufRef, ProvidedRingConfig};
pub use waiting::{WaitingBufferPool, SharedWaitingPool, CURRENT_WAITING_POOL,
                   current_waiting_pool, acquire_buf_async, AcquireFuture};
pub use aligned::AlignedBuffer;

thread_local! {
    /// The current core's provided buffer ring.
    /// Set by `core_main` after initializing and registering the ring.
    pub static CURRENT_PROVIDED_RING: RefCell<Option<Rc<ProvidedBufRing>>> = RefCell::new(None);
}

/// Get the current core's provided buffer ring.
///
/// # Panics
/// Panics if called outside a monterey core thread.
pub fn current_provided_ring() -> Rc<ProvidedBufRing> {
    CURRENT_PROVIDED_RING.with(|r| {
        r.borrow()
            .clone()
            .expect("current_provided_ring: not on a monterey core thread")
    })
}

/// Configuration for the per-core buffer system.
#[derive(Clone, Debug)]
pub struct BufferConfig {
    /// Number of fixed buffers per core. Default: 256.
    pub fixed_count: usize,
    /// Size of each fixed buffer in bytes. Should be aligned to LBA size.
    /// Cannot exceed MDTS. Default: 128 KiB.
    pub fixed_buf_size: usize,
    /// Alignment for fixed buffers. Must match device LBA size.
    /// Default: 4096 (covers both 512-byte and 4K LBA devices).
    pub alignment: usize,
    /// Provided buffer ring configuration.
    pub provided_ring: ProvidedRingConfig,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            fixed_count: 256,
            fixed_buf_size: 128 * 1024,
            alignment: 4096,
            provided_ring: ProvidedRingConfig {
                entries: 256,
                buf_size: 4096,
                group_id: 0,
            },
        }
    }
}
