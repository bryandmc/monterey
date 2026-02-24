//! Buffer management for the monterey runtime.
//!
//! Provides two buffer tiers registered in a single `IORING_REGISTER_BUFFERS` call:
//! - **Small tier** (`ProvidedBufRing`): kernel-selected buffers for network recv
//!   and multishot operations. Indexes `0..ring_count`.
//! - **Large tier** (`FixedBufferPool`): pre-allocated, kernel-pinned buffers
//!   for NVMe passthrough and O_DIRECT I/O. Indexes `ring_count..total`.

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
pub use provided::{ProvidedBufRing, ProvidedBufRef, DetachedBuf};
pub use waiting::{WaitingBufferPool, SharedWaitingPool, CURRENT_WAITING_POOL,
                   current_waiting_pool, acquire_buf_async, AcquireFuture};
pub use aligned::{AlignedBuffer, MmapRegion};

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

/// Huge page policy for buffer memory allocations.
///
/// Large allocations (8+ MiB per core) can benefit from 2 MiB huge pages,
/// which reduce TLB pressure by ~512x compared to regular 4 KiB pages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HugePages {
    /// Do not use huge pages. Default behavior unchanged.
    #[default]
    Never,
    /// Try `MAP_HUGETLB`; fall back to regular mmap + `madvise(MADV_HUGEPAGE)`.
    Auto,
    /// Require `MAP_HUGETLB`. Fail if huge pages are unavailable.
    Require,
}

/// Configuration for the per-core tiered buffer system.
///
/// Two tiers share a single `IORING_REGISTER_BUFFERS` registration:
/// - **Large tier** (fixed pool): indexes `ring_count..ring_count+fixed_count`
/// - **Small tier** (provided ring): indexes `0..ring_count`
#[derive(Clone, Debug)]
pub struct BufferConfig {
    /// Number of large fixed buffers per core. Default: 64.
    pub fixed_count: usize,
    /// Size of each large fixed buffer in bytes. Should be aligned to LBA size.
    /// Cannot exceed MDTS. Default: 128 KiB.
    pub fixed_buf_size: usize,
    /// Alignment for fixed buffers. Must match device LBA size.
    /// Default: 4096 (covers both 512-byte and 4K LBA devices).
    pub alignment: usize,
    /// Number of provided ring buffers (must be a power of 2). Default: 256.
    pub ring_count: u16,
    /// Size of each provided ring buffer in bytes. Default: 4096.
    pub ring_buf_size: usize,
    /// Buffer group identifier used in SQEs. Default: 0.
    pub ring_group_id: u16,
    /// Huge page policy for buffer memory allocations. Default: `Never`.
    pub huge_pages: HugePages,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            fixed_count: 64,
            fixed_buf_size: 128 * 1024,
            alignment: 4096,
            ring_count: 256,
            ring_buf_size: 4096,
            ring_group_id: 0,
            huge_pages: HugePages::Never,
        }
    }
}
