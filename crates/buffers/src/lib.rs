//! Buffer management for the monterey runtime.
//!
//! Provides a tiered buffer system registered in a single `IORING_REGISTER_BUFFERS` call:
//! - **Provided ring** (`ProvidedBufRing`): kernel-selected buffers for network recv
//!   and multishot operations. Indexes `0..ring_count`.
//! - **Fixed pools** (`FixedBufferPool`): user-defined pools of pre-allocated,
//!   kernel-pinned buffers. Each pool has its own size and count. Pools occupy
//!   contiguous index ranges after the provided ring.

pub mod aligned;
pub mod fixed;
pub mod pool;
pub mod provided;
pub mod return_inbox;
pub mod waiting;

pub use aligned::{AlignedBuffer, MmapRegion};
pub use fixed::FixedBufferPool;
pub use pool::{
    try_acquire_buf, BufferPool, BufferRef, DetachedFixedBuf, FixedBuf, FixedBufSlice, OwnedBuf,
};
pub use provided::{DetachedBuf, ProvidedBufRef, ProvidedBufRing};
pub use return_inbox::ReturnInbox;
pub use waiting::{AcquireFuture, SharedWaitingPool, WaitingBufferPool};

/// Identifies a fixed buffer pool within the per-core tiered buffer system.
///
/// Pool IDs are position-based: the index of a [`FixedPoolTier`] in
/// [`BufferConfig::pools`] is its `PoolId`. `PoolId(0)` is the default pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PoolId(pub u8);

/// The default buffer pool (index 0 in [`BufferConfig::pools`]).
pub const DEFAULT_POOL: PoolId = PoolId(0);

/// Configuration for a single fixed buffer pool tier.
#[derive(Clone, Debug)]
pub struct FixedPoolTier {
    /// Human-readable name for this pool (used in log messages).
    pub name: &'static str,
    /// Number of buffers in this pool.
    pub count: usize,
    /// Size of each buffer in bytes.
    pub buf_size: usize,
}

/// Huge page policy for buffer memory allocations.
///
/// Large allocations (8+ MiB per core) can benefit from 2 MiB huge pages,
/// which reduce TLB pressure by ~512x compared to regular 4 KiB pages.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum HugePages {
    /// Do not use huge pages.
    Never,
    /// Try `MAP_HUGETLB`; fall back to regular mmap + `madvise(MADV_HUGEPAGE)`.
    #[default]
    Auto,
    /// Require `MAP_HUGETLB`. Fail if huge pages are unavailable.
    Require,
}

/// Configuration for the per-core tiered buffer system.
///
/// All tiers share a single `IORING_REGISTER_BUFFERS` registration:
/// - **Provided ring** (`ProvidedBufRing`): kernel-selected buffers for network recv.
///   Indexes `0..ring_count`.
/// - **Fixed pools** (`FixedBufferPool`): user-defined pools occupying contiguous
///   index ranges after the provided ring. Each pool's position in the `pools`
///   vec determines its [`PoolId`].
#[derive(Clone, Debug)]
pub struct BufferConfig {
    /// Fixed buffer pool tiers. Each entry becomes a separate [`FixedBufferPool`]
    /// with its own size and count. The position in this vec is the [`PoolId`].
    ///
    /// Default: two pools — `PoolId(0)` with 256 x 128 KiB buffers (large I/O)
    /// and `PoolId(1)` with 256 x 4 KiB buffers (small I/O).
    pub pools: Vec<FixedPoolTier>,
    /// Alignment for all fixed buffers. Must match device LBA size.
    /// Default: 4096 (covers both 512-byte and 4K LBA devices).
    pub alignment: usize,
    /// Number of provided ring buffers (must be a power of 2). Default: 256.
    pub ring_count: u16,
    /// Size of each provided ring buffer in bytes. Default: 4096.
    pub ring_buf_size: usize,
    /// Buffer group identifier used in SQEs. Default: 0.
    pub ring_group_id: u16,
    /// Huge page policy for buffer memory allocations. Default: `Auto`.
    pub huge_pages: HugePages,
    /// Enable incremental provided buffer consumption (`IOU_PBUF_RING_INC`).
    ///
    /// When true, the kernel tracks an offset within each provided buffer and
    /// reuses it across successive receives until it's fully consumed. Fewer,
    /// larger buffers are needed. The buffer is NOT recycled until the CQE
    /// clears the `BUF_MORE` flag. Default: `false`.
    ///
    /// **WARNING**: When `true`, the kernel may share a single incremental
    /// buffer across multiple concurrent multishot recv operations on different
    /// fds sharing the same `ring_group_id`. The per-buf_id offset tracking
    /// in `consume_inc()` is global (not per-stream), so task polling order
    /// can desynchronize offsets and cause cross-stream data corruption. Only
    /// enable when a single multishot recv uses the buffer group, or when each
    /// recv has its own `ring_group_id`.
    // TODO: fix by tracking offsets per-stream, allocating per-recv buf_groups,
    // or filing upstream if the kernel shouldn't share incremental buffers
    // across different multishot SQEs on different fds.
    pub incremental_ring: bool,
    /// Number of reserved slots for cross-core buffer cloning (`CLONE_BUFFERS`).
    ///
    /// These sparse slots sit at the end of the registered buffer table and
    /// serve as destinations when a remote core clones a buffer into this
    /// core's ring. Set to 0 to disable cross-core buffer cloning.
    ///
    /// The total registered buffer count (provided ring + fixed pools + clone
    /// slots) must not exceed 16384 (`UIO_MAXIOV`). If the configured value
    /// would exceed that limit, it is automatically clamped.
    ///
    /// Default: 4096.
    pub clone_slots: usize,
}

impl Default for BufferConfig {
    fn default() -> Self {
        Self {
            pools: vec![
                FixedPoolTier {
                    name: "large",
                    count: 256,
                    buf_size: 128 * 1024,
                },
                FixedPoolTier {
                    name: "small",
                    count: 256,
                    buf_size: 4096,
                },
            ],
            alignment: 4096,
            ring_count: 256,
            ring_buf_size: 4096,
            ring_group_id: 0,
            huge_pages: HugePages::Auto,
            incremental_ring: false,
            clone_slots: 4096,
        }
    }
}
