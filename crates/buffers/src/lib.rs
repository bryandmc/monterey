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

pub use pool::{BufferPool, OwnedBuf, BufferRef, SharedBufferPool, FixedBufSlice, acquire_buf,
               CURRENT_BUF_POOL, current_buf_pool};
pub use fixed::FixedBufferPool;
pub use provided::{ProvidedBufRing, ProvidedBufRef, ProvidedRingConfig};
pub use waiting::WaitingBufferPool;
pub use aligned::AlignedBuffer;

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
