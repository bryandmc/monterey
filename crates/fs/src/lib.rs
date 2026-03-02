//! Filesystem operations for the monterey runtime.
//!
//! All operations are submitted through io_uring. O_DIRECT reads/writes are
//! automatically routed to the IOPOLL ring (if configured) for lower latency.

pub mod chain;
pub mod file;
pub mod ops;
pub mod splice;

pub use monterey_reactor::FixedFd;
pub use monterey_buffers::{OwnedBuf, BufferRef, FixedBufSlice};
pub use monterey_reactor::acquire_buf_async;
pub use file::{open, read, read_buf, read_buf_n, read_into, read_direct, readv, readv_direct, write, write_buf, write_buf_n, write_direct, write_provided, writev, writev_direct, fsync, fdatasync, close, fallocate, ftruncate, fadvise, sync_file_range, OpenFlags};
pub use ops::{rename, rename_noreplace, mkdir, unlink, rmdir, statx, dirsync, StatxMask};
pub use chain::IoChain;
pub use splice::{pipe, splice, tee, SpliceFlags};
