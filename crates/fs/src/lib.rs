//! Filesystem operations for the monterey runtime.
//!
//! All operations are submitted through io_uring. O_DIRECT reads/writes are
//! automatically routed to the IOPOLL ring (if configured) for lower latency.

pub mod chain;
pub mod file;
pub mod ops;
pub mod splice;

pub use chain::IoChain;
pub use file::{
    close, fadvise, fallocate, fdatasync, fsync, ftruncate, open, read, read_buf, read_buf_n,
    read_direct, read_into, readv, readv_direct, sync_file_range, write, write_buf, write_buf_n,
    write_direct, write_provided, writev, writev_direct, OpenFlags,
};
pub use monterey_buffers::{BufferRef, FixedBuf, FixedBufSlice, OwnedBuf};
pub use monterey_reactor::acquire_buf_async;
pub use monterey_reactor::FixedFd;
pub use ops::{dirsync, mkdir, rename, rename_noreplace, rmdir, statx, unlink, StatxMask};
pub use splice::{pipe, splice, tee, SpliceFlags};
