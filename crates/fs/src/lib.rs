//! Filesystem operations for the monterey runtime.
//!
//! All operations are submitted through io_uring. O_DIRECT reads/writes are
//! automatically routed to the IOPOLL ring (if configured) for lower latency.

pub mod file;
pub mod ops;
pub mod splice;

pub use file::{open, read, read_buf, read_into, read_direct, readv, readv_direct, write, write_buf, write_direct, write_provided, writev, writev_direct, fsync, fdatasync, fallocate, ftruncate, fadvise, sync_file_range, OpenFlags};
pub use ops::{rename, rename_noreplace, mkdir, unlink, rmdir, statx, dirsync, StatxMask};
pub use splice::{pipe, splice, tee, SpliceFlags};
