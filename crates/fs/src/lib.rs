//! Filesystem operations for the monterey runtime.
//!
//! All operations are submitted through io_uring. O_DIRECT reads/writes are
//! automatically routed to the IOPOLL ring (if configured) for lower latency.

pub mod file;
pub mod ops;
pub mod splice;

pub use file::{open, read_direct, write_direct, read, fsync, fdatasync, OpenFlags};
pub use ops::{rename, mkdir, unlink, rmdir, statx, StatxMask};
pub use splice::{pipe, splice, tee, SpliceFlags};
