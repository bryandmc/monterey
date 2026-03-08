//! Shared I/O primitives built on io_uring fixed-buffer operations.
//!
//! These are low-level building blocks used by both the `fs` and `net` crates
//! to avoid duplicating SQE construction logic.

use std::io;

use crate::submit::{check_io_result, YieldOnCompletion};
use crate::{with_reactor_mut, FixedFd, OpType};

/// Write from a registered buffer using `IORING_OP_WRITE_FIXED`.
///
/// Works for both files (with a real offset) and sockets (offset ignored).
/// The kernel skips `copy_from_user` because the buffer pages are already
/// pinned via `IORING_REGISTER_BUFFERS`.
///
/// # Arguments
///
/// * `fd` — Fixed file descriptor (file or socket).
/// * `ptr` — Pointer to the data to write (within the registered buffer).
/// * `len` — Number of bytes to write.
/// * `buf_index` — Index of the registered buffer in the kernel table.
/// * `offset` — File offset to write at. For sockets, pass `0` (ignored by kernel).
pub async fn write_fixed(
    fd: FixedFd,
    ptr: *const u8,
    len: u32,
    buf_index: u16,
    offset: u64,
) -> io::Result<usize> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            ptr,
            len,
            buf_index,
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}
