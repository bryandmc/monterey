//! SQE builder helpers for all supported io_uring opcodes.

use std::os::unix::io::RawFd;
use io_uring::{opcode, squeue, types};

use crate::registered::FixedFd;

/// Helper to build a NOP SQE (useful for testing).
pub fn nop(user_data: u64) -> squeue::Entry {
    opcode::Nop::new().build().user_data(user_data)
}

/// Helper to build an `IORING_OP_ASYNC_CANCEL` SQE.
pub fn async_cancel(target_user_data: u64) -> squeue::Entry {
    opcode::AsyncCancel::new(target_user_data)
        .build()
        .user_data(0)
}

/// Helper to build an `IORING_OP_MSG_RING` SQE for cross-core messaging.
///
/// `msg_type` is encoded as the CQE `res` field on the target ring.
/// `payload` is encoded as the CQE `user_data` field on the target ring.
/// `cqe_flags` are passed via `user_flags` to the target CQE.
pub fn msg_ring(
    target_fd: RawFd,
    msg_type: i32,
    payload: u64,
    cqe_flags: u32,
) -> squeue::Entry {
    opcode::MsgRingData::new(types::Fd(target_fd), msg_type, payload, Some(cqe_flags))
        .build()
}

/// Helper to build a `IORING_OP_CLOSE` SQE for a fixed fd.
pub fn close_fixed(fixed: FixedFd) -> squeue::Entry {
    opcode::Close::new(types::Fixed(fixed.0))
        .build()
}

/// Helper to build a `IORING_OP_FSYNC` SQE.
pub fn fsync(fixed: FixedFd, datasync: bool) -> squeue::Entry {
    let flags = if datasync {
        types::FsyncFlags::DATASYNC
    } else {
        types::FsyncFlags::empty()
    };
    opcode::Fsync::new(types::Fixed(fixed.0))
        .flags(flags)
        .build()
}

/// Helper to build a `IORING_OP_READ` SQE (buffered read).
pub fn read(fixed: FixedFd, buf_ptr: *mut u8, len: u32, offset: u64) -> squeue::Entry {
    opcode::Read::new(types::Fixed(fixed.0), buf_ptr, len)
        .offset(offset)
        .build()
}

/// Helper to build a `IORING_OP_WRITE` SQE (buffered write).
pub fn write(fixed: FixedFd, buf_ptr: *const u8, len: u32, offset: u64) -> squeue::Entry {
    opcode::Write::new(types::Fixed(fixed.0), buf_ptr, len)
        .offset(offset)
        .build()
}

/// Helper to build a `IORING_OP_READV` SQE (scatter read).
pub fn readv(fixed: FixedFd, iovecs: *const libc::iovec, nr_vecs: u32, offset: u64) -> squeue::Entry {
    opcode::Readv::new(types::Fixed(fixed.0), iovecs, nr_vecs)
        .offset(offset)
        .build()
}

/// Helper to build a `IORING_OP_WRITEV` SQE (gather write).
pub fn writev(fixed: FixedFd, iovecs: *const libc::iovec, nr_vecs: u32, offset: u64) -> squeue::Entry {
    opcode::Writev::new(types::Fixed(fixed.0), iovecs, nr_vecs)
        .offset(offset)
        .build()
}

/// Helper to build an `IORING_OP_SOCKET` SQE.
pub fn socket(domain: i32, socket_type: i32, protocol: i32) -> squeue::Entry {
    opcode::Socket::new(domain, socket_type, protocol)
        .build()
}

/// Helper to build an `IORING_OP_CONNECT` SQE.
pub fn connect(
    fixed: FixedFd,
    addr: *const libc::sockaddr,
    addrlen: libc::socklen_t,
) -> squeue::Entry {
    opcode::Connect::new(types::Fixed(fixed.0), addr, addrlen)
        .build()
}

/// Helper to build an `IORING_OP_ACCEPT` SQE (multishot).
pub fn accept_multishot(
    fixed: FixedFd,
    _addr: *mut libc::sockaddr,
    _addrlen: *mut libc::socklen_t,
) -> squeue::Entry {
    opcode::AcceptMulti::new(types::Fixed(fixed.0))
        .build()
}

/// Helper to build an `IORING_OP_ACCEPT` SQE (single-shot).
pub fn accept(
    fixed: FixedFd,
    addr: *mut libc::sockaddr,
    addrlen: *mut libc::socklen_t,
) -> squeue::Entry {
    opcode::Accept::new(types::Fixed(fixed.0), addr, addrlen)
        .build()
}

/// Helper to build an `IORING_OP_SEND` SQE.
pub fn send(fixed: FixedFd, buf: *const u8, len: u32) -> squeue::Entry {
    opcode::Send::new(types::Fixed(fixed.0), buf, len)
        .build()
}

/// Helper to build an `IORING_OP_RECV` SQE (single-shot).
pub fn recv(fixed: FixedFd, buf: *mut u8, len: u32, buf_group: u16) -> squeue::Entry {
    opcode::Recv::new(types::Fixed(fixed.0), buf, len)
        .buf_group(buf_group)
        .build()
}

/// Helper to build an `IORING_OP_SHUTDOWN` SQE.
pub fn shutdown(fixed: FixedFd, how: i32) -> squeue::Entry {
    opcode::Shutdown::new(types::Fixed(fixed.0), how)
        .build()
}

/// Helper to build an `IORING_OP_RENAMEAT` SQE.
pub fn renameat(
    old_dirfd: i32,
    old_path: *const libc::c_char,
    new_dirfd: i32,
    new_path: *const libc::c_char,
    flags: u32,
) -> squeue::Entry {
    opcode::RenameAt::new(
        types::Fd(old_dirfd),
        old_path,
        types::Fd(new_dirfd),
        new_path,
    )
    .flags(flags)
    .build()
}

/// Helper to build an `IORING_OP_MKDIRAT` SQE.
pub fn mkdirat(dirfd: i32, path: *const libc::c_char, mode: u32) -> squeue::Entry {
    opcode::MkDirAt::new(types::Fd(dirfd), path)
        .mode(mode)
        .build()
}

/// Helper to build an `IORING_OP_UNLINKAT` SQE.
pub fn unlinkat(dirfd: i32, path: *const libc::c_char, flags: u32) -> squeue::Entry {
    opcode::UnlinkAt::new(types::Fd(dirfd), path)
        .flags(flags as i32)
        .build()
}

/// Helper to build an `IORING_OP_SPLICE` SQE.
pub fn splice(
    fd_in: FixedFd,
    off_in: i64,
    fd_out: FixedFd,
    off_out: i64,
    nbytes: u32,
    splice_flags: u32,
) -> squeue::Entry {
    opcode::Splice::new(
        types::Fixed(fd_in.0),
        off_in,
        types::Fixed(fd_out.0),
        off_out,
        nbytes,
    )
    .flags(splice_flags)
    .build()
}

/// Helper to build an `IORING_OP_TEE` SQE.
pub fn tee(
    fd_in: FixedFd,
    fd_out: FixedFd,
    nbytes: u32,
    splice_flags: u32,
) -> squeue::Entry {
    opcode::Tee::new(
        types::Fixed(fd_in.0),
        types::Fixed(fd_out.0),
        nbytes,
    )
    .flags(splice_flags)
    .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sqe_nop() {
        let entry = nop(0xDEAD);
        assert_eq!(entry.get_user_data(), 0xDEAD);
    }

    #[test]
    fn sqe_socket() {
        let entry = socket(libc::AF_INET, libc::SOCK_STREAM, 0);
        // Just verify it builds without panic — the opcode is correct if
        // io_uring crate builds it.
        assert_eq!(entry.get_user_data(), 0);
    }

    #[test]
    fn sqe_close_fixed() {
        let entry = close_fixed(FixedFd(5));
        assert_eq!(entry.get_user_data(), 0);
    }

    #[test]
    fn sqe_msg_ring() {
        let entry = msg_ring(3, 1, 0x1234, 0);
        // MsgRingData builds correctly.
        assert_eq!(entry.get_user_data(), 0);
    }
}
