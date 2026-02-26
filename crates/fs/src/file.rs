//! File open, read, write, and sync operations.

use std::io;
use std::path::Path;

use monterey_buffers::{OwnedBuf, BufferRef, DetachedBuf, acquire_buf_async};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

/// Flags for opening a file.
#[derive(Clone, Copy, Debug, Default)]
pub struct OpenFlags {
    pub read: bool,
    pub write: bool,
    pub create: bool,
    pub truncate: bool,
    /// Bypass the page cache (O_DIRECT). I/O will be routed to the IOPOLL ring.
    pub direct: bool,
    pub append: bool,
}

impl OpenFlags {
    pub fn read_only() -> Self {
        Self { read: true, ..Default::default() }
    }

    pub fn read_write() -> Self {
        Self { read: true, write: true, ..Default::default() }
    }

    pub fn read_direct() -> Self {
        Self { read: true, direct: true, ..Default::default() }
    }

    pub fn read_write_direct() -> Self {
        Self { read: true, write: true, direct: true, ..Default::default() }
    }

    #[cfg(test)]
    pub(crate) fn to_libc_flags_pub(self) -> i32 {
        self.to_libc_flags()
    }

    fn to_libc_flags(self) -> i32 {
        let mut flags = 0;
        flags |= match (self.read, self.write) {
            (true, true) => libc::O_RDWR,
            (false, true) => libc::O_WRONLY,
            _ => libc::O_RDONLY,
        };
        if self.create { flags |= libc::O_CREAT; }
        if self.truncate { flags |= libc::O_TRUNC; }
        if self.direct { flags |= libc::O_DIRECT; }
        if self.append { flags |= libc::O_APPEND; }
        flags
    }
}

/// Open a file and register it as a fixed fd.
///
/// Files opened with `O_DIRECT` will have their I/O automatically routed
/// to the IOPOLL ring (if available).
///
/// **Non-O_DIRECT**: Uses direct fd installation — no process fd allocated,
/// no `register_files()` syscall needed.
///
/// **O_DIRECT**: Opens normally (process fd), registers on both main and
/// IOPOLL rings, then closes the process fd to free the slot.
pub async fn open(path: &Path, flags: OpenFlags) -> io::Result<FixedFd> {
    let path_cstr = std::ffi::CString::new(path.to_str().unwrap())?;
    let raw_flags = flags.to_libc_flags();

    if flags.direct {
        // O_DIRECT: needs both rings. Open normally, register on both,
        // then close the raw fd to free the process fd slot.
        open_direct_io(path_cstr, raw_flags).await
    } else {
        // Non-O_DIRECT: direct fd installation on main ring only.
        open_direct_fd(path_cstr, raw_flags).await
    }
}

/// Open with direct fd installation (non-O_DIRECT files).
///
/// The fd is installed directly into the main ring's fixed file table
/// by the kernel — no process fd, no `register_files()` syscall.
async fn open_direct_fd(
    path_cstr: std::ffi::CString,
    raw_flags: i32,
) -> io::Result<FixedFd> {
    let (fixed, slot_id) = CURRENT_REACTOR.with(|r| -> io::Result<_> {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let (fixed, dest) = reactor.alloc_fixed_slot()?;
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::OpenAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            path_cstr.as_ptr(),
        )
        .flags(raw_flags)
        .mode(0o644)
        .file_index(Some(dest))
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        Ok((fixed, slot_id))
    })?;

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    if let Err(e) = check_io_result(result) {
        // Open failed — release the pre-allocated slot.
        CURRENT_REACTOR.with(|r| {
            r.borrow_mut().as_mut().unwrap().deregister_fixed_fd(fixed);
        });
        return Err(e);
    }

    Ok(fixed)
}

/// Open with normal fd + register on both rings (O_DIRECT files).
///
/// O_DIRECT reads/writes route to the IOPOLL ring, which has its own
/// fixed file table. Direct fd installation only installs on the ring
/// that submitted the SQE, so we fall back to the register approach
/// for both rings. The raw fd is closed afterward to free the process
/// fd slot.
async fn open_direct_io(
    path_cstr: std::ffi::CString,
    raw_flags: i32,
) -> io::Result<FixedFd> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::OpenAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            path_cstr.as_ptr(),
        )
        .flags(raw_flags)
        .mode(0o644)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    let raw_fd = check_io_result(result)?;

    let fixed = CURRENT_REACTOR.with(|r| -> io::Result<_> {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let fixed = reactor.register_files_all(&[raw_fd])?[0];

        // Close the raw fd to free the process fd slot.
        // The fixed file table entries keep the kernel file alive.
        let sqe = io_uring::opcode::Close::new(io_uring::types::Fd(raw_fd))
            .build()
            .user_data(0);
        reactor.push_sqe(sqe);

        Ok(fixed)
    })?;

    Ok(fixed)
}

/// O_DIRECT read (bypasses page cache).
///
/// Automatically submitted to the IOPOLL ring if available, falling back
/// to the main ring if IOPOLL is disabled.
pub async fn read_direct(
    fd: FixedFd,
    offset: u64,
    buf: OwnedBuf,
) -> io::Result<BufferRef> {
    let (_user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("read_direct: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::ReadFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr(),
            buf.capacity() as u32,
            buf.index(),
        )
        .offset(offset)
        .build()
        .user_data(ud);

        // Route to IOPOLL ring if available.
        if reactor.has_iopoll() {
            reactor.push_sqe_iopoll(sqe);
        } else {
            reactor.push_sqe(sqe);
        }

        (ud, slot_id)
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    let bytes_read = check_io_result(result)? as usize;
    Ok(buf.into_ref(bytes_read))
}

/// O_DIRECT write (bypasses page cache).
pub async fn write_direct(
    fd: FixedFd,
    offset: u64,
    buf: &OwnedBuf,
) -> io::Result<usize> {
    let (_user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("write_direct: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr() as *const u8,
            buf.capacity() as u32,
            buf.index(),
        )
        .offset(offset)
        .build()
        .user_data(ud);

        if reactor.has_iopoll() {
            reactor.push_sqe_iopoll(sqe);
        } else {
            reactor.push_sqe(sqe);
        }

        (ud, slot_id)
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Buffered write from a user slice (main ring).
///
/// Writes `data.len()` bytes from the provided slice to the file at the
/// given offset using `IORING_OP_WRITE`. The kernel reads directly from
/// the user's memory — no buffer pool allocation needed.
///
/// For writes using pre-registered (kernel-pinned) buffers, use
/// [`write_buf`] instead.
pub async fn write(
    fd: FixedFd,
    offset: u64,
    data: &[u8],
) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::write: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Write::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr(),
            data.len() as u32,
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

/// Buffered read into a user-provided slice (main ring).
///
/// Reads up to `buf.len()` bytes from the file at the given offset into
/// the provided mutable slice using `IORING_OP_READ`. The kernel writes
/// directly into the caller's memory — no buffer pool allocation needed.
///
/// Returns the number of bytes actually read.
///
/// For reads using pre-registered (kernel-pinned) buffers, use
/// [`read`] or [`read_buf`] instead.
pub async fn read_into(
    fd: FixedFd,
    offset: u64,
    buf: &mut [u8],
) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::read_into: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Read::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_mut_ptr(),
            buf.len() as u32,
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

/// Buffered write from a pre-registered buffer (main ring).
///
/// Writes `buf.capacity()` bytes from the registered `OwnedBuf` to the
/// file at the given offset. Uses `IORING_OP_WRITE_FIXED` so the kernel
/// skips `copy_from_user` (pages are already pinned). Always uses the
/// main ring (suitable for page-cache-backed writes).
pub async fn write_buf(
    fd: FixedFd,
    offset: u64,
    buf: &OwnedBuf,
) -> io::Result<usize> {
    let (_user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::write_buf: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr() as *const u8,
            buf.capacity() as u32,
            buf.index(),
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Buffered read with automatic buffer acquisition (main ring).
///
/// Acquires a registered buffer from the pool (suspending if exhausted),
/// reads up to the buffer's capacity from the file at the given offset,
/// and returns a `BufferRef` with the valid bytes.
///
/// For callers that manage their own buffers, use [`read_buf`] instead.
pub async fn read(
    fd: FixedFd,
    offset: u64,
) -> io::Result<BufferRef> {
    let buf = acquire_buf_async().await;
    read_buf(fd, offset, buf).await
}

/// Buffered read using a caller-provided pre-registered buffer.
///
/// Reads up to `buf.capacity()` bytes from the file at the given offset
/// into the provided `OwnedBuf`. Uses `IORING_OP_READ_FIXED` with the
/// kernel-registered buffer for optimal throughput. The buffer is
/// submitted on the main ring (suitable for page-cache-backed reads).
///
/// Returns a `BufferRef` with the valid bytes read.
pub async fn read_buf(
    fd: FixedFd,
    offset: u64,
    buf: OwnedBuf,
) -> io::Result<BufferRef> {
    let (_user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::read: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::ReadFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr(),
            buf.capacity() as u32,
            buf.index(),
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    let bytes_read = check_io_result(result)? as usize;
    Ok(buf.into_ref(bytes_read))
}

/// Buffered scatter read into multiple buffers (main ring).
pub async fn readv(fd: FixedFd, offset: u64, iovecs: &[libc::iovec]) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::readv: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Readv::new(
            io_uring::types::Fixed(fd.index()),
            iovecs.as_ptr(),
            iovecs.len() as u32,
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

/// O_DIRECT scatter read (IOPOLL ring if available).
pub async fn readv_direct(fd: FixedFd, offset: u64, iovecs: &[libc::iovec]) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::readv_direct: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Readv::new(
            io_uring::types::Fixed(fd.index()),
            iovecs.as_ptr(),
            iovecs.len() as u32,
        )
        .offset(offset)
        .build()
        .user_data(ud);

        if reactor.has_iopoll() {
            reactor.push_sqe_iopoll(sqe);
        } else {
            reactor.push_sqe(sqe);
        }

        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Buffered gather write from multiple buffers (main ring).
pub async fn writev(fd: FixedFd, offset: u64, iovecs: &[libc::iovec]) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::writev: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Writev::new(
            io_uring::types::Fixed(fd.index()),
            iovecs.as_ptr(),
            iovecs.len() as u32,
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

/// O_DIRECT gather write (IOPOLL ring if available).
pub async fn writev_direct(fd: FixedFd, offset: u64, iovecs: &[libc::iovec]) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::writev_direct: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Writev::new(
            io_uring::types::Fixed(fd.index()),
            iovecs.as_ptr(),
            iovecs.len() as u32,
        )
        .offset(offset)
        .build()
        .user_data(ud);

        if reactor.has_iopoll() {
            reactor.push_sqe_iopoll(sqe);
        } else {
            reactor.push_sqe(sqe);
        }

        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Zero-copy write from a provided-ring buffer.
///
/// Writes the contents of a [`DetachedBuf`] (obtained via
/// [`ProvidedBufRef::detach()`]) to the file using `IORING_OP_WRITE_FIXED`.
/// The buffer's `fixed_index()` maps directly to its position in the combined
/// `IORING_REGISTER_BUFFERS` table, enabling zero-copy recv→write.
///
/// The `DetachedBuf` is recycled back to the provided ring when dropped
/// (after the write completes).
///
/// Submitted on the main ring (suitable for page-cache-backed writes).
pub async fn write_provided(
    fd: FixedFd,
    offset: u64,
    buf: DetachedBuf,
) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("write_provided: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr(),
            buf.len() as u32,
            buf.fixed_index(),
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    let written = check_io_result(result)? as usize;
    // buf drops here → DetachedBuf::drop → buffer recycled to provided ring
    drop(buf);
    Ok(written)
}

/// fsync via io_uring.
pub async fn fsync(fd: FixedFd) -> io::Result<()> {
    let slot_id = submit_fsync(fd, false)?;
    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// fdatasync via io_uring.
pub async fn fdatasync(fd: FixedFd) -> io::Result<()> {
    let slot_id = submit_fsync(fd, true)?;
    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

fn submit_fsync(
    fd: FixedFd,
    datasync: bool,
) -> io::Result<monterey_reactor::SlotId> {
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fsync: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let flags = if datasync {
            io_uring::types::FsyncFlags::DATASYNC
        } else {
            io_uring::types::FsyncFlags::empty()
        };

        let sqe = io_uring::opcode::Fsync::new(io_uring::types::Fixed(fd.index()))
            .flags(flags)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        Ok(slot_id)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_flags_read_only() {
        let flags = OpenFlags::read_only();
        assert!(flags.read);
        assert!(!flags.write);
        assert!(!flags.create);
        assert!(!flags.direct);
    }

    #[test]
    fn open_flags_read_write() {
        let flags = OpenFlags::read_write();
        assert!(flags.read);
        assert!(flags.write);
    }

    #[test]
    fn open_flags_direct() {
        let flags = OpenFlags::read_direct();
        assert!(flags.read);
        assert!(flags.direct);
        assert!(!flags.write);
    }

    #[test]
    fn open_flags_default() {
        let flags = OpenFlags::default();
        assert!(!flags.read);
        assert!(!flags.write);
        assert!(!flags.create);
        assert!(!flags.truncate);
        assert!(!flags.direct);
        assert!(!flags.append);
    }

    #[test]
    fn open_flags_to_libc() {
        let flags = OpenFlags::read_only();
        let libc_flags = flags.to_libc_flags_pub();
        assert_eq!(libc_flags & libc::O_RDONLY, libc::O_RDONLY);

        let flags = OpenFlags::read_write();
        let libc_flags = flags.to_libc_flags_pub();
        assert_ne!(libc_flags & libc::O_RDWR, 0);

        let flags = OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            direct: true,
            append: true,
        };
        let libc_flags = flags.to_libc_flags_pub();
        assert_ne!(libc_flags & libc::O_CREAT, 0);
        assert_ne!(libc_flags & libc::O_TRUNC, 0);
        assert_ne!(libc_flags & libc::O_DIRECT, 0);
        assert_ne!(libc_flags & libc::O_APPEND, 0);
    }
}
