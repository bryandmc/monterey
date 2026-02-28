//! File open, read, write, and sync operations.

use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

use monterey_buffers::{OwnedBuf, BufferRef, DetachedBuf, acquire_buf_async};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

/// Stack-allocated NUL-terminated path buffer.
///
/// Avoids heap-allocating a `CString` for every fs operation. Paths up to
/// 4095 bytes (PATH_MAX - 1) are stored inline on the stack. Paths that
/// are exactly PATH_MAX or longer, or contain interior NUL bytes, return
/// an error.
pub(crate) struct CPath {
    buf: [u8; libc::PATH_MAX as usize],
}

impl CPath {
    pub(crate) fn new(path: &Path) -> io::Result<Self> {
        let bytes = path.as_os_str().as_bytes();
        let needed = bytes.len() + 1; // +1 for NUL
        if needed > libc::PATH_MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path exceeds PATH_MAX",
            ));
        }
        if bytes.contains(&0) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "path contains interior NUL byte",
            ));
        }
        let mut buf = [0u8; libc::PATH_MAX as usize];
        buf[..bytes.len()].copy_from_slice(bytes);
        // buf[bytes.len()] is already 0 from zero-initialization
        Ok(Self { buf })
    }

    pub(crate) fn as_ptr(&self) -> *const libc::c_char {
        self.buf.as_ptr() as *const libc::c_char
    }
}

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
    /// Synchronous I/O — writes block until data AND metadata are on disk.
    pub sync: bool,
    /// Data-synchronous I/O — writes block until data is on disk (metadata may lag).
    pub dsync: bool,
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
        if self.sync { flags |= libc::O_SYNC; }
        if self.dsync { flags |= libc::O_DSYNC; }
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
    let cpath = CPath::new(path)?;
    let raw_flags = flags.to_libc_flags();

    if flags.direct {
        // O_DIRECT: needs both rings. Open normally, register on both,
        // then close the raw fd to free the process fd slot.
        open_direct_io(&cpath, raw_flags).await
    } else {
        // Non-O_DIRECT: direct fd installation on main ring only.
        open_direct_fd(&cpath, raw_flags).await
    }
}

/// Open with direct fd installation (non-O_DIRECT files).
///
/// The fd is installed directly into the main ring's fixed file table
/// by the kernel — no process fd, no `register_files()` syscall.
async fn open_direct_fd(
    cpath: &CPath,
    raw_flags: i32,
) -> io::Result<FixedFd> {
    let (fixed, slot_id) = CURRENT_REACTOR.with(|r| -> io::Result<_> {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let (fixed, dest) = reactor.alloc_fixed_slot()?;
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::OpenAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            cpath.as_ptr(),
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
    cpath: &CPath,
    raw_flags: i32,
) -> io::Result<FixedFd> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::OpenAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            cpath.as_ptr(),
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
/// Submitted to the IOPOLL ring if available, falling back to the main ring.
pub async fn read_direct(
    fd: FixedFd,
    offset: u64,
    buf: OwnedBuf,
) -> io::Result<BufferRef> {
    let slot_id = CURRENT_REACTOR.with(|r| {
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

        reactor.push_sqe_iopoll(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    let bytes_read = check_io_result(result)? as usize;
    Ok(buf.into_ref(bytes_read))
}

/// O_DIRECT write (bypasses page cache).
///
/// Submitted to the IOPOLL ring if available, falling back to the main ring.
pub async fn write_direct(
    fd: FixedFd,
    offset: u64,
    buf: &OwnedBuf,
) -> io::Result<usize> {
    let slot_id = CURRENT_REACTOR.with(|r| {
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

        reactor.push_sqe_iopoll(sqe);
        slot_id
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

/// Write `len` bytes from a pre-registered buffer using WRITE_FIXED.
///
/// Unlike [`write_buf`] which writes the full buffer capacity, this writes
/// only the first `len` bytes. Useful when the registered buffer (e.g. 128 KiB)
/// is larger than the data being written (e.g. a 4 KiB page).
///
/// # Panics
/// Panics if `len > buf.capacity()`.
pub async fn write_buf_n(
    fd: FixedFd,
    offset: u64,
    buf: &OwnedBuf,
    len: u32,
) -> io::Result<usize> {
    assert!(len as usize <= buf.capacity(), "write_buf_n: len exceeds buffer capacity");
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::write_buf_n: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr() as *const u8,
            len,
            buf.index(),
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

/// Read up to `len` bytes from a file into a pre-registered buffer using READ_FIXED.
///
/// Unlike [`read_buf`] which reads up to full capacity and consumes the `OwnedBuf`,
/// this reads a specific byte count and returns the bytes read while the caller
/// retains mutable ownership. Useful for read-modify-write patterns where the
/// buffer is larger than the data being read (e.g. 128 KiB buffer, 4 KiB page).
///
/// # Panics
/// Panics if `len > buf.capacity()`.
pub async fn read_buf_n(
    fd: FixedFd,
    offset: u64,
    buf: &mut OwnedBuf,
    len: u32,
) -> io::Result<usize> {
    assert!(len as usize <= buf.capacity(), "read_buf_n: len exceeds buffer capacity");
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::read_buf_n: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::ReadFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr(),
            len,
            buf.index(),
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
    let slot_id = CURRENT_REACTOR.with(|r| {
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
        slot_id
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
    let slot_id = CURRENT_REACTOR.with(|r| {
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
        slot_id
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

/// O_DIRECT scatter read (IOPOLL ring if available, falls back to main ring).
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

        reactor.push_sqe_iopoll(sqe);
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

/// O_DIRECT gather write (IOPOLL ring if available, falls back to main ring).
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

        reactor.push_sqe_iopoll(sqe);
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
    // buf dropped here → DetachedBuf::drop → buffer recycled to provided ring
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

/// Close a fixed fd and deregister it from the reactor.
pub async fn close(fd: FixedFd) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::close: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fd.index()))
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;

    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().unwrap();
        reactor.deregister_fixed_fd(fd);
    });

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

/// Pre-allocate or deallocate space for a file via `IORING_OP_FALLOCATE`.
///
/// `mode` controls the operation:
/// - `0` — allocate space in the range `[offset, offset+len)`.
/// - `libc::FALLOC_FL_KEEP_SIZE` — allocate without extending file size.
/// - `libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE` — deallocate (punch a hole).
///
/// Critical for databases: pre-allocating WAL segments avoids fragmentation
/// and ensures writes don't fail with ENOSPC mid-transaction.
pub async fn fallocate(fd: FixedFd, offset: u64, len: u64, mode: i32) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fallocate: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Fallocate::new(
            io_uring::types::Fixed(fd.index()),
            len,
        )
        .offset(offset)
        .mode(mode)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Truncate or extend a file to `len` bytes via `IORING_OP_FTRUNCATE`.
///
/// If `len` is smaller than the current size, excess data is discarded.
/// If `len` is larger, the file is extended with zero bytes.
pub async fn ftruncate(fd: FixedFd, len: u64) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("ftruncate: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Ftruncate::new(
            io_uring::types::Fixed(fd.index()),
            len,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Advise the kernel on file access patterns via `IORING_OP_FADVISE`.
///
/// Common advice values:
/// - `libc::POSIX_FADV_SEQUENTIAL` — sequential access (aggressive readahead).
/// - `libc::POSIX_FADV_RANDOM` — random access (disable readahead).
/// - `libc::POSIX_FADV_DONTNEED` — drop pages from cache (useful after scan).
/// - `libc::POSIX_FADV_WILLNEED` — prefetch pages into cache.
pub async fn fadvise(fd: FixedFd, offset: u64, len: u64, advice: i32) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fadvise: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Fadvise::new(
            io_uring::types::Fixed(fd.index()),
            len as libc::off_t,
            advice,
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Fine-grained sync of a file range via `IORING_OP_SYNC_FILE_RANGE`.
///
/// Flags (combinable):
/// - `libc::SYNC_FILE_RANGE_WAIT_BEFORE` — wait for prior writeout to complete.
/// - `libc::SYNC_FILE_RANGE_WRITE` — start writeout of dirty pages in range.
/// - `libc::SYNC_FILE_RANGE_WAIT_AFTER` — wait for writeout to complete.
///
/// Useful for databases to control exactly which pages are flushed to disk
/// without the overhead of a full fsync.
pub async fn sync_file_range(
    fd: FixedFd,
    offset: u64,
    len: u32,
    flags: u32,
) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("sync_file_range: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SyncFileRange::new(
            io_uring::types::Fixed(fd.index()),
            len,
        )
        .offset(offset)
        .flags(flags)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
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
            sync: false,
            dsync: false,
        };
        let libc_flags = flags.to_libc_flags_pub();
        assert_ne!(libc_flags & libc::O_CREAT, 0);
        assert_ne!(libc_flags & libc::O_TRUNC, 0);
        assert_ne!(libc_flags & libc::O_DIRECT, 0);
        assert_ne!(libc_flags & libc::O_APPEND, 0);
    }
}
