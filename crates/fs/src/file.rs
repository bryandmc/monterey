//! File open, read, write, and sync operations.

use std::io;
use std::path::Path;

use monterey_buffers::{OwnedBuf, BufferRef};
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
pub async fn open(path: &Path, flags: OpenFlags) -> io::Result<FixedFd> {
    let path_cstr = std::ffi::CString::new(path.to_str().unwrap())?;
    let raw_flags = flags.to_libc_flags();

    // Open via io_uring IORING_OP_OPENAT.
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::open: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::OpenAt::new(
            io_uring::types::Fd(libc::AT_FDCWD),
            path_cstr.as_ptr(),
        )
        .flags(raw_flags)
        .mode(0o644)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _flags) = YieldOnCompletion::new(slot).await;
    let raw_fd = check_io_result(result)?;

    let fixed = CURRENT_REACTOR.with(|r| {
        r.borrow_mut()
            .as_mut()
            .expect("fs::open: reactor not initialized")
            .register_files_all(&[raw_fd])
    })?[0];

    Ok(fixed)
}

/// O_DIRECT read (bypasses page cache).
///
/// Automatically submitted to the IOPOLL ring if available, falling back
/// to the main ring if IOPOLL is disabled.
pub async fn read_direct(
    fd: FixedFd,
    offset: u64,
    mut buf: OwnedBuf,
) -> io::Result<BufferRef> {
    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("read_direct: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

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

        (ud, slot)
    });

    let (result, _flags) = YieldOnCompletion::new(slot).await;
    let bytes_read = check_io_result(result)? as usize;
    Ok(buf.into_ref(bytes_read))
}

/// O_DIRECT write (bypasses page cache).
pub async fn write_direct(
    fd: FixedFd,
    offset: u64,
    buf: &OwnedBuf,
) -> io::Result<usize> {
    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("write_direct: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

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

        (ud, slot)
    });

    let (result, _flags) = YieldOnCompletion::new(slot).await;
    Ok(check_io_result(result)? as usize)
}

/// Buffered read (uses the provided buffer ring on the main ring).
pub async fn read(fd: FixedFd, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    let mut buf = vec![0u8; len];

    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fs::read: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Read::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_mut_ptr(),
            len as u32,
        )
        .offset(offset)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot)
    });

    let (result, _flags) = YieldOnCompletion::new(slot).await;
    let bytes_read = check_io_result(result)? as usize;
    buf.truncate(bytes_read);
    Ok(buf)
}

/// fsync via io_uring.
pub async fn fsync(fd: FixedFd) -> io::Result<()> {
    let slot = submit_fsync(fd, false)?;
    let (result, _flags) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// fdatasync via io_uring.
pub async fn fdatasync(fd: FixedFd) -> io::Result<()> {
    let slot = submit_fsync(fd, true)?;
    let (result, _flags) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

fn submit_fsync(
    fd: FixedFd,
    datasync: bool,
) -> io::Result<std::rc::Rc<monterey_reactor::CompletionSlot>> {
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("fsync: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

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
        Ok(slot)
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
