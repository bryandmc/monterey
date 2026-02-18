//! Zero-copy data movement between file descriptors via splice and tee.

use std::io;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

/// Flags for splice and tee operations.
#[derive(Clone, Copy, Debug, Default)]
pub struct SpliceFlags {
    /// `SPLICE_F_MOVE` — attempt to move pages instead of copying.
    pub r#move: bool,
    /// `SPLICE_F_NONBLOCK` — don't block on pipe operations.
    pub nonblock: bool,
}

impl SpliceFlags {
    fn to_libc(self) -> u32 {
        let mut f = 0u32;
        if self.r#move { f |= libc::SPLICE_F_MOVE as u32; }
        if self.nonblock { f |= libc::SPLICE_F_NONBLOCK as u32; }
        f
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splice_flags_default() {
        let flags = SpliceFlags::default();
        assert!(!flags.r#move);
        assert!(!flags.nonblock);
        assert_eq!(flags.to_libc(), 0);
    }

    #[test]
    fn splice_flags_to_libc() {
        let flags = SpliceFlags { r#move: true, nonblock: false };
        assert_eq!(flags.to_libc(), libc::SPLICE_F_MOVE as u32);

        let flags = SpliceFlags { r#move: false, nonblock: true };
        assert_eq!(flags.to_libc(), libc::SPLICE_F_NONBLOCK as u32);

        let flags = SpliceFlags { r#move: true, nonblock: true };
        assert_eq!(
            flags.to_libc(),
            libc::SPLICE_F_MOVE as u32 | libc::SPLICE_F_NONBLOCK as u32
        );
    }
}

/// Create a pipe and register both ends as fixed fds.
/// Returns `(read_end, write_end)`.
pub async fn pipe() -> io::Result<(FixedFd, FixedFd)> {
    let mut fds = [0i32; 2];

    // Create pipe via io_uring IORING_OP_PIPE.
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("pipe: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Pipe::new(fds.as_mut_ptr())
            .flags(libc::O_CLOEXEC as u32)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;

    let [read_fd, write_fd] = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("pipe: reactor not initialized");
        let fixed = reactor.register_files(&fds)?;
        io::Result::Ok([fixed[0], fixed[1]])
    })?;

    Ok((read_fd, write_fd))
}

/// Zero-copy move data from `fd_in` to `fd_out` through the kernel's pipe buffer.
///
/// `off_in` / `off_out`: file offsets; use `None` for pipes/sockets.
pub async fn splice(
    fd_in: FixedFd,
    off_in: Option<u64>,
    fd_out: FixedFd,
    off_out: Option<u64>,
    len: usize,
    flags: SpliceFlags,
) -> io::Result<usize> {
    let off_in_val = off_in.map(|v| v as i64).unwrap_or(-1);
    let off_out_val = off_out.map(|v| v as i64).unwrap_or(-1);

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("splice: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Splice::new(
            io_uring::types::Fixed(fd_in.index()),
            off_in_val,
            io_uring::types::Fixed(fd_out.index()),
            off_out_val,
            len as u32,
        )
        .flags(flags.to_libc())
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    Ok(check_io_result(result)? as usize)
}

/// Duplicate data from one pipe to another without consuming it.
///
/// The source pipe retains the data. Useful for fan-out.
pub async fn tee(
    fd_in: FixedFd,
    fd_out: FixedFd,
    len: usize,
    flags: SpliceFlags,
) -> io::Result<usize> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("tee: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Tee::new(
            io_uring::types::Fixed(fd_in.index()),
            io_uring::types::Fixed(fd_out.index()),
            len as u32,
        )
        .flags(flags.to_libc())
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    Ok(check_io_result(result)? as usize)
}
