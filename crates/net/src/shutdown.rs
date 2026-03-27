//! Socket shutdown and close.

use std::io;

use monterey_reactor::submit::{check_io_result, YieldOnCompletion};
use monterey_reactor::{with_reactor_mut, FixedFd};

/// How to shut down a socket.
#[derive(Clone, Copy, Debug)]
pub enum Shutdown {
    Read,
    Write,
    Both,
}

impl Shutdown {
    fn to_libc(self) -> i32 {
        match self {
            Shutdown::Read => libc::SHUT_RD,
            Shutdown::Write => libc::SHUT_WR,
            Shutdown::Both => libc::SHUT_RDWR,
        }
    }
}

/// Gracefully shut down a socket via `IORING_OP_SHUTDOWN`.
pub async fn shutdown(fd: FixedFd, how: Shutdown) -> io::Result<()> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe =
            io_uring::opcode::Shutdown::new(io_uring::types::Fixed(fd.index()), how.to_libc())
                .build()
                .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Close a fixed fd and deregister it from the reactor.
///
/// The slot is deregistered from our local tracking immediately (before
/// the close SQE is processed by the kernel) to prevent races with
/// multishot accept, which auto-allocates fd slots and may reuse a slot
/// while the close is still in flight.
pub async fn close(fd: FixedFd) -> io::Result<()> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fd.index()))
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);

        // Deregister immediately — the kernel will free the slot when it
        // processes the close SQE. If multishot accept reuses the slot
        // before the CQE arrives, mark_occupied() won't conflict with
        // stale tracking. Matches close_fixed_fd_background() semantics.
        reactor.deregister_fixed_fd(fd);

        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;

    Ok(())
}
