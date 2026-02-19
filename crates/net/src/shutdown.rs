//! Socket shutdown and close.

use std::io;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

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
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("shutdown: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Shutdown::new(
            io_uring::types::Fixed(fd.index()),
            how.to_libc(),
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// Close a fixed fd and deregister it from the reactor.
pub async fn close(fd: FixedFd) -> io::Result<()> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("close: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fd.index()))
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;

    // Release the slot from our local tracking table. The kernel has already
    // removed the fd from its fixed file table as part of the close.
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().unwrap();
        reactor.deregister_fixed_fd(fd);
    });

    Ok(())
}
