//! Multishot recv stream using provided buffer rings.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};

use monterey_buffers::ProvidedBufRef;
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

/// Start a multishot recv on a socket using the provided buffer ring.
///
/// Returns a stream that yields a `ProvidedBufRef` per incoming message.
/// Cancelled automatically when the `RecvStream` is dropped.
pub fn recv(fd: FixedFd, buf_group: u16) -> RecvStream {
    let user_data = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);

        // IORING_OP_RECV with IORING_RECV_MULTISHOT flag.
        let sqe = io_uring::opcode::Recv::new(
            io_uring::types::Fixed(fd.index()),
            std::ptr::null_mut(),
            0,
        )
        .buf_group(buf_group)
        .build()
        .flags(io_uring::squeue::Flags::BUFFER_SELECT)
        .user_data(ud);

        reactor.push_sqe(sqe);
        ud
    });

    RecvStream {
        fd,
        user_data,
        pending: VecDeque::new(),
        waker: None,
        done: false,
    }
}

/// Receive exactly one message (not multishot).
pub async fn recv_once(fd: FixedFd, buf_group: u16) -> io::Result<ProvidedBufRef> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv_once: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Recv::new(
            io_uring::types::Fixed(fd.index()),
            std::ptr::null_mut(),
            0,
        )
        .buf_group(buf_group)
        .build()
        .flags(io_uring::squeue::Flags::BUFFER_SELECT)
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, flags) = YieldOnCompletion::new(slot).await;
    let len = check_io_result(result)? as usize;

    // Extract the buffer ID from the CQE flags.
    let buf_id = (flags >> 16) as u16;

    // TODO: look up the actual buffer pointer from the provided buf ring.
    // For now, return a placeholder.
    Ok(ProvidedBufRef::from_cqe(std::ptr::null(), len, buf_group, buf_id))
}

/// A stream of received messages from a multishot recv.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct RecvStream {
    fd: FixedFd,
    user_data: u64,
    pending: VecDeque<io::Result<ProvidedBufRef>>,
    waker: Option<Waker>,
    done: bool,
}

impl RecvStream {
    /// Poll for the next received message.
    pub fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ProvidedBufRef>>> {
        if let Some(item) = self.pending.pop_front() {
            return Poll::Ready(Some(item));
        }
        if self.done {
            return Poll::Ready(None);
        }
        self.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for RecvStream {
    fn drop(&mut self) {
        CURRENT_REACTOR.with(|r| {
            if let Ok(mut guard) = r.try_borrow_mut() {
                if let Some(reactor) = guard.as_mut() {
                    reactor.cancel_op(self.user_data);
                }
            }
        });
    }
}
