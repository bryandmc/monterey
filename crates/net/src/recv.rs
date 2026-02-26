//! Multishot recv stream using provided buffer rings.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use monterey_buffers::ProvidedBufRef;
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{MultiCompletion, YieldOnCompletion, check_io_result};

/// Start a multishot recv on a socket using the provided buffer ring.
///
/// Returns a stream that yields a `ProvidedBufRef` per incoming message.
/// Cancelled automatically when the `RecvStream` is dropped.
pub fn recv(fd: FixedFd, buf_group: u16) -> RecvStream {
    let (user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let guard = r.borrow();
        let reactor = guard.as_ref().expect("recv: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMulti::new(
            io_uring::types::Fixed(fd.index()),
            buf_group,
        )
        .build()
        .user_data(ud);

        // Drop immutable borrow before mutable borrow for push_sqe.
        drop(guard);
        r.borrow_mut().as_mut().unwrap().push_sqe(sqe);
        (ud, slot_id)
    });

    RecvStream {
        _fd: fd,
        multi: MultiCompletion::new(slot_id, user_data),
        _buf_group: buf_group,
    }
}

/// Receive exactly one message (not multishot).
pub async fn recv_once(fd: FixedFd, buf_group: u16) -> io::Result<ProvidedBufRef> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv_once: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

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
        slot_id
    });

    let (result, flags) = YieldOnCompletion::new(slot_id).await;
    let len = check_io_result(result)? as usize;

    // Extract the buffer ID from the CQE flags.
    let buf_id = (flags >> 16) as u16;

    let ring = monterey_buffers::current_provided_ring();
    Ok(ProvidedBufRef::from_cqe(ring, len, buf_id))
}

/// A stream of received messages from a multishot recv.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop (handled by `MultiCompletion`).
pub struct RecvStream {
    _fd: FixedFd,
    _buf_group: u16,
    multi: MultiCompletion,
}

impl RecvStream {
    /// Poll for the next received message.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ProvidedBufRef>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(
                        io::Error::from_raw_os_error(-raw.result),
                    )));
                }

                let len = raw.result as usize;
                // The kernel puts the selected buffer ID in CQE flags bits 31..16.
                let buf_id = (raw.flags >> 16) as u16;

                let ring = monterey_buffers::current_provided_ring();
                Poll::Ready(Some(Ok(
                    ProvidedBufRef::from_cqe(ring, len, buf_id),
                )))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
