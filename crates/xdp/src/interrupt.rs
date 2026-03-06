//! Interrupt-driven XDP receive using multishot `IORING_OP_POLL_ADD`.
//!
//! In interrupt mode, a background task registers a **multishot** `POLL_ADD`
//! on the AF_XDP socket fd. The kernel produces a CQE each time the socket
//! becomes readable (`POLLIN`), without userspace needing to rearm the poll.
//! This keeps io_uring ring traffic to a single SQE for the lifetime of the
//! socket.

use std::cell::RefCell;
use std::rc::Rc;
use std::task::Waker;

use monterey_executor::spawn_background;
use monterey_reactor::{with_reactor_mut, FixedFd, MultiCompletion, OpType};

/// Register a multishot interrupt-driven poll waker for an XDP socket.
///
/// Submits one `POLL_ADD` SQE with `multi=true`. The kernel keeps it armed
/// and produces a CQE (with `IORING_CQE_F_MORE`) each time `POLLIN` fires.
/// A background task drains these CQEs and wakes the `XdpRxStream`.
pub fn register_interrupt_poll(fd: FixedFd, rx_waker: Rc<RefCell<Option<Waker>>>) {
    // Allocate a multi-shot completion slot and submit the poll SQE.
    let multi = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(OpType::Io);

        let sqe =
            io_uring::opcode::PollAdd::new(io_uring::types::Fixed(fd.index()), libc::POLLIN as u32)
                .multi(true)
                .build()
                .user_data(ud);

        reactor.push_sqe(sqe);

        MultiCompletion::new(slot_id, ud)
    });

    // Background task: drain multishot CQEs → wake RxStream.
    spawn_background(async move {
        loop {
            let cqe = std::future::poll_fn(|cx| multi.poll_next(cx)).await;
            match cqe {
                Some(raw) if raw.result >= 0 => {
                    if let Some(waker) = rx_waker.borrow().as_ref() {
                        waker.wake_by_ref();
                    }
                }
                _ => break, // Error or poll ended (socket closed / cancelled).
            }
        }
        // `multi` dropped here → ASYNC_CANCEL sent automatically.
    });
}
