//! Linked SQE chains (`IOSQE_IO_LINK`) with `CQE_SKIP_SUCCESS`.
//!
//! `LinkedChain` is a value-typed builder that accumulates SQEs locally
//! without holding any borrow on the `Reactor`. This makes it safe to
//! build chains across `.await` boundaries. The chain is submitted atomically
//! in a single `submit()` call.
//!
//! Intermediate SQEs use `IOSQE_CQE_SKIP_SUCCESS | IOSQE_IO_LINK` with
//! `user_data(0)` so only the final SQE generates a CQE on success. This
//! reduces CQ ring pressure and slab slot usage from N to 1 per chain.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use io_uring::squeue;

use crate::cqe::SlotId;
use crate::ring::Reactor;
use crate::{try_with_reactor_mut, with_reactor, with_reactor_mut};

/// Accumulated SQE data for a linked chain.
/// Holds no reference to the Reactor — safe to build across any scope.
pub struct LinkedChain {
    sqes: Vec<squeue::Entry>,
}

impl LinkedChain {
    pub fn new() -> Self {
        Self { sqes: Vec::new() }
    }

    /// Append an SQE to the chain.
    /// Do not set `user_data` on the entry — the chain assigns it on submit.
    pub fn push(mut self, sqe: squeue::Entry) -> Self {
        self.sqes.push(sqe);
        self
    }

    /// Submit the chain to the reactor atomically.
    ///
    /// Intermediate SQEs get `IOSQE_IO_LINK | IOSQE_CQE_SKIP_SUCCESS` with
    /// `user_data(0)` — no slab slot allocated. Only the **last** SQE gets a
    /// real slab slot and user_data.
    ///
    /// On success: only 1 CQE generated (last op).
    /// On failure: the failing intermediate generates an error CQE (discarded
    /// via `user_data(0)`), and the last SQE gets `-ECANCELED`.
    pub fn submit(mut self, reactor: &mut Reactor) -> ChainFuture {
        let len = self.sqes.len();
        assert!(len > 0, "cannot submit an empty chain");

        // Only allocate a slab slot for the last SQE.
        let (ud, slot_id) = reactor.alloc_completion(crate::cqe::OpType::Io);

        for (i, sqe) in self.sqes.iter_mut().enumerate() {
            if i < len - 1 {
                // Intermediate: link to next, skip CQE on success, no slot.
                *sqe = sqe
                    .clone()
                    .flags(squeue::Flags::IO_LINK | squeue::Flags::SKIP_SUCCESS)
                    .user_data(0);
            } else {
                // Last: real user_data, no link flag.
                *sqe = sqe.clone().user_data(ud);
            }
        }

        for sqe in &self.sqes {
            reactor.push_sqe(sqe.clone());
        }

        ChainFuture {
            slot_id,
            user_data: ud,
            completed: false,
        }
    }
}

impl Default for LinkedChain {
    fn default() -> Self {
        Self::new()
    }
}

/// Future that waits for the final CQE in a linked chain.
///
/// Only tracks a single slab slot (the last SQE). Intermediate SQEs
/// use `CQE_SKIP_SUCCESS` so they don't generate CQEs on success.
///
/// If dropped before completion, cancels the outstanding operation.
pub struct ChainFuture {
    slot_id: SlotId,
    user_data: u64,
    completed: bool,
}

impl Future for ChainFuture {
    type Output = Result<(i32, u32), ChainError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        with_reactor(|reactor| {
            let slab = reactor.slab();

            match slab.poll(this.slot_id, cx) {
                Poll::Ready((result, flags)) => {
                    slab.release(this.slot_id);
                    this.completed = true;

                    if result < 0 {
                        Poll::Ready(Err(ChainError {
                            error: io::Error::from_raw_os_error(-result),
                        }))
                    } else {
                        Poll::Ready(Ok((result, flags)))
                    }
                }
                Poll::Pending => Poll::Pending,
            }
        })
    }
}

impl Drop for ChainFuture {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        try_with_reactor_mut(|reactor| {
            reactor.cancel_op(self.user_data);
        });
    }
}

/// Error from a linked chain.
///
/// With `CQE_SKIP_SUCCESS`, we lose the specific intermediate error code —
/// if an intermediate fails, the last SQE gets `-ECANCELED`. The chain
/// semantics are "all or nothing."
#[derive(Debug)]
pub struct ChainError {
    pub error: io::Error,
}

impl std::fmt::Display for ChainError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "chain failed: {}", self.error)
    }
}

impl std::error::Error for ChainError {}

/// Submit a linked chain via the current core's reactor.
///
/// Wraps the with_reactor_mut access so callers don't need
/// to touch TLS directly. Used internally by `IoChain` and benchmarks.
pub fn submit_linked_chain(chain: LinkedChain) -> ChainFuture {
    with_reactor_mut(|reactor| chain.submit(reactor))
}
