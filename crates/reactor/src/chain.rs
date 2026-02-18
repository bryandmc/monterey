//! Linked SQE chains (`IOSQE_IO_LINK`).
//!
//! `LinkedChain` is a value-typed builder that accumulates SQEs locally
//! without holding any borrow on the `Reactor`. This makes it safe to
//! build chains across `.await` boundaries. The chain is submitted atomically
//! in a single `submit()` call.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use io_uring::squeue;

use crate::cqe::CompletionSlot;
use crate::ring::Reactor;

/// Accumulated SQE data for a linked chain.
/// Holds no reference to the Reactor — safe to build across any scope.
pub struct LinkedChain {
    sqes: Vec<squeue::Entry>,
    slots: Vec<Rc<CompletionSlot>>,
}

impl LinkedChain {
    pub fn new() -> Self {
        Self {
            sqes: Vec::new(),
            slots: Vec::new(),
        }
    }

    /// Append an SQE to the chain.
    /// Do not set `user_data` on the entry — the chain assigns it on submit.
    pub fn push(mut self, sqe: squeue::Entry) -> Self {
        self.sqes.push(sqe);
        self.slots.push(CompletionSlot::new());
        self
    }

    /// Submit the chain to the reactor atomically.
    /// Sets `IOSQE_IO_LINK` on all but the last SQE, assigns `user_data` tokens,
    /// registers completion slots, and pushes all SQEs.
    ///
    /// Returns a `ChainFuture` that completes when all CQEs have arrived.
    pub fn submit(mut self, reactor: &mut Reactor) -> ChainFuture {
        let len = self.sqes.len();
        assert!(len > 0, "cannot submit an empty chain");

        let mut user_datas = Vec::with_capacity(len);

        for (i, sqe) in self.sqes.iter_mut().enumerate() {
            let ud = reactor.next_user_data(crate::cqe::OpType::Io);
            *sqe = sqe.clone().user_data(ud);

            if i < len - 1 {
                // Chain this SQE to the next.
                *sqe = sqe.clone().flags(squeue::Flags::IO_LINK);
            }

            reactor.completion_map_insert(ud, self.slots[i].clone());
            user_datas.push(ud);
        }

        for sqe in &self.sqes {
            reactor.push_sqe(sqe.clone());
        }

        ChainFuture {
            slots: self.slots,
            user_datas,
        }
    }
}

impl Default for LinkedChain {
    fn default() -> Self {
        Self::new()
    }
}

/// Future that waits for all CQEs in a linked chain.
///
/// If dropped before completion, cancels all outstanding operations.
pub struct ChainFuture {
    slots: Vec<Rc<CompletionSlot>>,
    user_datas: Vec<u64>,
}

impl Future for ChainFuture {
    type Output = Result<Vec<(i32, u32)>, ChainError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut results = Vec::with_capacity(self.slots.len());

        for slot in &self.slots {
            match slot.poll(cx) {
                Poll::Ready((result, flags)) => {
                    results.push((result, flags));
                }
                Poll::Pending => {
                    return Poll::Pending;
                }
            }
        }

        // Check for errors.
        for (i, (result, _)) in results.iter().enumerate() {
            if *result < 0 {
                return Poll::Ready(Err(ChainError {
                    index: i,
                    error: io::Error::from_raw_os_error(-result),
                }));
            }
        }

        Poll::Ready(Ok(results))
    }
}

impl Drop for ChainFuture {
    fn drop(&mut self) {
        // Cancel any in-flight operations.
        // This uses the thread-local reactor reference.
        use crate::CURRENT_REACTOR;
        CURRENT_REACTOR.with(|r| {
            if let Ok(mut guard) = r.try_borrow_mut() {
                if let Some(ref mut reactor) = *guard {
                    for &ud in &self.user_datas {
                        reactor.cancel_op(ud);
                    }
                }
            }
        });
    }
}

/// Error from a linked chain — reports the first failed command.
#[derive(Debug)]
pub struct ChainError {
    /// Index of the first command that failed.
    pub index: usize,
    pub error: io::Error,
}

impl std::fmt::Display for ChainError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "chain command {} failed: {}", self.index, self.error)
    }
}

impl std::error::Error for ChainError {}
