//! Submission helpers, including the `YieldOnCompletion` future.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use crate::cqe::CompletionSlot;

/// A future that yields once and resolves when the associated CQE arrives.
///
/// Used internally by all I/O futures: they register a completion slot,
/// submit the SQE, then `.await` a `YieldOnCompletion` to suspend until
/// the reactor delivers the result.
pub struct YieldOnCompletion {
    slot: Rc<CompletionSlot>,
}

impl YieldOnCompletion {
    /// Create a new `YieldOnCompletion` that will resolve when `slot` is filled.
    pub fn new(slot: Rc<CompletionSlot>) -> Self {
        Self { slot }
    }
}

impl Future for YieldOnCompletion {
    type Output = (i32, u32); // (cqe.result, cqe.flags)

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.slot.poll(cx)
    }
}

/// Convert a negative kernel result to an `io::Error`.
#[inline]
pub fn check_io_result(result: i32) -> std::io::Result<i32> {
    if result < 0 {
        Err(std::io::Error::from_raw_os_error(-result))
    } else {
        Ok(result)
    }
}
