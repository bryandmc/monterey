//! Submission helpers, including the `YieldOnCompletion` future.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::cqe::SlotId;
use crate::CURRENT_REACTOR;

/// A future that yields once and resolves when the associated CQE arrives.
///
/// Used internally by all I/O futures: they allocate a slab slot, submit the
/// SQE, then `.await` a `YieldOnCompletion` to suspend until the reactor
/// delivers the result.
///
/// On drop (whether after completion or due to cancellation), the slab slot
/// is released via a generation-checked release — safe against double-release.
pub struct YieldOnCompletion {
    slot_id: SlotId,
}

impl YieldOnCompletion {
    /// Create a new `YieldOnCompletion` that will resolve when the slab slot
    /// identified by `slot_id` is filled.
    pub fn new(slot_id: SlotId) -> Self {
        Self { slot_id }
    }
}

impl Future for YieldOnCompletion {
    type Output = (i32, u32); // (cqe.result, cqe.flags)

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        CURRENT_REACTOR.with(|r| {
            let guard = r.borrow();
            let reactor = guard.as_ref().expect("YieldOnCompletion polled outside monterey runtime");
            let result = reactor.slab().poll(self.slot_id, cx);
            if result.is_ready() {
                reactor.slab().release(self.slot_id);
            }
            result
        })
    }
}

impl Drop for YieldOnCompletion {
    fn drop(&mut self) {
        // Release the slab slot if it hasn't been released yet (e.g., the
        // future was dropped before completion). The generation check inside
        // `release()` makes this a no-op if already released (by poll or
        // cancel_op).
        CURRENT_REACTOR.with(|r| {
            if let Ok(guard) = r.try_borrow() {
                if let Some(reactor) = guard.as_ref() {
                    reactor.slab().release(self.slot_id);
                }
            }
            // If try_borrow fails (reactor mutably borrowed during shutdown),
            // the slot will be orphaned — acceptable since the runtime is
            // shutting down and the slab is about to be dropped.
        });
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_io_result_success() {
        assert_eq!(check_io_result(42).unwrap(), 42);
    }

    #[test]
    fn check_io_result_zero() {
        assert_eq!(check_io_result(0).unwrap(), 0);
    }

    #[test]
    fn check_io_result_negative() {
        let err = check_io_result(-libc::ENOENT).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::ENOENT));
    }
}
