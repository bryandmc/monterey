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

    #[test]
    fn yield_on_completion_resolves() {
        use std::task::{Context, RawWaker, RawWakerVTable, Waker};

        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        let waker = unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) };
        let mut cx = Context::from_waker(&waker);

        let slot = CompletionSlot::new();
        let mut fut = YieldOnCompletion::new(slot.clone());

        // Before store: pending.
        assert!(matches!(
            Pin::new(&mut fut).poll(&mut cx),
            Poll::Pending
        ));

        // Store result.
        slot.store(100, 0x20);

        // After store: ready.
        match Pin::new(&mut fut).poll(&mut cx) {
            Poll::Ready((100, 0x20)) => {}
            other => panic!("expected Ready((100, 0x20)), got {:?}", other),
        }
    }
}
