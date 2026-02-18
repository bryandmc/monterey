//! `sleep()` future implemented via `IORING_OP_TIMEOUT`.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use monterey_reactor::{CompletionSlot, Timespec, instant_to_timespec, CURRENT_REACTOR};

/// State machine for a sleep future.
enum SleepState {
    /// Not yet polled — SQE not yet submitted.
    NotStarted,
    /// SQE submitted; waiting for the `-ETIME` CQE.
    Waiting {
        /// The `user_data` token identifying this timer's CQE.
        user_data: u64,
        /// Shared completion slot — written by the reactor on CQE arrival.
        slot: Rc<CompletionSlot>,
        /// The timespec must remain valid until the kernel consumes the SQE.
        /// Stored here so it outlives the SQE submission.
        _ts: Box<Timespec>,
    },
    /// CQE received — timer has fired or been cancelled.
    Done,
}

/// A future that suspends the current task for a duration.
///
/// Submits an `IORING_OP_TIMEOUT` SQE on first poll.
/// Cancels it via `IORING_OP_ASYNC_CANCEL` if dropped before firing.
pub struct SleepFuture {
    /// Absolute deadline, computed once at construction.
    deadline: Instant,
    state: SleepState,
}

impl Future for SleepFuture {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        loop {
            match &self.state {
                SleepState::NotStarted => {
                    let deadline = self.deadline;
                    let ts = Box::new(instant_to_timespec(deadline));
                    let ts_ptr = &*ts as *const Timespec;
                    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
                        r.borrow_mut()
                            .as_mut()
                            .expect("sleep called outside of a monterey runtime")
                            .submit_timeout(ts_ptr, cx.waker())
                    });
                    self.state = SleepState::Waiting { user_data, slot, _ts: ts };
                    return Poll::Pending;
                }

                SleepState::Waiting { slot, .. } => {
                    let slot = slot.clone(); // borrow-checker workaround
                    match slot.poll(cx) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(_) => {
                            // -ETIME (normal fire) or -ECANCELED (dropped).
                            // Both cases mean we are done.
                            self.state = SleepState::Done;
                            return Poll::Ready(());
                        }
                    }
                }

                SleepState::Done => return Poll::Ready(()),
            }
        }
    }
}

impl Drop for SleepFuture {
    fn drop(&mut self) {
        // If a timer SQE is in flight, cancel it so the kernel doesn't post
        // a spurious CQE for a slot that no longer exists.
        if let SleepState::Waiting { user_data, .. } = self.state {
            CURRENT_REACTOR.with(|r| {
                if let Ok(mut guard) = r.try_borrow_mut() {
                    if let Some(reactor) = guard.as_mut() {
                        reactor.cancel_op(user_data);
                    }
                }
            });
        }
    }
}

/// Suspend the current task for at least `duration`.
///
/// Submits an `IORING_OP_TIMEOUT` SQE with an absolute `CLOCK_MONOTONIC`
/// deadline. The task is woken when the kernel fires the timer.
pub fn sleep(duration: Duration) -> SleepFuture {
    SleepFuture {
        deadline: Instant::now() + duration,
        state: SleepState::NotStarted,
    }
}
