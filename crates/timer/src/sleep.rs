//! `sleep()` future implemented via `IORING_OP_TIMEOUT`.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use monterey_reactor::{SlotId, TimespecIdx, instant_to_timespec, CURRENT_REACTOR};

/// State machine for a sleep future.
enum SleepState {
    /// Not yet polled — SQE not yet submitted.
    NotStarted,
    /// SQE submitted; waiting for the `-ETIME` CQE.
    Waiting {
        /// The `user_data` token identifying this timer's CQE.
        user_data: u64,
        /// Slab slot identifier — the reactor writes the CQE result here.
        slot_id: SlotId,
        /// Pool index for the timespec — released on completion or cancel.
        ts_idx: TimespecIdx,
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
        match &self.state {
            SleepState::NotStarted => {
                let deadline = self.deadline;
                let ts = instant_to_timespec(deadline);
                let (user_data, slot_id, ts_idx) = CURRENT_REACTOR.with(|r| {
                    r.borrow_mut()
                        .as_mut()
                        .expect("sleep called outside of a monterey runtime")
                        .submit_timeout(ts, cx.waker())
                });
                self.state = SleepState::Waiting { user_data, slot_id, ts_idx };
                Poll::Pending
            }

            SleepState::Waiting { slot_id, ts_idx, .. } => {
                let result = CURRENT_REACTOR.with(|r| {
                    let guard = r.borrow();
                    let reactor = guard.as_ref().unwrap();
                    reactor.slab().poll(*slot_id, cx)
                });
                match result {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(_) => {
                        let ts_idx = *ts_idx;
                        CURRENT_REACTOR.with(|r| {
                            let mut guard = r.borrow_mut();
                            let reactor = guard.as_mut().unwrap();
                            reactor.slab().release(*slot_id);
                            reactor.release_timespec(ts_idx);
                        });
                        self.state = SleepState::Done;
                        Poll::Ready(())
                    }
                }
            }

            SleepState::Done => Poll::Ready(()),
        }
    }
}

impl Drop for SleepFuture {
    fn drop(&mut self) {
        // If a timer SQE is in flight, cancel it so the kernel doesn't post
        // a spurious CQE for a slot that no longer exists.
        if let SleepState::Waiting { user_data, ts_idx, .. } = self.state {
            CURRENT_REACTOR.with(|r| {
                if let Ok(mut guard) = r.try_borrow_mut() {
                    if let Some(reactor) = guard.as_mut() {
                        reactor.cancel_op(user_data);
                        reactor.release_timespec(ts_idx);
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

/// Suspend the current task until an absolute deadline.
///
/// Like [`sleep`], but takes an `Instant` instead of a `Duration`.
/// Useful for databases that compute a deadline once and pass it around
/// (e.g., transaction timeout, lease expiry).
///
/// If `deadline` is in the past, the future completes immediately on
/// first poll (the kernel fires `-ETIME` instantly).
pub fn sleep_until(deadline: Instant) -> SleepFuture {
    SleepFuture {
        deadline,
        state: SleepState::NotStarted,
    }
}
