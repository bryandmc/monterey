//! Thread-local waker implementation.
//!
//! The waker writes `TaskId`s into a thread-local pending-wake queue.
//! The executor drains this queue at the top of each iteration.
//!
//! This is allocation-free (the data pointer encodes `task_id.0` as a `usize`)
//! and requires no atomics (single-threaded per core).

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::task::TaskId;

// ── Thread-local wake queue ───────────────────────────────────────────────────

thread_local! {
    /// Queue of task IDs that have been woken via `Waker::wake()`.
    /// Drained by the executor at the start of each `run_ready()` call.
    ///
    /// Using `UnsafeCell<VecDeque>` is sound because:
    ///   (a) We are single-threaded per core — no concurrent access.
    ///   (b) The waker vtable functions hold no reference to the executor.
    pub static PENDING_WAKES: UnsafeCell<VecDeque<TaskId>> =
        const { UnsafeCell::new(VecDeque::new()) };

    /// The task ID of the currently-executing task.
    ///
    /// Set by the executor immediately before polling a task and cleared
    /// (`usize::MAX`) after the task returns from poll. Futures that need
    /// to register a cross-core wake source (e.g. `RemoteJoinHandle`) read
    /// this to discover which local task they should wake on completion.
    pub static CURRENT_TASK_ID: std::cell::Cell<usize> =
        const { std::cell::Cell::new(usize::MAX) };
}

/// Push a `TaskId` into the thread-local wake queue.
/// Called from the waker vtable — must never panic.
///
/// # Safety
/// Only called on the core thread that owns this executor.
#[inline]
pub fn push_wake(task_id: TaskId) {
    PENDING_WAKES.with(|q| {
        // SAFETY: single-threaded — no concurrent access possible.
        unsafe { (*q.get()).push_back(task_id) };
    });
}

// ── RawWakerVTable ────────────────────────────────────────────────────────────

/// The vtable is a compile-time constant — one copy for the entire program.
const VTABLE: RawWakerVTable = RawWakerVTable::new(
    // clone: produce an identical RawWaker (no heap allocation — just copy the pointer).
    |ptr| RawWaker::new(ptr, &VTABLE),

    // wake: consumes the waker. Enqueue the task. No heap to free.
    |ptr| push_wake(TaskId(ptr as usize)),

    // wake_by_ref: borrows the waker. Identical to wake since no owned resource.
    |ptr| push_wake(TaskId(ptr as usize)),

    // drop: nothing to free — the data is just a usize.
    |_ptr| {},
);

/// Construct a `RawWaker` for the given task.
/// The data pointer encodes `task_id.0` directly — no heap allocation.
fn raw_waker(task_id: TaskId) -> RawWaker {
    RawWaker::new(task_id.0 as *const (), &VTABLE)
}

/// Create a `Waker` for `task_id`.
///
/// # Safety
/// The waker is only valid on the core thread that owns the executor for which
/// `task_id` was allocated. It must not be sent to another thread (the vtable
/// functions write to a thread-local). Rust enforces this because `Task` and
/// `Executor` are `!Send`.
pub fn create_waker(task_id: TaskId) -> Waker {
    // SAFETY: vtable functions are correct (see above), data is a valid usize.
    unsafe { Waker::from_raw(raw_waker(task_id)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_waker_wake() {
        // Clear any previous state.
        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });

        let waker = create_waker(TaskId(42));
        waker.wake_by_ref();
        PENDING_WAKES.with(|q| {
            let queue = unsafe { &*q.get() };
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0], TaskId(42));
        });

        // Clean up.
        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });
    }

    #[test]
    fn push_wake_adds_to_queue() {
        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });

        push_wake(TaskId(10));
        push_wake(TaskId(20));
        push_wake(TaskId(30));

        PENDING_WAKES.with(|q| {
            let queue = unsafe { &*q.get() };
            assert_eq!(queue.len(), 3);
            assert_eq!(queue[0], TaskId(10));
            assert_eq!(queue[1], TaskId(20));
            assert_eq!(queue[2], TaskId(30));
        });

        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });
    }

    #[test]
    fn waker_clone() {
        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });

        let w1 = create_waker(TaskId(7));
        let w2 = w1.clone();
        w2.wake();

        PENDING_WAKES.with(|q| {
            let queue = unsafe { &*q.get() };
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0], TaskId(7));
        });

        PENDING_WAKES.with(|q| unsafe { (*q.get()).clear() });
    }
}
