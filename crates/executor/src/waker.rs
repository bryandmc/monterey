//! Thread-local waker implementation with cross-core support.
//!
//! The waker encodes `(core_id, task_id)` in the data pointer (zero alloc).
//! On wake:
//!   - Same core: fast thread-local push into `PENDING_WAKES`.
//!   - Different core: sends `IORING_OP_MSG_RING` (RemoteWake) to the
//!     owning core's ring, which wakes the task on the next event-loop turn.
//!
//! This makes `Waker` safe to use from any core, enabling third-party async
//! channel libraries (flume, tokio::sync, etc.) to work across cores.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::task::TaskId;
use crate::CORE_ID;

use monterey_reactor::{CURRENT_REACTOR, RING_FD_TABLE};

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

// ── Waker data encoding ─────────────────────────────────────────────────────
//
// The 64-bit data pointer encodes:
//   Bits 63-48: core_id (16 bits, supports up to 65535 cores)
//   Bits 47-0:  task_id (48 bits, supports up to 281 trillion tasks)

const TASK_ID_BITS: u64 = 48;
const TASK_ID_MASK: u64 = (1 << TASK_ID_BITS) - 1;

#[inline]
fn encode_waker_data(core_id: usize, task_id: TaskId) -> *const () {
    let val = ((core_id as u64) << TASK_ID_BITS) | (task_id.0 as u64 & TASK_ID_MASK);
    val as *const ()
}

#[inline]
fn decode_waker_data(ptr: *const ()) -> (usize, TaskId) {
    let val = ptr as u64;
    let core_id = (val >> TASK_ID_BITS) as usize;
    let task_id = TaskId((val & TASK_ID_MASK) as usize);
    (core_id, task_id)
}

/// Wake a task, routing to the correct core.
///
/// If we're on the task's home core, push directly to the thread-local queue
/// (zero overhead vs the old implementation). If we're on a different core,
/// send a MSG_RING RemoteWake so the home core picks it up.
fn do_wake(ptr: *const ()) {
    let (home_core, task_id) = decode_waker_data(ptr);
    let current_core = CORE_ID.with(|id| id.get());

    if current_core == home_core {
        // Fast path: same core, direct thread-local push.
        push_wake(task_id);
    } else {
        // Cross-core path: send MSG_RING RemoteWake to the home core.
        // MsgType::RemoteWake = 1
        RING_FD_TABLE.with(|table| {
            let table_ref = table.borrow();
            if let Some(table) = table_ref.as_ref() {
                let target_fd = table.get(home_core);
                CURRENT_REACTOR.with(|reactor| {
                    let mut reactor_ref = reactor.borrow_mut();
                    if let Some(reactor) = reactor_ref.as_mut() {
                        reactor.send_msg(target_fd, 1, task_id.0 as u64);
                    }
                });
            }
        });
    }
}

// ── RawWakerVTable ────────────────────────────────────────────────────────────

/// The vtable is a compile-time constant — one copy for the entire program.
const VTABLE: RawWakerVTable = RawWakerVTable::new(
    // clone: produce an identical RawWaker (no heap allocation — just copy the pointer).
    |ptr| RawWaker::new(ptr, &VTABLE),

    // wake: consumes the waker. Route to correct core.
    |ptr| do_wake(ptr),

    // wake_by_ref: borrows the waker. Identical to wake since no owned resource.
    |ptr| do_wake(ptr),

    // drop: nothing to free — the data is just a usize.
    |_ptr| {},
);

/// Construct a `RawWaker` for the given task on the current core.
fn raw_waker(task_id: TaskId) -> RawWaker {
    let core_id = CORE_ID.with(|id| id.get());
    RawWaker::new(encode_waker_data(core_id, task_id), &VTABLE)
}

/// Create a `Waker` for `task_id` on the current core.
///
/// The waker is safe to use from any core. If woken from the home core,
/// it pushes directly to the thread-local queue (fast path). If woken
/// from a different core, it sends an `IORING_OP_MSG_RING` RemoteWake
/// to the home core.
pub fn create_waker(task_id: TaskId) -> Waker {
    // SAFETY: vtable functions are correct (see above), data is a valid encoded value.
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

    #[test]
    fn encode_decode_roundtrip() {
        let core_id = 42;
        let task_id = TaskId(12345);
        let ptr = encode_waker_data(core_id, task_id);
        let (decoded_core, decoded_task) = decode_waker_data(ptr);
        assert_eq!(decoded_core, core_id);
        assert_eq!(decoded_task, task_id);
    }

    #[test]
    fn encode_decode_max_values() {
        // Max core_id that fits in 16 bits.
        let core_id = 0xFFFF;
        let task_id = TaskId(0x0000_FFFF_FFFF_FFFF); // 48-bit max
        let ptr = encode_waker_data(core_id, task_id);
        let (decoded_core, decoded_task) = decode_waker_data(ptr);
        assert_eq!(decoded_core, core_id);
        assert_eq!(decoded_task, task_id);
    }
}
