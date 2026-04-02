//! Thread-local waker implementation with cross-core support.
//!
//! The waker encodes `(runtime_id, core_id, task_id)` in the data pointer
//! (zero alloc). On wake:
//!   - Same core: fast thread-local push into `PENDING_WAKES`.
//!   - Different core (same runtime): push to `RuntimeShared` wake queue +
//!     signal eventfd.
//!   - External thread: registry lookup by `runtime_id`, then shared queue +
//!     eventfd.
//!
//! This makes `Waker` safe to use from any core or external thread, enabling
//! third-party async channel libraries (flume, tokio::sync, etc.) to work
//! across cores.

use std::cell::UnsafeCell;
use std::collections::VecDeque;
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::task::TaskId;
use crate::CORE_ID;

// ── External wake/spawn support ─────────────────────────────────────────────

/// Send-safe wrapper for raw pointers in cross-core spawn queues.
pub struct SendPtr(pub *mut u8);
// SAFETY: The pointer is a Box::into_raw'd SpawnPayload, transferred
// from one core to another. Only dereferenced on the target core.
unsafe impl Send for SendPtr {}

/// Sentinel value for CORE_ID on non-monterey threads.
const EXTERNAL_SENTINEL: usize = usize::MAX;

/// Wake a task on a target core via the shared wake queue + eventfd.
///
/// Used for both cross-core monterey wakes and external thread wakes.
/// Pushes the task ID to the per-core queue and signals the eventfd.
pub fn external_wake(shared: &crate::shared::RuntimeShared, home_core: usize, task_id: TaskId) {
    shared.external_wakes[home_core]
        .lock()
        .unwrap()
        .push(task_id);
    shared.signal_eventfd(home_core);
}

/// Push a spawn payload to a target core's queue and signal its eventfd.
///
/// Used by `spawn_on` to send tasks cross-core via eventfd instead of MSG_RING.
pub fn external_spawn(shared: &crate::shared::RuntimeShared, target_core: usize, payload: SendPtr) {
    shared.external_spawns[target_core]
        .lock()
        .unwrap()
        .push(payload);
    shared.signal_eventfd(target_core);
}

/// Drain the external wake queue for the given core into thread-local PENDING_WAKES.
pub fn drain_external_wakes(shared: &crate::shared::RuntimeShared, core_id: usize) {
    let wakes: Vec<TaskId> = shared.external_wakes[core_id]
        .lock()
        .unwrap()
        .drain(..)
        .collect();
    for task_id in wakes {
        push_wake(task_id);
    }
}

/// Drain the external spawn queue for the given core.
///
/// Returns spawn payload pointers. Called by the event loop.
pub fn drain_external_spawns(
    shared: &crate::shared::RuntimeShared,
    core_id: usize,
) -> Vec<SendPtr> {
    shared.external_spawns[core_id]
        .lock()
        .unwrap()
        .drain(..)
        .collect()
}

/// Drain the cross-core wake queue for the given core into PENDING_WAKES.
///
/// Called by the event loop on each turn, BEFORE running tasks.
pub fn drain_cross_core_wakes(shared: &crate::shared::RuntimeShared, core_id: usize) {
    let wakes: Vec<TaskId> = shared.cross_core_wakes[core_id]
        .lock()
        .unwrap()
        .drain(..)
        .collect();
    for task_id in wakes {
        push_wake(task_id);
    }
}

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
//   Bits 63-56: runtime_id (8 bits, supports up to 256 runtimes)
//   Bits 55-48: core_id    (8 bits, supports up to 256 cores per runtime)
//   Bits 47-0:  task_id    (48 bits, supports up to 281 trillion tasks)

const TASK_ID_BITS: u64 = 48;
const TASK_ID_MASK: u64 = (1 << TASK_ID_BITS) - 1;
const CORE_BITS: u64 = 8;
const CORE_MASK: u64 = (1 << CORE_BITS) - 1;
const RUNTIME_BITS: u64 = 8;
#[allow(dead_code)]
const RUNTIME_MASK: u64 = (1 << RUNTIME_BITS) - 1;

#[inline]
fn encode_waker_data(runtime_id: u8, core_id: usize, task_id: TaskId) -> *const () {
    debug_assert!(
        core_id <= 0xFF,
        "core_id {core_id} exceeds 8-bit waker encoding limit"
    );
    let val = ((runtime_id as u64) << (CORE_BITS + TASK_ID_BITS))
        | ((core_id as u64 & CORE_MASK) << TASK_ID_BITS)
        | (task_id.0 as u64 & TASK_ID_MASK);
    val as *const ()
}

#[inline]
fn decode_waker_data(ptr: *const ()) -> (u8, usize, TaskId) {
    let val = ptr as u64;
    let runtime_id = (val >> (CORE_BITS + TASK_ID_BITS)) as u8;
    let core_id = ((val >> TASK_ID_BITS) & CORE_MASK) as usize;
    let task_id = TaskId((val & TASK_ID_MASK) as usize);
    (runtime_id, core_id, task_id)
}

/// Wake a task, routing to the correct core.
///
/// If we're on the task's home core, push directly to the thread-local queue
/// (zero overhead). If we're on a different monterey core, use the
/// `CURRENT_RUNTIME` TLS to find the shared state. If we're on an external
/// thread, do a registry lookup by `runtime_id`.
fn do_wake(ptr: *const ()) {
    let (runtime_id, home_core, task_id) = decode_waker_data(ptr);
    let current_core = CORE_ID.with(|id| id.get());

    if current_core == EXTERNAL_SENTINEL {
        // External thread: registry lookup
        if let Some(shared) = crate::shared::get_runtime(runtime_id) {
            if home_core >= shared.core_count {
                tracing::error!(home_core, core_count = shared.core_count,
                    "waker home_core out of bounds — corrupt waker data?");
                return;
            }
            shared.external_wakes[home_core]
                .lock()
                .unwrap()
                .push(task_id);
            shared.signal_eventfd(home_core);
        } else {
            tracing::debug!(runtime_id, "external wake: runtime not found (shutdown?)");
        }
    } else if current_core == home_core {
        // Same core: fast path, direct thread-local push
        push_wake(task_id);
    } else {
        // Cross-core: use CURRENT_RUNTIME TLS
        let ptr = crate::shared::current_shared();
        if !ptr.is_null() {
            let shared = unsafe { &*ptr };
            if home_core >= shared.core_count {
                tracing::error!(home_core, core_count = shared.core_count,
                    "waker home_core out of bounds — corrupt waker data?");
                return;
            }
            shared.external_wakes[home_core]
                .lock()
                .unwrap()
                .push(task_id);
            shared.signal_eventfd(home_core);
            tracing::trace!(
                current_core, home_core, task_id = task_id.0,
                "do_wake: cross-core → external_wakes + eventfd"
            );
        } else {
            tracing::warn!(
                current_core, home_core, task_id = task_id.0,
                "do_wake: CURRENT_RUNTIME null — wake silently dropped!"
            );
        }
    }
}

// ── RawWakerVTable ────────────────────────────────────────────────────────────

/// The vtable is a compile-time constant — one copy for the entire program.
const VTABLE: RawWakerVTable = RawWakerVTable::new(
    // clone: produce an identical RawWaker (no heap allocation — just copy the pointer).
    |ptr| RawWaker::new(ptr, &VTABLE),
    // wake: consumes the waker. Route to correct core.
    do_wake,
    // wake_by_ref: borrows the waker. Identical to wake since no owned resource.
    do_wake,
    // drop: nothing to free — the data is just a usize.
    |_ptr| {},
);

/// Construct a `RawWaker` for the given task on the current core.
fn raw_waker(task_id: TaskId) -> RawWaker {
    let runtime_id = crate::shared::current_runtime_id();
    let core_id = CORE_ID.with(|id| id.get());
    RawWaker::new(encode_waker_data(runtime_id, core_id, task_id), &VTABLE)
}

/// Create a `Waker` for `task_id` on the current core.
///
/// The waker is safe to use from any core or external thread. If woken from
/// the home core, it pushes directly to the thread-local queue (fast path).
/// If woken from a different core or an external thread, it pushes to the
/// shared wake queue and signals the core's eventfd.
pub fn create_waker(task_id: TaskId) -> Waker {
    // SAFETY: vtable functions are correct (see above), data is a valid encoded value.
    unsafe { Waker::from_raw(raw_waker(task_id)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_waker_wake() {
        // Set CORE_ID so do_wake takes the fast path (not external_wake).
        CORE_ID.with(|id| id.set(0));
        // Set up a dummy runtime so current_runtime_id() returns a valid id.
        let shared = std::sync::Arc::new(crate::shared::RuntimeShared::new(1, 0));
        let rid = crate::shared::register_runtime(shared.clone());
        crate::shared::CURRENT_RUNTIME.with(|r| {
            r.set(std::sync::Arc::as_ptr(&shared));
        });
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
        CORE_ID.with(|id| id.set(usize::MAX));
        crate::shared::CURRENT_RUNTIME.with(|r| r.set(std::ptr::null()));
        crate::shared::deregister_runtime(rid);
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
        CORE_ID.with(|id| id.set(0));
        let shared = std::sync::Arc::new(crate::shared::RuntimeShared::new(1, 0));
        let rid = crate::shared::register_runtime(shared.clone());
        crate::shared::CURRENT_RUNTIME.with(|r| {
            r.set(std::sync::Arc::as_ptr(&shared));
        });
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
        CORE_ID.with(|id| id.set(usize::MAX));
        crate::shared::CURRENT_RUNTIME.with(|r| r.set(std::ptr::null()));
        crate::shared::deregister_runtime(rid);
    }

    #[test]
    fn encode_decode_roundtrip() {
        let runtime_id = 5u8;
        let core_id = 42;
        let task_id = TaskId(12345);
        let ptr = encode_waker_data(runtime_id, core_id, task_id);
        let (decoded_rt, decoded_core, decoded_task) = decode_waker_data(ptr);
        assert_eq!(decoded_rt, runtime_id);
        assert_eq!(decoded_core, core_id);
        assert_eq!(decoded_task, task_id);
    }

    #[test]
    fn encode_decode_max_values() {
        // Max runtime_id (8-bit), max core_id (8-bit), max task_id (48-bit).
        let runtime_id = 0xFF;
        let core_id = 0xFF;
        let task_id = TaskId(0x0000_FFFF_FFFF_FFFF); // 48-bit max
        let ptr = encode_waker_data(runtime_id, core_id, task_id);
        let (decoded_rt, decoded_core, decoded_task) = decode_waker_data(ptr);
        assert_eq!(decoded_rt, runtime_id);
        assert_eq!(decoded_core, core_id);
        assert_eq!(decoded_task, task_id);
    }
}
