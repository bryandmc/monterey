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
use std::sync::{Mutex, OnceLock};
use std::task::{RawWaker, RawWakerVTable, Waker};

use crate::task::TaskId;
use crate::CORE_ID;


// ── External wake support ────────────────────────────────────────────────────
//
// Allows non-monterey OS threads (e.g. spawn_blocking threads) to wake
// monterey tasks. Each core has an eventfd + a shared wake queue. External
// threads push to the queue and write to the eventfd; the core's eventfd
// reader task drains the queue into the thread-local PENDING_WAKES.

/// Maximum number of cores supported for external wake arrays.
const MAX_CORES: usize = 256;

/// Per-core eventfd raw fds. Written by external threads via `libc::write()`.
/// Pre-allocated for MAX_CORES; each core fills its slot during init.
pub static WAKE_EVENTFDS: OnceLock<Vec<std::sync::atomic::AtomicI32>> = OnceLock::new();

/// Per-core return inboxes for leased buffers. Each core creates its ReturnInbox
/// during init and publishes a pointer here. Remote cores push buffer indices
/// to return them; the owning core drains in the event loop.
pub static RETURN_INBOXES: OnceLock<Vec<std::sync::atomic::AtomicPtr<monterey_buffers::ReturnInbox>>> = OnceLock::new();

/// Per-core queue of task IDs pushed by external threads.
pub static EXTERNAL_WAKES: OnceLock<Vec<Mutex<Vec<TaskId>>>> = OnceLock::new();

/// Send-safe wrapper for raw pointers in cross-core spawn queues.
pub struct SendPtr(pub *mut u8);
// SAFETY: The pointer is a Box::into_raw'd SpawnPayload, transferred
// from one core to another. Only dereferenced on the target core.
unsafe impl Send for SendPtr {}

/// Per-core queue of spawn payloads sent via eventfd (replaces MSG_RING for spawn_on).
pub static EXTERNAL_SPAWNS: OnceLock<Vec<Mutex<Vec<SendPtr>>>> = OnceLock::new();

/// Initialize the external and cross-core wake arrays (idempotent).
pub fn init_external_wake_arrays() {
    WAKE_EVENTFDS.get_or_init(|| {
        (0..MAX_CORES)
            .map(|_| std::sync::atomic::AtomicI32::new(-1))
            .collect()
    });
    EXTERNAL_WAKES.get_or_init(|| (0..MAX_CORES).map(|_| Mutex::new(Vec::new())).collect());
    EXTERNAL_SPAWNS.get_or_init(|| (0..MAX_CORES).map(|_| Mutex::new(Vec::new())).collect());
    RETURN_INBOXES.get_or_init(|| {
        (0..MAX_CORES)
            .map(|_| std::sync::atomic::AtomicPtr::new(std::ptr::null_mut()))
            .collect()
    });
    init_cross_core_wake_arrays();
}

/// Per-core queue of task IDs pushed by OTHER monterey cores.
/// Drained directly by the event loop (not by an async task).
pub static CROSS_CORE_WAKES: OnceLock<Vec<Mutex<Vec<TaskId>>>> = OnceLock::new();

/// Initialize cross-core wake arrays (called alongside init_external_wake_arrays).
pub fn init_cross_core_wake_arrays() {
    CROSS_CORE_WAKES
        .get_or_init(|| (0..MAX_CORES).map(|_| Mutex::new(Vec::new())).collect());
}

/// Wake a task on a different monterey core.
///
/// Pushes to the target core's cross-core wake queue and signals its eventfd.
/// The event loop drains this queue on each turn (no async task needed).
fn cross_core_wake(home_core: usize, task_id: TaskId) {
    if let Some(queues) = CROSS_CORE_WAKES.get() {
        queues[home_core].lock().unwrap().push(task_id);
    }
    // Signal the target core's eventfd to break submit_and_wait.
    if let Some(fds) = WAKE_EVENTFDS.get() {
        let fd = fds[home_core].load(std::sync::atomic::Ordering::Acquire);
        if fd >= 0 {
            let val: u64 = 1;
            unsafe {
                libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
            }
        }
    }
}

/// Drain the cross-core wake queue for the given core into PENDING_WAKES.
///
/// Called by the event loop on each turn, BEFORE running tasks.
pub fn drain_cross_core_wakes(core_id: usize) {
    if let Some(queues) = CROSS_CORE_WAKES.get() {
        let wakes: Vec<TaskId> = queues[core_id].lock().unwrap().drain(..).collect();
        for task_id in wakes {
            push_wake(task_id);
        }
    }
}

/// Push a spawn payload to a target core's queue and signal its eventfd.
///
/// Used by `spawn_on` to send tasks cross-core via eventfd instead of MSG_RING.
pub fn external_spawn(target_core: usize, payload: SendPtr) {
    if let Some(queues) = EXTERNAL_SPAWNS.get() {
        queues[target_core].lock().unwrap().push(payload);
    }
    // Signal eventfd to wake the target core's event loop.
    if let Some(fds) = WAKE_EVENTFDS.get() {
        let fd = fds[target_core].load(std::sync::atomic::Ordering::Acquire);
        if fd >= 0 {
            let val: u64 = 1;
            unsafe {
                libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
            }
        }
    }
}

/// Drain the external spawn queue for the given core.
///
/// Returns spawn payload pointers. Called by the event loop.
pub fn drain_external_spawns(core_id: usize) -> Vec<SendPtr> {
    if let Some(queues) = EXTERNAL_SPAWNS.get() {
        queues[core_id].lock().unwrap().drain(..).collect()
    } else {
        Vec::new()
    }
}

/// Publish this core's ReturnInbox pointer into the global array.
///
/// Called during core init after the ReturnInbox is allocated.
/// The inbox must live for the entire runtime duration ('static).
pub fn publish_return_inbox(core_id: usize, inbox: *mut monterey_buffers::ReturnInbox) {
    if let Some(inboxes) = RETURN_INBOXES.get() {
        inboxes[core_id].store(inbox, std::sync::atomic::Ordering::Release);
    }
}

/// Get the ReturnInbox pointer for a given core.
///
/// Returns `null` if the core hasn't initialized yet or doesn't exist.
pub fn return_inbox_for(core_id: usize) -> *const monterey_buffers::ReturnInbox {
    if let Some(inboxes) = RETURN_INBOXES.get() {
        inboxes[core_id].load(std::sync::atomic::Ordering::Acquire)
    } else {
        std::ptr::null()
    }
}

/// Sentinel value for CORE_ID on non-monterey threads.
const EXTERNAL_SENTINEL: usize = usize::MAX;

/// Wake a task on a target core via the shared wake queue + eventfd.
///
/// Used for both cross-core monterey wakes and external thread wakes.
/// Pushes the task ID to the per-core queue and signals the eventfd.
pub fn external_wake(home_core: usize, task_id: TaskId) {
    if let Some(queues) = EXTERNAL_WAKES.get() {
        queues[home_core].lock().unwrap().push(task_id);
    }
    if let Some(fds) = WAKE_EVENTFDS.get() {
        let fd = fds[home_core].load(std::sync::atomic::Ordering::Acquire);
        if fd >= 0 {
            let val: u64 = 1;
            unsafe {
                libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
            }
        }
    }
}

/// Check if there are pending external wakes for the given core (non-blocking).
pub fn has_external_wakes(core_id: usize) -> bool {
    if let Some(queues) = EXTERNAL_WAKES.get() {
        !queues[core_id].lock().unwrap().is_empty()
    } else {
        false
    }
}

/// Drain the external wake queue for the given core into thread-local PENDING_WAKES.
pub fn drain_external_wakes(core_id: usize) {
    if let Some(queues) = EXTERNAL_WAKES.get() {
        let wakes: Vec<TaskId> = queues[core_id].lock().unwrap().drain(..).collect();
        for task_id in wakes {
            push_wake(task_id);
        }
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
//   Bits 63-48: core_id (16 bits, supports up to 65535 cores)
//   Bits 47-0:  task_id (48 bits, supports up to 281 trillion tasks)

const TASK_ID_BITS: u64 = 48;
const TASK_ID_MASK: u64 = (1 << TASK_ID_BITS) - 1;

#[inline]
fn encode_waker_data(core_id: usize, task_id: TaskId) -> *const () {
    debug_assert!(
        core_id <= 0xFFFF,
        "core_id {core_id} exceeds 16-bit waker encoding limit"
    );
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

    if current_core == EXTERNAL_SENTINEL {
        // External thread (spawn_blocking, etc.): shared queue + eventfd signal.
        external_wake(home_core, task_id);
    } else if current_core == home_core {
        // Fast path: same core, direct thread-local push.
        push_wake(task_id);
    } else {
        // Cross-core path: push to shared wake queue + signal eventfd.
        // The event loop detects the eventfd read completion, drains the
        // queue, and re-arms the read. ~100-200ns vs ~600ns for MSG_RING.
        external_wake(home_core, task_id);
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
        // Set CORE_ID so do_wake takes the fast path (not external_wake).
        CORE_ID.with(|id| id.set(0));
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
