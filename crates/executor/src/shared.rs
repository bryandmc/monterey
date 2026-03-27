//! Per-runtime shared state, replacing global `OnceLock` arrays.
//!
//! Each runtime creates one `RuntimeShared` and `Arc`-shares it to all core
//! threads. A small global registry (`RUNTIME_REGISTRY`) maps `runtime_id`
//! to the shared state, enabling external threads (e.g., `spawn_blocking`)
//! to find the correct runtime via the waker data.

use std::sync::atomic::{AtomicI32, AtomicPtr, AtomicU8, Ordering};
use std::sync::{Mutex, OnceLock};

use monterey_buffers::ReturnInbox;
use monterey_reactor::RingFdTable;

use crate::task::TaskId;
use crate::waker::SendPtr;

// ── RuntimeShared ────────────────────────────────────────────────────────────

/// Per-runtime shared state accessible by all core threads and external threads.
///
/// Replaces five `static OnceLock<Vec<...>>` globals and the `RING_FD_TABLE`
/// thread-local. Each runtime creates one, `Arc`-shares it to all cores.
pub struct RuntimeShared {
    /// Per-core eventfd raw fds for wake signaling.
    pub eventfds: Vec<AtomicI32>,
    /// Per-core wake queues: external/cross-core threads push task IDs here.
    pub external_wakes: Vec<Mutex<Vec<TaskId>>>,
    /// Per-core spawn queues: cross-core spawn payloads.
    pub external_spawns: Vec<Mutex<Vec<SendPtr>>>,
    /// Per-core cross-core wake queues (monterey core → monterey core).
    pub cross_core_wakes: Vec<Mutex<Vec<TaskId>>>,
    /// Per-core return inboxes for leased buffers.
    pub return_inboxes: Vec<AtomicPtr<ReturnInbox>>,
    /// Ring fd table for MSG_RING and CLONE_BUFFERS.
    pub ring_fd_table: RingFdTable,
    /// Unique ID for this runtime (index into `RUNTIME_REGISTRY`).
    /// AtomicU8 so `register_runtime` can set the real slot ID after creation.
    pub runtime_id: AtomicU8,
    /// Number of cores in this runtime.
    pub core_count: usize,
}

// SAFETY: All fields use atomic types or Mutex for concurrent access.
// The struct is designed for cross-thread sharing via Arc.
unsafe impl Send for RuntimeShared {}
unsafe impl Sync for RuntimeShared {}

impl RuntimeShared {
    /// Create a new RuntimeShared for a runtime with `core_count` cores.
    pub fn new(core_count: usize, runtime_id: u8) -> Self {
        Self {
            eventfds: (0..core_count).map(|_| AtomicI32::new(-1)).collect(),
            external_wakes: (0..core_count).map(|_| Mutex::new(Vec::new())).collect(),
            external_spawns: (0..core_count).map(|_| Mutex::new(Vec::new())).collect(),
            cross_core_wakes: (0..core_count).map(|_| Mutex::new(Vec::new())).collect(),
            return_inboxes: (0..core_count)
                .map(|_| AtomicPtr::new(std::ptr::null_mut()))
                .collect(),
            ring_fd_table: RingFdTable::new(core_count),
            runtime_id: AtomicU8::new(runtime_id),
            core_count,
        }
    }

    /// Signal a core's eventfd to wake its event loop.
    pub fn signal_eventfd(&self, core_id: usize) {
        let fd = self.eventfds[core_id].load(Ordering::Acquire);
        if fd >= 0 {
            let val: u64 = 1;
            unsafe {
                libc::write(fd, &val as *const u64 as *const libc::c_void, 8);
            }
        }
    }
}

// ── Thread-local current runtime ─────────────────────────────────────────────

thread_local! {
    /// Pointer to the current core's `RuntimeShared`. Set during core init,
    /// cleared at teardown. Used by the waker fast path and drain functions.
    pub static CURRENT_RUNTIME: std::cell::Cell<*const RuntimeShared> =
        const { std::cell::Cell::new(std::ptr::null()) };
}

/// Get the current runtime's shared state, if on a monterey core thread.
#[inline]
pub fn current_shared() -> *const RuntimeShared {
    CURRENT_RUNTIME.with(|r| r.get())
}

/// Get the runtime_id for the current core thread. Returns 0 if not on a core.
#[inline]
pub fn current_runtime_id() -> u8 {
    let ptr = current_shared();
    if ptr.is_null() {
        0
    } else {
        unsafe { (*ptr).runtime_id.load(Ordering::Relaxed) }
    }
}

// ── Global runtime registry ─────────────────────────────────────────────────

const MAX_RUNTIMES: usize = 256;

/// Next runtime ID to try when registering.
static NEXT_RUNTIME_ID: AtomicU8 = AtomicU8::new(0);

/// Global registry mapping `runtime_id` → `*const RuntimeShared`.
///
/// This is the ONLY global state in the system. External threads use it
/// to find the correct runtime when processing waker callbacks.
///
/// Entries are `Arc::into_raw()` pointers. Registration increments the Arc
/// refcount; deregistration decrements it via `Arc::from_raw()`.
static RUNTIME_REGISTRY: OnceLock<[AtomicPtr<RuntimeShared>; MAX_RUNTIMES]> = OnceLock::new();

fn registry() -> &'static [AtomicPtr<RuntimeShared>; MAX_RUNTIMES] {
    RUNTIME_REGISTRY.get_or_init(|| {
        // Can't use array::from_fn in const context, so build manually.
        // SAFETY: AtomicPtr<T> has the same layout as *mut T.
        // We initialize all entries to null.
        let mut arr: [std::mem::MaybeUninit<AtomicPtr<RuntimeShared>>; MAX_RUNTIMES] =
            unsafe { std::mem::MaybeUninit::uninit().assume_init() };
        for slot in arr.iter_mut() {
            slot.write(AtomicPtr::new(std::ptr::null_mut()));
        }
        unsafe { std::mem::transmute(arr) }
    })
}

/// Register a runtime in the global registry. Returns the assigned `runtime_id`.
///
/// The Arc's refcount is incremented (via `Arc::into_raw`). Call
/// `deregister_runtime` on shutdown to release it.
///
/// # Panics
/// Panics if all 256 slots are occupied.
pub fn register_runtime(shared: std::sync::Arc<RuntimeShared>) -> u8 {
    let reg = registry();
    let start = NEXT_RUNTIME_ID.fetch_add(1, Ordering::Relaxed);

    for offset in 0..MAX_RUNTIMES {
        let id = ((start as usize + offset) % MAX_RUNTIMES) as u8;
        let slot = &reg[id as usize];
        let ptr = std::sync::Arc::into_raw(shared.clone()) as *mut RuntimeShared;

        // CAS null → our pointer. If the slot is occupied, undo the into_raw.
        if slot
            .compare_exchange(
                std::ptr::null_mut(),
                ptr,
                Ordering::AcqRel,
                Ordering::Relaxed,
            )
            .is_ok()
        {
            // Set the runtime_id to match the actual registry slot.
            shared.runtime_id.store(id, Ordering::Relaxed);
            return id;
        }
        // Slot was occupied — drop the extra Arc ref we created.
        unsafe {
            std::sync::Arc::from_raw(ptr);
        }
    }
    panic!("monterey: all 256 runtime registry slots are occupied");
}

/// Deregister a runtime from the global registry, releasing the Arc.
pub fn deregister_runtime(runtime_id: u8) {
    let reg = registry();
    let ptr = reg[runtime_id as usize].swap(std::ptr::null_mut(), Ordering::AcqRel);
    if !ptr.is_null() {
        // Drop the Arc reference that was stored by register_runtime.
        unsafe {
            std::sync::Arc::from_raw(ptr);
        }
    }
}

/// Look up a runtime by ID. Returns `None` if the ID is invalid or the
/// runtime has been deregistered.
///
/// The returned reference is valid as long as any Arc<RuntimeShared> exists
/// (core threads hold Arc clones, so the runtime stays alive until all
/// cores have shut down).
#[inline]
pub fn get_runtime(runtime_id: u8) -> Option<&'static RuntimeShared> {
    let reg = registry();
    let ptr = reg[runtime_id as usize].load(Ordering::Acquire);
    if ptr.is_null() {
        None
    } else {
        // SAFETY: ptr was stored via Arc::into_raw and the Arc is alive
        // (core threads hold clones). The reference is valid until
        // deregister_runtime drops the last Arc.
        Some(unsafe { &*ptr })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn register_deregister() {
        let shared = Arc::new(RuntimeShared::new(2, 0));
        let id = register_runtime(shared.clone());
        assert!(get_runtime(id).is_some());
        assert_eq!(get_runtime(id).unwrap().core_count, 2);

        deregister_runtime(id);
        assert!(get_runtime(id).is_none());
    }

    #[test]
    fn multiple_runtimes() {
        let s1 = Arc::new(RuntimeShared::new(1, 0));
        let s2 = Arc::new(RuntimeShared::new(4, 0));

        let id1 = register_runtime(s1.clone());
        let id2 = register_runtime(s2.clone());
        assert_ne!(id1, id2);

        assert_eq!(get_runtime(id1).unwrap().core_count, 1);
        assert_eq!(get_runtime(id2).unwrap().core_count, 4);

        deregister_runtime(id1);
        deregister_runtime(id2);
    }

    #[test]
    fn signal_eventfd_negative_fd_is_noop() {
        let shared = RuntimeShared::new(1, 0);
        // fd is -1 by default — should not crash
        shared.signal_eventfd(0);
    }
}
