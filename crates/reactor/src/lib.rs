//! io_uring reactor for the monterey runtime.
//!
//! The reactor owns one or two `io_uring` instances per core:
//! - **Main ring**: handles NVMe passthrough, network, timers.
//! - **IOPOLL ring** (optional): dedicated to O_DIRECT file I/O with kernel-polled completions.

#![allow(clippy::missing_safety_doc)]

pub mod chain;
pub mod cqe;
pub mod io;
pub mod registered;
pub mod ring;
pub mod sqe;
pub mod submit;

pub use chain::{submit_linked_chain, ChainError, ChainFuture, LinkedChain};
pub use cqe::{
    decode_user_data, encode_user_data, CompletionSlab, OpType, RawCqe, SlotId, TimespecIdx,
};
pub use io::write_fixed;
pub use io_uring::types::Timespec;
pub use registered::{FixedFd, FixedFileTable};
pub use ring::{
    instant_to_timespec, IoPollConfig, IoStrategy, NapiConfig, Reactor, RingConfig, RingFdTable,
    SqPollConfig,
};
pub use submit::{check_io_result, submit_sqe, MultiCompletion, YieldOnCompletion};

use std::cell::{Cell, UnsafeCell};
use std::rc::Rc;

/// Callback for XDP busy-poll mode. Returns `true` if work was done.
pub type XdpPollFn = Box<dyn FnMut() -> bool>;

use monterey_buffers::{BufferPool, ProvidedBufRing, SharedWaitingPool, WaitingBufferPool};

// ── CoreContext ──────────────────────────────────────────────────────────────

/// Per-core context holding the reactor, provided ring, and waiting pool.
///
/// Replaces three separate thread-locals (`CURRENT_REACTOR`,
/// `CURRENT_PROVIDED_RING`, `CURRENT_WAITING_POOL`) with a single raw
/// pointer, eliminating ~10-20 ns of RefCell+Option overhead per I/O op
/// (3 TLS lookups + 3 RefCell borrows → 1 TLS lookup + raw pointer deref).
///
/// # Safety
///
/// Single-threaded per core (!Send). The event loop releases the reactor
/// before `run_ready()`, and tasks complete before the next event loop
/// iteration, so no aliased &mut can occur.
pub struct CoreContext {
    pub reactor: UnsafeCell<Reactor>,
    pub provided_ring: Rc<ProvidedBufRing>,
    /// Fixed buffer pools, indexed by `PoolId`. Pool 0 is the default (large).
    pub waiting_pools: Vec<SharedWaitingPool>,
    /// XDP busy-poll callbacks — drained every event loop turn.
    pub xdp_poll_fns: UnsafeCell<Vec<XdpPollFn>>,
    /// Cooperative preemption flag. Set by the executor when the wall-clock
    /// budget or queue budget is exceeded; checked by `yield_if_needed()`.
    /// Lives here (not in its own TLS) so it's accessed through the same
    /// `CORE_CTX` pointer as everything else.
    pub need_preempt: Cell<bool>,
    /// Deferred cleanup callbacks — double-buffered for safe timing.
    ///
    /// Callbacks pushed to `deferred_pending` during event loop iteration N
    /// are moved to `deferred_ready` at the start of iteration N+1, then
    /// drained after CQE processing. This guarantees at least one full
    /// submit+wait cycle has passed (so any cancel SQE has been flushed
    /// and the corresponding -ECANCELED CQE has been processed by the kernel).
    deferred_ready: UnsafeCell<Vec<Box<dyn FnOnce()>>>,
    deferred_pending: UnsafeCell<Vec<Box<dyn FnOnce()>>>,
}

impl CoreContext {
    /// Create a new CoreContext from its components.
    pub fn new(
        reactor: Reactor,
        provided_ring: Rc<ProvidedBufRing>,
        waiting_pools: Vec<SharedWaitingPool>,
    ) -> Self {
        Self {
            reactor: UnsafeCell::new(reactor),
            provided_ring,
            waiting_pools,
            xdp_poll_fns: UnsafeCell::new(Vec::new()),
            need_preempt: Cell::new(false),
            deferred_ready: UnsafeCell::new(Vec::new()),
            deferred_pending: UnsafeCell::new(Vec::new()),
        }
    }
}

thread_local! {
    /// Single consolidated thread-local for per-core context.
    /// Set via `install_core_context()`, cleared via `take_core_context()`.
    static CORE_CTX: Cell<*mut CoreContext> = const { Cell::new(std::ptr::null_mut()) };
}

// RING_FD_TABLE thread-local removed — ring fd table now lives in
// RuntimeShared (monterey_executor::shared::RuntimeShared).

// ── Install / Take ──────────────────────────────────────────────────────────

/// Install a `CoreContext` into the thread-local. Called once during core init.
///
/// Returns a raw pointer for direct event-loop use (avoids TLS lookups in
/// the hot loop).
pub fn install_core_context(ctx: Box<CoreContext>) -> *mut CoreContext {
    let ptr = Box::into_raw(ctx);
    CORE_CTX.with(|c| c.set(ptr));
    ptr
}

/// Take the `CoreContext` back from the thread-local for controlled teardown.
///
/// Returns `None` if the context was never installed or already taken.
pub fn take_core_context() -> Option<Box<CoreContext>> {
    CORE_CTX.with(|c| {
        let ptr = c.replace(std::ptr::null_mut());
        if ptr.is_null() {
            None
        } else {
            // SAFETY: ptr was created by Box::into_raw in install_core_context.
            Some(unsafe { Box::from_raw(ptr) })
        }
    })
}

// ── Accessor functions ──────────────────────────────────────────────────────

/// Access the reactor mutably. Replaces `CURRENT_REACTOR.with(|r| r.borrow_mut()...)`.
///
/// # Panics
/// Panics if called outside a monterey core thread.
#[inline]
pub fn with_reactor_mut<R>(f: impl FnOnce(&mut Reactor) -> R) -> R {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "with_reactor_mut: not on a monterey core thread"
        );
        // SAFETY: single-threaded, no aliased &mut — event loop releases before run_ready().
        let reactor = unsafe { &mut *(*ptr).reactor.get() };
        f(reactor)
    })
}

/// Access the reactor immutably. Replaces `CURRENT_REACTOR.with(|r| r.borrow()...)`.
///
/// # Panics
/// Panics if called outside a monterey core thread.
#[inline]
pub fn with_reactor<R>(f: impl FnOnce(&Reactor) -> R) -> R {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "with_reactor: not on a monterey core thread"
        );
        // SAFETY: single-threaded.
        let reactor = unsafe { &*(*ptr).reactor.get() };
        f(reactor)
    })
}

/// Try to access the reactor mutably, returning `None` if the context is not
/// installed. Used in Drop impls where the runtime may be shutting down.
#[inline]
pub fn try_with_reactor_mut<R>(f: impl FnOnce(&mut Reactor) -> R) -> Option<R> {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if ptr.is_null() {
            None
        } else {
            // SAFETY: single-threaded.
            let reactor = unsafe { &mut *(*ptr).reactor.get() };
            Some(f(reactor))
        }
    })
}

/// Get the current core's provided buffer ring.
///
/// # Panics
/// Panics if called outside a monterey core thread.
#[inline]
pub fn current_provided_ring() -> Rc<ProvidedBufRing> {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "current_provided_ring: not on a monterey core thread"
        );
        // SAFETY: single-threaded, ptr is valid.
        unsafe { (*ptr).provided_ring.clone() }
    })
}

/// Get a waiting pool by `PoolId`.
///
/// # Panics
/// Panics if called outside a monterey core thread or if the pool ID is out of range.
#[inline]
pub fn waiting_pool(id: monterey_buffers::PoolId) -> SharedWaitingPool {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "waiting_pool: not on a monterey core thread"
        );
        // SAFETY: single-threaded, ptr is valid.
        unsafe { (&(*ptr).waiting_pools)[id.0 as usize].clone() }
    })
}

/// Acquire a buffer from the default pool (`DEFAULT_POOL`), suspending if exhausted.
#[inline]
pub fn acquire_buf() -> monterey_buffers::AcquireFuture {
    acquire_from(monterey_buffers::DEFAULT_POOL)
}

/// Acquire a buffer from the given pool, suspending if exhausted.
#[inline]
pub fn acquire_from(id: monterey_buffers::PoolId) -> monterey_buffers::AcquireFuture {
    WaitingBufferPool::acquire_async(waiting_pool(id))
}

/// Try to acquire a buffer from the given pool without suspending.
///
/// Returns `None` if the pool is exhausted. Useful for fallback patterns
/// that should not deadlock when a pool runs dry.
#[inline]
pub fn try_acquire_from(id: monterey_buffers::PoolId) -> Option<monterey_buffers::FixedBuf> {
    monterey_buffers::try_acquire_buf(&waiting_pool(id))
}

/// Returns `(available, capacity)` for a buffer pool.
///
/// Provides a quick snapshot of pool utilization without requiring manual
/// `waiting_pool().borrow()` gymnastics.
#[inline]
pub fn pool_stats(id: monterey_buffers::PoolId) -> (usize, usize) {
    let pool = waiting_pool(id);
    let p = pool.borrow();
    (p.available(), p.capacity())
}

/// Access the reactor mutably via a raw pointer (for the event loop hot path).
///
/// Skips the TLS lookup entirely when the pointer is already cached.
///
/// # Safety
/// `ptr` must be a valid `*mut CoreContext` from `install_core_context()`.
/// Caller must ensure no aliased &mut exists.
#[inline]
pub unsafe fn reactor_from_ptr(ptr: *mut CoreContext) -> &'static mut Reactor {
    &mut *(*ptr).reactor.get()
}

/// Access the reactor immutably via a raw pointer.
///
/// # Safety
/// `ptr` must be a valid `*mut CoreContext` from `install_core_context()`.
#[inline]
pub unsafe fn reactor_ref_from_ptr(ptr: *mut CoreContext) -> &'static Reactor {
    &*(*ptr).reactor.get()
}

/// Register an XDP busy-poll callback on the current core.
///
/// The callback is invoked every event loop turn and should return `true`
/// if it performed any work (used to avoid blocking when XDP is active).
pub fn register_xdp_poll_fn(f: XdpPollFn) {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "register_xdp_poll_fn: not on a monterey core thread"
        );
        // SAFETY: single-threaded, no concurrent access.
        unsafe { (*(*ptr).xdp_poll_fns.get()).push(f) };
    })
}

/// Check whether any XDP busy-poll callbacks are registered on the current core.
pub fn has_xdp_pollers() -> bool {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if ptr.is_null() {
            return false;
        }
        // SAFETY: single-threaded.
        unsafe { !(*(*ptr).xdp_poll_fns.get()).is_empty() }
    })
}

/// Access XDP poll functions via a raw CoreContext pointer.
///
/// # Safety
/// `ptr` must be a valid `*mut CoreContext`.
#[inline]
pub unsafe fn xdp_poll_fns_from_ptr(ptr: *mut CoreContext) -> &'static mut Vec<XdpPollFn> {
    &mut *(*ptr).xdp_poll_fns.get()
}

/// Queue a cleanup callback to run after the next CQE dispatch cycle.
///
/// Used to defer resource release (e.g., MsgPool entries) until the kernel
/// has finished with the memory. The callback runs after at least one full
/// event loop iteration (submit → wait → CQE dispatch) has elapsed.
///
/// No-op if called outside a monterey core thread (e.g., during shutdown).
pub fn defer_cleanup(f: impl FnOnce() + 'static) {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if ptr.is_null() {
            return;
        }
        // SAFETY: single-threaded, no concurrent access.
        unsafe { (*(*ptr).deferred_pending.get()).push(Box::new(f)) };
    })
}

/// Rotate and drain deferred cleanup callbacks.
///
/// Called once per event loop iteration, after CQE processing.
/// Drains callbacks that were pending from the previous iteration
/// (guaranteed safe: their cancel SQEs have been flushed and -ECANCELED
/// CQEs processed), then rotates so current pending becomes next ready.
///
/// # Safety
/// `ptr` must be a valid `*mut CoreContext`.
pub unsafe fn drain_deferred_cleanup(ptr: *mut CoreContext) {
    // Drain the ready buffer (callbacks from the previous iteration).
    let ready = &mut *(*ptr).deferred_ready.get();
    for f in ready.drain(..) {
        f();
    }
    // Rotate: pending → ready for the next iteration.
    let pending = &mut *(*ptr).deferred_pending.get();
    std::mem::swap(ready, pending);
}

// ── I/O priority ──────────────────────────────────────────────────────────

/// Set the I/O priority for SQEs submitted by the currently-executing task.
///
/// Called by the executor before polling each task. The reactor's `push_sqe()`
/// reads this to stamp SQEs with the active queue's ioprio.
///
/// Uses the CoreContext raw pointer (no TLS lookup) when possible.
#[inline]
pub fn set_current_io_priority(ioprio: u16) {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if !ptr.is_null() {
            // SAFETY: single-threaded, we only write to the reactor's field.
            unsafe {
                (*(*ptr).reactor.get()).current_io_priority = ioprio;
            }
        }
    })
}

/// Get the current I/O priority (for testing/debugging).
#[inline]
pub fn current_io_priority() -> u16 {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if ptr.is_null() {
            0
        } else {
            unsafe { (*(*ptr).reactor.get()).current_io_priority }
        }
    })
}

// ── Preemption flag ──────────────────────────────────────────────────────

/// Set the cooperative preemption flag for the current core.
///
/// Called by the executor when the wall-clock budget or queue budget is
/// exceeded. Checked by `yield_if_needed()`.
#[inline]
pub fn set_need_preempt(val: bool) {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if !ptr.is_null() {
            // SAFETY: single-threaded, ptr is valid.
            unsafe { (*ptr).need_preempt.set(val) };
        }
    })
}

/// Check whether preemption has been requested for the current core.
#[inline]
pub fn need_preempt() -> bool {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        if ptr.is_null() {
            false
        } else {
            // SAFETY: single-threaded, ptr is valid.
            unsafe { (*ptr).need_preempt.get() }
        }
    })
}

/// Set the preemption flag via a raw CoreContext pointer (event loop fast path).
///
/// # Safety
/// `ptr` must be a valid `*mut CoreContext`.
#[inline]
pub unsafe fn set_need_preempt_ptr(ptr: *mut CoreContext, val: bool) {
    (*ptr).need_preempt.set(val);
}

// ── Remote buffer slot management ──────────────────────────────────────────

/// Per-core bitmap tracking free/used slots for cross-core buffer transfers.
/// Max capacity: 128 x u64 = 8192 slots. Actual usable count set at init.
struct RemoteSlotBitmap {
    bits: [u64; 128],
    base_index: u16,
    /// Number of usable slots (may be less than 8192 due to kernel limits).
    count: u16,
}

impl RemoteSlotBitmap {
    fn new(base_index: u16, count: usize) -> Self {
        let count = count.min(8192);
        let mut bits = [0u64; 128];
        // Set only the first `count` bits to 1 (free).
        let full_words = count / 64;
        let remaining = count % 64;
        for word in bits.iter_mut().take(full_words) {
            *word = u64::MAX;
        }
        if remaining > 0 && full_words < 128 {
            bits[full_words] = (1u64 << remaining) - 1;
        }
        Self {
            bits,
            base_index,
            count: count as u16,
        }
    }

    fn alloc(&mut self) -> Option<u16> {
        for (word_idx, word) in self.bits.iter_mut().enumerate() {
            if *word != 0 {
                let bit = word.trailing_zeros() as usize;
                *word &= !(1u64 << bit);
                return Some(self.base_index + (word_idx * 64 + bit) as u16);
            }
        }
        None
    }

    fn free(&mut self, index: u16) {
        let local = (index - self.base_index) as usize;
        let word_idx = local / 64;
        let bit = local % 64;
        self.bits[word_idx] |= 1u64 << bit;
    }
}

thread_local! {
    static REMOTE_SLOTS: std::cell::RefCell<Option<RemoteSlotBitmap>> =
        const { std::cell::RefCell::new(None) };
}

/// Initialize the remote buffer slot bitmap for this core.
/// Called during core init with the base index and count of reserved remote slots.
pub fn install_remote_slots(base_index: u16, count: usize) {
    REMOTE_SLOTS.with(|s| {
        *s.borrow_mut() = Some(RemoteSlotBitmap::new(base_index, count));
    });
}

/// Allocate a remote buffer slot from this core's bitmap.
/// Returns `None` if all slots are occupied.
pub fn alloc_remote_slot() -> Option<u16> {
    REMOTE_SLOTS.with(|s| s.borrow_mut().as_mut().and_then(|bm| bm.alloc()))
}

/// Returns (in_use, total) counts for remote buffer slots on this core.
pub fn remote_slot_usage() -> (usize, usize) {
    REMOTE_SLOTS.with(|s| {
        if let Some(ref bm) = *s.borrow() {
            let total = bm.count as usize;
            let free: usize = bm.bits.iter().map(|w| w.count_ones() as usize).sum();
            (total - free, total)
        } else {
            (0, 0)
        }
    })
}

/// Release a buffer back to its owning pool based on the registered buffer index.
///
/// Iterates the waiting pools to find which one owns the given index and
/// releases back to it. Called by the event loop when draining the return inbox.
///
/// # Panics
/// Panics if called outside a monterey core thread or if the index doesn't
/// belong to any pool.
pub fn release_to_pool_by_index(index: u16) {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "release_to_pool_by_index: not on a monterey core thread"
        );
        // SAFETY: single-threaded, ptr is valid.
        let pools = unsafe { &(*ptr).waiting_pools };
        for pool in pools {
            let p = pool.borrow();
            // The inner FixedBufferPool knows its own index range.
            if p.owns_index(index) {
                drop(p);
                pool.borrow_mut().release(index);
                return;
            }
        }
        tracing::warn!(index, "returned buffer index does not belong to any pool");
    })
}

/// Free a remote buffer slot back to this core's bitmap.
pub fn free_remote_slot(index: u16) {
    REMOTE_SLOTS.with(|s| {
        if let Some(ref mut bm) = *s.borrow_mut() {
            bm.free(index);
        }
    });
}
