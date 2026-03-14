//! io_uring reactor for the monterey runtime.
//!
//! The reactor owns one or two `io_uring` instances per core:
//! - **Main ring**: handles NVMe passthrough, network, timers, cross-core MSG_RING.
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
pub use io_uring::types::Timespec;
pub use registered::{FixedFd, FixedFileTable};
pub use ring::{
    instant_to_timespec, IoPollConfig, IoStrategy, NapiConfig, Reactor, RingConfig, RingFdTable,
    SqPollConfig,
};
pub use io::write_fixed;
pub use submit::{check_io_result, submit_sqe, MultiCompletion, YieldOnCompletion};

use std::cell::{Cell, UnsafeCell};
use std::rc::Rc;

/// Callback for XDP busy-poll mode. Returns `true` if work was done.
pub type XdpPollFn = Box<dyn FnMut() -> bool>;

use monterey_buffers::{
    fixed::FixedBufferPool, ProvidedBufRing, SharedBufferPool, SharedWaitingPool, WaitingBufferPool,
};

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
    pub waiting_pool: SharedWaitingPool,
    /// XDP busy-poll callbacks — drained every event loop turn.
    pub xdp_poll_fns: UnsafeCell<Vec<XdpPollFn>>,
    /// Cooperative preemption flag. Set by the executor when the wall-clock
    /// budget or queue budget is exceeded; checked by `yield_if_needed()`.
    /// Lives here (not in its own TLS) so it's accessed through the same
    /// `CORE_CTX` pointer as everything else.
    pub need_preempt: Cell<bool>,
}

impl CoreContext {
    /// Create a new CoreContext from its components.
    pub fn new(
        reactor: Reactor,
        provided_ring: Rc<ProvidedBufRing>,
        waiting_pool: SharedWaitingPool,
    ) -> Self {
        Self {
            reactor: UnsafeCell::new(reactor),
            provided_ring,
            waiting_pool,
            xdp_poll_fns: UnsafeCell::new(Vec::new()),
            need_preempt: Cell::new(false),
        }
    }
}

thread_local! {
    /// Single consolidated thread-local for per-core context.
    /// Set via `install_core_context()`, cleared via `take_core_context()`.
    static CORE_CTX: Cell<*mut CoreContext> = const { Cell::new(std::ptr::null_mut()) };
}

thread_local! {
    // Thread-local reference to the ring fd table (for cross-core messaging).
    pub static RING_FD_TABLE: std::cell::RefCell<Option<std::sync::Arc<RingFdTable>>> =
        const { std::cell::RefCell::new(None) };
}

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

/// Get the current core's waiting buffer pool.
///
/// # Panics
/// Panics if called outside a monterey core thread.
#[inline]
pub fn current_waiting_pool() -> SharedWaitingPool {
    CORE_CTX.with(|c| {
        let ptr = c.get();
        assert!(
            !ptr.is_null(),
            "current_waiting_pool: not on a monterey core thread"
        );
        // SAFETY: single-threaded, ptr is valid.
        unsafe { (*ptr).waiting_pool.clone() }
    })
}

/// Acquire a buffer from the current core's waiting pool, suspending if
/// the pool is exhausted until another task releases a buffer.
#[inline]
pub fn acquire_buf_async() -> monterey_buffers::AcquireFuture<FixedBufferPool> {
    let pool = current_waiting_pool();
    WaitingBufferPool::acquire_async(pool)
}

/// Get the current core's buffer pool as a type-erased `SharedBufferPool`.
///
/// This coerces `current_waiting_pool()` to `Rc<RefCell<dyn BufferPool>>`,
/// sharing the same refcount so that `OwnedBuf::drop` dispatches through
/// `WaitingBufferPool::release` and wakes waiters.
///
/// # Panics
/// Panics if called outside a monterey core thread.
#[inline]
pub fn current_buf_pool() -> SharedBufferPool {
    current_waiting_pool() as SharedBufferPool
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
