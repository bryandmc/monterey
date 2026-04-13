//! Core thread initialization and the main event loop.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier};

use monterey_buffers::{
    BufferConfig, BufferPool, FixedBufferPool, HugePages, ProvidedBufRing, ReturnInbox,
    WaitingBufferPool,
};
use monterey_reactor::{install_core_context, take_core_context, CoreContext, RingConfig};

use monterey_reactor::FixedFd;

use crate::executor::Executor;
use crate::shared::RuntimeShared;
use crate::{Scheduler, CORE_ID, CURRENT_EXECUTOR};

thread_local! {
    /// The FixedFd for this core's eventfd (for the eventfd reader task).
    /// Set during core init, read by the runtime's blocking module.
    pub static EVENTFD_FIXED: std::cell::Cell<Option<FixedFd>> = const { std::cell::Cell::new(None) };

    /// The raw fd for this core's eventfd (for external threads to write to).
    /// Thread-local ensures each runtime's core thread has its own fd,
    /// even when multiple runtimes share the same process.
    pub static EVENTFD_RAW: std::cell::Cell<i32> = const { std::cell::Cell::new(-1) };

    /// Pointer to the shared shutdown flag for this core.
    /// Set during core init from `CoreConfig::shutdown_flag`.
    /// Used by `request_shutdown()` to trigger graceful shutdown from within a task.
    static SHUTDOWN_FLAG: std::cell::Cell<*const AtomicBool> = const { std::cell::Cell::new(std::ptr::null()) };
}

/// Per-core configuration derived from `RuntimeConfig`.
pub struct CoreConfig {
    /// The logical core index within the runtime.
    pub core_id: usize,
    /// The physical OS CPU number to pin this thread to.
    pub physical_core: usize,
    /// io_uring ring configuration.
    pub ring: RingConfig,
    /// Buffer pool configuration.
    pub buffers: BufferConfig,
    /// Scheduler factory — called once to produce this core's scheduler.
    pub scheduler: Box<dyn FnOnce() -> Box<dyn Scheduler> + Send>,
    /// Optional function to run on this core after initialization.
    pub init_fn: Option<Box<dyn FnOnce() + Send>>,
    /// Optional shared shutdown flag. When set to `true` by an external thread,
    /// the event loop initiates graceful shutdown. Used by `ClusterHandle::shutdown()`.
    pub shutdown_flag: Option<Arc<AtomicBool>>,
    /// Barrier for coordinated shutdown. All cores wait here after dropping
    /// their executor (and thus all tasks/leases) before proceeding to free
    /// buffers and inboxes. Ensures no orphaned leased buffers.
    pub shutdown_barrier: Option<Arc<Barrier>>,
    /// Per-runtime shared state (wake queues, ring fd table, return inboxes).
    pub shared: Arc<RuntimeShared>,
}

/// Entry point for each core thread.
///
/// Called by `Runtime::start()` on a freshly-spawned OS thread.
pub fn core_main(
    config: CoreConfig,
    init_barrier: Arc<Barrier>,
    abort: Arc<std::sync::atomic::AtomicBool>,
) {
    let shared = &config.shared;

    // 0. Auto-kill this thread if the parent process dies.
    // Prevents orphaned core threads when the test harness or main
    // process is killed by signal.
    #[cfg(target_os = "linux")]
    unsafe {
        libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
    }

    // 1. Pin to physical core.
    pin_to_core(config.physical_core);

    // 2. Bind memory policy to local NUMA node so all buffer allocations
    //    land on local memory. The guard resets to MPOL_DEFAULT on drop.
    let numa_node = numa_node_for_cpu(config.physical_core);
    let _numa = NumaLocalPolicy::bind(numa_node);

    // 3. Allocate fixed buffer pools (NUMA-local: MAP_POPULATE + MPOL_BIND active).
    //    Each pool tier occupies a contiguous index range after the provided ring.
    let mut index_offset = config.buffers.ring_count;
    let mut fixed_pools: Vec<std::rc::Rc<std::cell::RefCell<FixedBufferPool>>> = Vec::new();
    for tier in &config.buffers.pools {
        let pool = FixedBufferPool::new_shared_with_size(
            tier.count,
            tier.buf_size,
            config.buffers.alignment,
            config.buffers.huge_pages,
            index_offset,
            tier.name,
        );
        if config.buffers.huge_pages == HugePages::Never {
            prefault_pool(&pool);
        }
        index_offset += tier.count as u16;
        fixed_pools.push(pool);
    }

    let provided_ring = ProvidedBufRing::new(
        config.buffers.ring_count,
        config.buffers.ring_buf_size,
        config.buffers.ring_group_id,
        config.buffers.huge_pages,
    )
    .expect("provided buffer ring allocation failed");

    // 4. Build combined iovec array and register with sparse table.
    //    Indexes 0..ring_count              → provided ring (network recv)
    //    Indexes ring_count..total_fixed    → fixed pools (in order of PoolId)
    //    Indexes total_fixed..total         → remote buffer slots (1024, sparse empty for CLONE_BUFFERS)
    let mut combined_iovecs = provided_ring.as_iovecs();
    for pool in &fixed_pools {
        combined_iovecs.extend(pool.borrow().as_iovecs());
    }
    let remote_slots_base = combined_iovecs.len() as u16;
    // Clamp clone slots so total doesn't exceed UIO_MAXIOV (16384).
    const MAX_REGISTERED_BUFFERS: usize = 16384;
    let requested_clone_slots = config.buffers.clone_slots;
    let clone_slots =
        requested_clone_slots.min(MAX_REGISTERED_BUFFERS.saturating_sub(combined_iovecs.len()));
    if clone_slots < requested_clone_slots {
        tracing::warn!(
            core_id = config.core_id,
            requested = requested_clone_slots,
            clamped = clone_slots,
            real_bufs = combined_iovecs.len(),
            "clone_slots clamped to fit kernel limit (UIO_MAXIOV=16384)"
        );
    }
    let total_slots = combined_iovecs.len() + clone_slots;

    let mut reactor =
        monterey_reactor::Reactor::new(config.core_id, &config.ring).expect("io_uring init failed");
    // Use sparse registration so remote slots are valid CLONE_BUFFERS targets.
    // Real buffers (provided ring + fixed pools) are populated via update.
    // Remote slots (total_fixed..total) stay empty in the sparse table.
    // Try sparse registration first (needed for CLONE_BUFFERS).
    // Fall back to plain registration if the kernel rejects sparse mode.
    let sparse_ok = reactor
        .register_buffers_sparse(&combined_iovecs, total_slots as u32)
        .is_ok();
    if !sparse_ok {
        tracing::warn!(
            core_id = config.core_id,
            total_slots,
            real_bufs = combined_iovecs.len(),
            "sparse buffer registration failed, falling back to plain registration \
             (CLONE_BUFFERS will not work)"
        );
        // Fallback: plain registration with null iovecs for remote slots.
        // CLONE_BUFFERS won't work, but basic I/O still functions.
        for _ in 0..clone_slots {
            combined_iovecs.push(libc::iovec {
                iov_base: std::ptr::null_mut(),
                iov_len: 0,
            });
        }
        reactor
            .register_buffers_raw(&combined_iovecs)
            .expect("buffer registration failed");
    }

    // 4b. Register the provided buffer ring structure (separate from REGISTER_BUFFERS).
    reactor
        .register_buf_ring(
            provided_ring.ring_addr(),
            provided_ring.entries(),
            provided_ring.group_id(),
            config.buffers.incremental_ring,
        )
        .expect("provided buffer ring registration failed");
    provided_ring.fill_initial();
    let provided_ring = std::rc::Rc::new(provided_ring);

    // 5. Reset NUMA policy — all buffer memory is now on the local node.
    drop(_numa);

    // 6. Create eventfd for external wake support (spawn_blocking, etc.).
    //    The raw fd is kept open — external threads write to it via libc::write().
    //    The FixedFd is used by the eventfd reader task for async reads.
    let eventfd_raw = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
    assert!(eventfd_raw >= 0, "eventfd creation failed");
    let eventfd_fixed = reactor
        .register_files(&[eventfd_raw])
        .expect("eventfd register_files failed")
        .into_iter()
        .next()
        .unwrap();
    // Store raw fd in the shared state so other cores/threads can signal this core.
    shared.eventfds[config.core_id].store(eventfd_raw, std::sync::atomic::Ordering::Release);
    // Store FixedFd and raw fd in thread-locals for the eventfd reader task.
    EVENTFD_FIXED.with(|f| f.set(Some(eventfd_fixed)));
    EVENTFD_RAW.with(|f| f.set(eventfd_raw));

    // 7. Publish our ring fd and wait for all cores to be ready.
    shared
        .ring_fd_table
        .publish(config.core_id, reactor.ring_fd());
    init_barrier.wait();

    // If another thread failed to spawn, abort this core early.
    if abort.load(std::sync::atomic::Ordering::Acquire) {
        // Clean up: close eventfd, unregister buffers, drop reactor.
        let raw = shared.eventfds[config.core_id].swap(-1, std::sync::atomic::Ordering::Release);
        if raw >= 0 {
            unsafe { libc::close(raw) };
        }
        let _ = reactor.unregister_buffers();
        let _ = reactor.unregister_buf_ring(provided_ring.group_id());
        return;
    }
    // After the barrier, all ring fds are available for MSG_RING.

    // 8. Wrap fixed pools in WaitingBufferPool (adds async wait-on-exhaustion).
    let waiting_pools: Vec<_> = fixed_pools
        .into_iter()
        .map(WaitingBufferPool::new)
        .collect();

    // 9. Install consolidated CoreContext (replaces 3 separate TLS vars).
    let ctx = Box::new(CoreContext::new(reactor, provided_ring, waiting_pools));
    let ctx_ptr = install_core_context(ctx);

    // Install core ID, remote slot bitmap, and CURRENT_RUNTIME TLS.
    CORE_ID.with(|id| id.set(config.core_id));
    crate::PHYSICAL_CORE.with(|id| id.set(config.physical_core));
    monterey_reactor::install_remote_slots(remote_slots_base, clone_slots);
    crate::shared::CURRENT_RUNTIME.with(|r| r.set(&*config.shared as *const RuntimeShared));

    // Store shutdown flag pointer for request_shutdown().
    if let Some(ref flag) = config.shutdown_flag {
        SHUTDOWN_FLAG.with(|f| f.set(Arc::as_ptr(flag)));
    }

    // 9. Initialize executor.
    //    Store in CURRENT_EXECUTOR so that init_fn can access it.
    //    spawn() goes through SPAWN_QUEUE instead.
    let scheduler = (config.scheduler)();
    CURRENT_EXECUTOR.with(|e| *e.borrow_mut() = Some(Executor::new(config.core_id, scheduler)));

    // 10. Run optional core-init function.
    if let Some(init) = config.init_fn {
        init();
    }

    // Take the executor as a local variable for the event loop.
    // CURRENT_EXECUTOR is no longer needed (spawn() uses SPAWN_QUEUE).
    let mut executor = CURRENT_EXECUTOR.with(|e| e.borrow_mut().take().unwrap());

    // Drain any tasks spawned by init_fn.
    executor.drain_spawn_queue();

    // Create per-core return inbox for leased buffers.
    // Capacity = total fixed buffer count across all pools.
    let total_bufs: usize = config.buffers.pools.iter().map(|t| t.count).sum();
    let return_inbox = Box::new(ReturnInbox::new(total_bufs));
    let return_inbox_ptr = Box::into_raw(return_inbox);
    shared.return_inboxes[config.core_id]
        .store(return_inbox_ptr, std::sync::atomic::Ordering::Release);
    let mut return_drain_buf: Vec<u16> = Vec::with_capacity(64);
    tracing::info!(
        core_id = config.core_id,
        capacity = total_bufs,
        "return inbox initialized"
    );

    // Cache SQPOLL mode flag — constant for this core's lifetime.
    let is_sqpoll = {
        // SAFETY: ctx_ptr is valid, single-threaded.
        let reactor = unsafe { monterey_reactor::reactor_ref_from_ptr(ctx_ptr) };
        reactor.is_sqpoll()
    };

    // Submit initial eventfd read for cross-core wake detection.
    // The event loop re-submits after each completion.
    let mut eventfd_wake_buf = [0u8; 8];
    {
        let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
        reactor.submit_eventfd_wake_read(eventfd_fixed, &mut eventfd_wake_buf);
        // Flush immediately so the eventfd read is in-flight before the loop starts.
        reactor
            .submit()
            .expect("initial eventfd read submit failed");
    }

    // Persistent idle timer for cluster mode: a single in-flight TIMEOUT SQE
    // that wakes submit_and_wait() to check the shutdown flag. Rearmed when
    // it fires — never accumulates stale timeouts.
    let mut idle_timer: Option<IdleTimer> = if config.shutdown_flag.is_some() {
        let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
        Some(IdleTimer::arm(reactor, IDLE_TIMER_INTERVAL))
    } else {
        None
    };

    // 11. Event loop.
    loop {
        // a. Poll completions from both rings → wake tasks.
        //    Access reactor via cached pointer (zero TLS lookups).
        {
            // SAFETY: single-threaded, no aliased &mut during this block.
            let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
            let _ = reactor.poll_completions();
        }

        // a0b. If the eventfd read completed (cross-core wake arrived),
        //      drain the wake queue and re-arm the read.
        {
            let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
            if reactor.eventfd_wake_pending {
                reactor.eventfd_wake_pending = false;
                // Drain wakes from the shared queue into the thread-local PENDING_WAKES.
                tracing::trace!(core_id = config.core_id, "eventfd wake: draining external wakes");
                crate::waker::drain_external_wakes(shared, config.core_id);
                executor.drain_pending_wakes();
                // Drain cross-core spawn payloads.
                for sp in crate::waker::drain_external_spawns(shared, config.core_id) {
                    let spawn_fn: Box<crate::executor::SpawnPayload> =
                        unsafe { Box::from_raw(sp.0 as *mut crate::executor::SpawnPayload) };
                    executor.spawn_in_queue((spawn_fn.make_future)(), spawn_fn.queue_id);
                }
                // Re-arm the eventfd read and flush immediately so it's
                // in-flight before we process tasks. Without the immediate
                // flush, a cross-core write between here and step (e) would
                // increment the eventfd counter but have no read to complete.
                reactor.submit_eventfd_wake_read(eventfd_fixed, &mut eventfd_wake_buf);
                reactor.submit().expect("eventfd re-arm submit failed: SQ ring full");
            }
        }

        // a1a. Drain deferred cleanup callbacks (e.g., MsgPool reclamation).
        //      Safe: callbacks were queued in a previous iteration, so their
        //      cancel SQEs have been flushed and -ECANCELED CQEs processed.
        unsafe { monterey_reactor::drain_deferred_cleanup(ctx_ptr) };

        // a1b. Check persistent idle timer — rearm if fired, check shutdown.
        if let Some(ref mut timer) = idle_timer {
            let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
            if timer.check_and_rearm(reactor) {
                if let Some(ref flag) = config.shutdown_flag {
                    if flag.load(Ordering::Acquire) {
                        executor.initiate_shutdown();
                    }
                }
            }
        }

        // a2. BusyPoll XDP: drain Rx/Completion rings, refill Fill, kick Tx.
        {
            let poll_fns = unsafe { monterey_reactor::xdp_poll_fns_from_ptr(ctx_ptr) };
            for f in poll_fns.iter_mut() {
                f();
            }
        }

        // b. Drain spawn queue (picks up tasks spawned between turns).
        executor.drain_spawn_queue();

        // b2. Drain return inbox — release leased buffers back to their pools.
        //     O(1) when empty (single atomic load of head vs tail).
        //     Positioned before run_ready() so returned buffers are available
        //     when tasks try to acquire them.
        {
            let inbox = unsafe { &*return_inbox_ptr };
            inbox.drain_batch(&mut return_drain_buf);
            if !return_drain_buf.is_empty() {
                let count = return_drain_buf.len();
                for index in return_drain_buf.drain(..) {
                    monterey_reactor::release_to_pool_by_index(index);
                }
                tracing::debug!(count, "drained return inbox");
            }
        }

        // c. Run all ready tasks. Reactor is NOT held here,
        //    so tasks can freely access the reactor via with_reactor_mut.
        //
        // In debug builds, time the run and emit a slow-poll warning;
        // in release the Instant::now() and elapsed() calls (which
        // show up as ~2% of CPU in tight-loop profiles via vDSO
        // clock_gettime) are compiled out entirely.
        #[cfg(debug_assertions)]
        let run_start = std::time::Instant::now();
        executor.run_ready();
        #[cfg(debug_assertions)]
        {
            let run_elapsed = run_start.elapsed();
            if run_elapsed > SLOW_POLL_THRESHOLD {
                tracing::warn!(
                    core_id = config.core_id,
                    elapsed_ms = run_elapsed.as_millis() as u64,
                    "event loop stalled — tasks took {run_elapsed:?} to poll"
                );
            }
        }

        // d. Drain again (picks up tasks spawned during run_ready).
        executor.drain_spawn_queue();

        // d2. Drain wakes pushed during run_ready (same-core channel sends,
        //     yield_now self-wakes, etc.). Without this, same-core wakes are
        //     invisible to the idle check below and the event loop blocks in
        //     submit_and_wait until an external CQE arrives (timer, TCP, etc.).
        executor.drain_pending_wakes();

        // e. Flush pending SQEs and compute idle/iopoll status.
        let (idle, has_iopoll) = {
            // SAFETY: single-threaded, tasks have returned from run_ready.
            let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };

            // Flush main ring SQEs (MSG_RING, timers, network).
            match reactor.io_strategy() {
                monterey_reactor::IoStrategy::LowLatency => {
                    // submit_and_wait(0) flushes deferred task_work (GETEVENTS)
                    // without blocking, ensuring deferred CQEs (e.g. send_zc
                    // notifications) are available on the next poll.
                    reactor.submit_and_flush().expect("submit_and_flush failed");
                }
                monterey_reactor::IoStrategy::Throughput => {
                    if reactor.has_pending() {
                        reactor.submit().expect("submit failed");
                    }
                }
            }

            // SQPOLL fast-path: the kernel thread may have already processed
            // our SQEs between submit() and now.  Peek at the CQ ring (one
            // atomic load) to skip the blocking wait when completions are
            // already available.
            let has_cqes = is_sqpoll && reactor.has_completions();
            let idle = executor.is_idle() && !reactor.has_pending() && !has_cqes;
            let has_iopoll = reactor.has_iopoll_inflight();

            // Flush IOPOLL SQEs — but when idle with IOPOLL in-flight,
            // defer to step (g) where submit_and_wait_iopoll merges the
            // submit with the blocking wait into a single syscall.
            if reactor.has_pending_iopoll() && !(idle && has_iopoll) {
                reactor.submit_iopoll().expect("iopoll submit failed");
            }

            (idle, has_iopoll)
        };

        // f. Check external shutdown flag (set by ClusterHandle::shutdown()).
        if let Some(ref flag) = config.shutdown_flag {
            if flag.load(Ordering::Acquire) {
                executor.initiate_shutdown();
            }
        }

        // f2. Check shutdown before blocking — the shutdown MSG_RING CQE
        //     was already consumed above, so no further CQEs will arrive.
        if executor.is_shutdown() {
            break;
        }

        // g. If idle, wait for a CQE to arrive (timer, I/O, or MSG_RING).
        //    With XDP busy-poll active, never block — spin back to poll rings.
        if idle {
            // SAFETY: single-threaded.
            let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
            let has_xdp = unsafe { !monterey_reactor::xdp_poll_fns_from_ptr(ctx_ptr).is_empty() };
            // Idle-stall measurement is debug-only for the same reason
            // as the slow-poll warning above.
            #[cfg(debug_assertions)]
            let wait_start = std::time::Instant::now();
            if has_iopoll {
                // IOPOLL ring has in-flight ops — spin-poll the device CQ.
                let _ = reactor.submit_and_wait_iopoll(1);
            } else if has_xdp {
                // XDP busy-poll: non-blocking flush of deferred task_work
                // (GETEVENTS) so timer CQEs are delivered. The syscall also
                // triggers kernel softirq processing (NAPI), ensuring veth
                // and NIC packets reach the XDP Rx ring.
                let _ = reactor.submit_and_flush();
            } else {
                // Plain blocking wait. In cluster mode, the persistent
                // idle timer (armed above) wakes this to check shutdown.
                // No new TIMEOUT SQEs submitted — the timer is already
                // in-flight.
                let _ = reactor.submit_and_wait(1);
            }
            #[cfg(debug_assertions)]
            {
                let wait_elapsed = wait_start.elapsed();
                if wait_elapsed > IDLE_STALL_THRESHOLD {
                    tracing::debug!(
                        core_id = config.core_id,
                        idle_ms = wait_elapsed.as_millis() as u64,
                        "event loop idle — blocked in submit_and_wait"
                    );
                }
            }
        }
    }

    // Cancel the idle timer before teardown to avoid leaking the slab slot.
    if let Some(timer) = idle_timer {
        let reactor = unsafe { monterey_reactor::reactor_from_ptr(ctx_ptr) };
        reactor.cancel_op(timer.user_data);
        reactor.release_timespec(timer.ts_idx);
    }

    // ── Explicit teardown (coordinated) ─────────────────────────────────
    //
    // Phased shutdown prevents orphaned leased buffers:
    //   Phase 1: Drop executor → all tasks drop → leases push to return inboxes
    //   Phase 2: Barrier → wait for ALL cores to finish phase 1
    //   Phase 3: Drain return inbox → all returned buffers released to pools
    //   Phase 4: Null inbox, free buffers, close ring

    // Phase 1: Drop executor — all in-flight futures release their buffer handles.
    //          LocalLease/BufferLease Drop impls push indices to origin core's
    //          ReturnInbox. This must complete on ALL cores before any core
    //          proceeds to free its inbox.
    drop(executor);

    // Phase 2: Wait for all cores to finish dropping tasks.
    //          After this barrier, every lease has been returned — no more
    //          pushes to any ReturnInbox will occur.
    if let Some(ref barrier) = config.shutdown_barrier {
        barrier.wait();
    }

    // Phase 3: Drain return inbox — all returned buffers are now available.
    {
        let inbox = unsafe { &*return_inbox_ptr };
        inbox.drain_batch(&mut return_drain_buf);
        let count = return_drain_buf.len();
        for index in return_drain_buf.drain(..) {
            monterey_reactor::release_to_pool_by_index(index);
        }
        if count > 0 {
            tracing::debug!(
                core_id = config.core_id,
                count,
                "drained return inbox at shutdown"
            );
        }
    }

    // Phase 4: Null the inbox pointer and proceed with teardown.
    //          No more leases exist (all tasks dropped in phase 1), so
    //          we can safely null and eventually free the inbox.
    shared.return_inboxes[config.core_id]
        .store(std::ptr::null_mut(), std::sync::atomic::Ordering::Release);

    // 2. Take the CoreContext back from TLS for controlled teardown.
    let ctx = take_core_context().expect("core context missing at teardown");

    // 3. Decompose CoreContext for ordered dropping.
    let CoreContext {
        reactor,
        provided_ring,
        waiting_pools,
        xdp_poll_fns: _,
        need_preempt: _,
        ..
    } = *ctx;
    let reactor = reactor.into_inner();

    // 4. Unregister buffers while the reactor is still alive.
    let _ = reactor.unregister_buffers();
    let _ = reactor.unregister_buf_ring(provided_ring.group_id());

    // 5. Drop reactor — closes ring fd.
    drop(reactor);

    // 6. Now safe to free buffer memory.
    drop(provided_ring); // ProvidedBufRing::drop → munmap
    drop(waiting_pools); // All WaitingBufferPool Rcs

    // 7. Close the eventfd raw fd and reset the shared slot.
    let core_id = CORE_ID.with(|id| id.get());
    let raw = shared.eventfds[core_id].swap(-1, std::sync::atomic::Ordering::Release);
    if raw >= 0 {
        unsafe { libc::close(raw) };
    }

    // 8. Clear remaining thread-locals and drain stale wake queues.
    crate::shared::CURRENT_RUNTIME.with(|r| r.set(std::ptr::null()));
    SHUTDOWN_FLAG.with(|f| f.set(std::ptr::null()));
    // Drain any stale entries from the external wake queue to prevent
    // the next runtime on this core_id from seeing phantom task IDs.
    crate::waker::drain_external_wakes(shared, core_id);
}

/// Request graceful shutdown of all runtime cores.
///
/// Sets the shared shutdown flag and signals each core's eventfd to wake
/// any blocked `submit_and_wait` call. The event loop will check the flag
/// and break on its next iteration.
///
/// No-op if called outside a runtime or if no shutdown flag was configured.
pub fn request_shutdown() {
    let ptr = SHUTDOWN_FLAG.with(|f| f.get());
    if ptr.is_null() {
        return;
    }
    // SAFETY: the Arc holding this AtomicBool is alive for the entire
    // duration of the core thread. We only read the pointer on the owning
    // thread, and the Arc is not dropped until after the event loop exits.
    unsafe { &*ptr }.store(true, Ordering::Release);

    // Signal all core eventfds to wake blocked submit_and_wait calls.
    let shared_ptr = crate::shared::current_shared();
    if !shared_ptr.is_null() {
        let shared = unsafe { &*shared_ptr };
        for i in 0..shared.core_count {
            shared.signal_eventfd(i);
        }
    }
}

/// Pin the current OS thread to the given physical CPU core.
fn pin_to_core(core: usize) {
    #[cfg(target_os = "linux")]
    {
        use nix::sched::{sched_setaffinity, CpuSet};
        use nix::unistd::Pid;

        let mut cpuset = CpuSet::new();
        cpuset.set(core).expect("invalid core index");
        sched_setaffinity(Pid::from_raw(0), &cpuset).expect("sched_setaffinity failed");
    }

    #[cfg(not(target_os = "linux"))]
    {
        let _ = core;
        // Core affinity is not supported on this platform.
    }
}

// ── NUMA helpers ─────────────────────────────────────────────────────────────

/// Look up the NUMA node for a CPU from sysfs.
///
/// Returns `None` if NUMA info is unavailable (single-node, containerized, etc.).
fn numa_node_for_cpu(cpu: usize) -> Option<usize> {
    std::fs::read_to_string(format!("/sys/devices/system/cpu/cpu{cpu}/numa_node"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
}

// set_mempolicy constants (stable Linux ABI).
const MPOL_DEFAULT: libc::c_int = 0;
const MPOL_BIND: libc::c_int = 2;

/// RAII guard that binds memory allocation to a specific NUMA node.
///
/// Sets `MPOL_BIND` on creation so all page faults on this thread allocate
/// from the specified node. Resets to `MPOL_DEFAULT` on drop.
struct NumaLocalPolicy {
    active: bool,
}

impl NumaLocalPolicy {
    fn bind(node: Option<usize>) -> Self {
        let Some(node) = node else {
            return Self { active: false };
        };
        let nodemask: libc::c_ulong = 1 << node;
        let maxnode = node + 2; // 1-indexed, +1 for sentinel
        let rc = unsafe {
            libc::syscall(
                libc::SYS_set_mempolicy,
                MPOL_BIND,
                &nodemask as *const libc::c_ulong,
                maxnode,
            )
        };
        Self { active: rc == 0 }
    }
}

impl Drop for NumaLocalPolicy {
    fn drop(&mut self) {
        if self.active {
            unsafe {
                libc::syscall(
                    libc::SYS_set_mempolicy,
                    MPOL_DEFAULT,
                    std::ptr::null::<libc::c_ulong>(),
                    0usize,
                );
            }
        }
    }
}

/// Pre-fault all pages in the fixed buffer pool.
///
/// Forces physical page allocation under the current NUMA memory policy.
/// Without this, pages are allocated lazily on first access, which may
/// happen after the NUMA policy has been reset.
fn prefault_pool(pool: &std::rc::Rc<std::cell::RefCell<FixedBufferPool>>) {
    let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize };
    let pool = pool.borrow();
    for iov in pool.as_iovecs() {
        let mut offset = 0;
        while offset < iov.iov_len {
            unsafe { (iov.iov_base as *mut u8).add(offset).write_volatile(0) };
            offset += page_size;
        }
    }
}

// ── Slow poll detection ──────────────────────────────────────────────────────

/// If `run_ready()` takes longer than this, emit a warning.
/// Indicates a task is doing synchronous/blocking work on the event loop.
#[cfg(debug_assertions)]
const SLOW_POLL_THRESHOLD: std::time::Duration = std::time::Duration::from_millis(100);

/// If `submit_and_wait` blocks longer than this, emit an idle stall trace.
/// Helps diagnose "is the core idle or stuck?" without external tooling.
#[cfg(debug_assertions)]
const IDLE_STALL_THRESHOLD: std::time::Duration = std::time::Duration::from_millis(500);

// ── Persistent idle timer ─────────────────────────────────────────────────────

/// How often the idle timer fires to check the shutdown flag.
const IDLE_TIMER_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// A single persistent `IORING_OP_TIMEOUT` that wakes `submit_and_wait(1)`
/// in cluster mode so the event loop can check the shutdown flag.
///
/// Unlike `submit_and_wait_timeout()` which submits a NEW timeout SQE every
/// time (accumulating stale in-flight timeouts), this struct maintains exactly
/// one in-flight timeout and rearms it only when it fires.
struct IdleTimer {
    user_data: u64,
    slot_id: monterey_reactor::SlotId,
    ts_idx: monterey_reactor::TimespecIdx,
    interval: std::time::Duration,
}

impl IdleTimer {
    /// Submit the initial `IORING_OP_TIMEOUT` SQE.
    fn arm(reactor: &mut monterey_reactor::Reactor, interval: std::time::Duration) -> Self {
        let deadline = std::time::Instant::now() + interval;
        let ts = monterey_reactor::instant_to_timespec(deadline);
        let waker = std::task::Waker::noop();
        let (user_data, slot_id, ts_idx) = reactor.submit_timeout(ts, &waker);
        Self {
            user_data,
            slot_id,
            ts_idx,
            interval,
        }
    }

    /// Check if the timer fired. If so, rearm it and return true.
    fn check_and_rearm(&mut self, reactor: &mut monterey_reactor::Reactor) -> bool {
        if reactor.slab().peek(self.slot_id).is_none() {
            return false; // Still in-flight — hasn't fired yet.
        }

        // Timer fired. Release the old slab slot, rearm with a fresh one.
        reactor.slab().release(self.slot_id);
        reactor.release_timespec(self.ts_idx);

        let deadline = std::time::Instant::now() + self.interval;
        let ts = monterey_reactor::instant_to_timespec(deadline);
        let waker = std::task::Waker::noop();
        let (user_data, slot_id, ts_idx) = reactor.submit_timeout(ts, &waker);
        self.user_data = user_data;
        self.slot_id = slot_id;
        self.ts_idx = ts_idx;

        true
    }
}
