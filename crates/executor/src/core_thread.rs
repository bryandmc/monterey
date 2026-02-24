//! Core thread initialization and the main event loop.

use std::sync::{Arc, Barrier};

use monterey_reactor::{Reactor, RingConfig, RingFdTable, CURRENT_REACTOR, RING_FD_TABLE};
use monterey_buffers::{FixedBufferPool, BufferConfig, BufferPool, ProvidedBufRing, CURRENT_PROVIDED_RING,
                       WaitingBufferPool, CURRENT_WAITING_POOL, HugePages};

use crate::executor::Executor;
use crate::{CURRENT_EXECUTOR, CORE_ID, Scheduler};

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
}

/// Entry point for each core thread.
///
/// Called by `Runtime::start()` on a freshly-spawned OS thread.
pub fn core_main(
    config: CoreConfig,
    ring_fd_table: Arc<RingFdTable>,
    init_barrier: Arc<Barrier>,
) {
    // 1. Pin to physical core.
    pin_to_core(config.physical_core);

    // 2. Bind memory policy to local NUMA node so all buffer allocations
    //    land on local memory. The guard resets to MPOL_DEFAULT on drop.
    let numa_node = numa_node_for_cpu(config.physical_core);
    let _numa = NumaLocalPolicy::bind(numa_node);

    // 3. Allocate pools (NUMA-local: MAP_POPULATE + MPOL_BIND active).
    let fixed_pool = FixedBufferPool::new_shared(&config.buffers, config.buffers.ring_count);
    // When using huge pages, mmap with MAP_POPULATE already faults pages
    // under the active NUMA policy. Skip the manual prefault.
    if config.buffers.huge_pages == HugePages::Never {
        prefault_pool(&fixed_pool);
    }

    let provided_ring = ProvidedBufRing::new(
        config.buffers.ring_count,
        config.buffers.ring_buf_size,
        config.buffers.ring_group_id,
        config.buffers.huge_pages,
    )
    .expect("provided buffer ring allocation failed");

    // 4. Build combined iovec array and register with both rings.
    //    Indexes 0..ring_count          → provided ring (small, network recv)
    //    Indexes ring_count..total      → fixed pool (large, file/NVMe I/O)
    let mut combined_iovecs = provided_ring.as_iovecs();
    combined_iovecs.extend(fixed_pool.borrow().as_iovecs());

    let mut reactor = Reactor::new(config.core_id, &config.ring)
        .expect("io_uring init failed");
    reactor
        .register_buffers_raw(&combined_iovecs)
        .expect("combined buffer registration failed");

    // 4b. Register the provided buffer ring structure (separate from REGISTER_BUFFERS).
    reactor
        .register_buf_ring(
            provided_ring.ring_addr(),
            provided_ring.entries(),
            provided_ring.group_id(),
        )
        .expect("provided buffer ring registration failed");
    provided_ring.fill_initial();
    let provided_ring = std::rc::Rc::new(provided_ring);

    // 5. Reset NUMA policy — all buffer memory is now on the local node.
    drop(_numa);

    // 6. Publish our ring fd and wait for all cores to be ready.
    ring_fd_table.publish(config.core_id, reactor.ring_fd());
    init_barrier.wait();
    // After the barrier, all ring fds are available for MSG_RING.

    // 7. Wrap fixed pool in WaitingBufferPool (adds async wait-on-exhaustion).
    let waiting_pool = WaitingBufferPool::new(fixed_pool);

    // 8. Install thread-locals.
    CURRENT_REACTOR.with(|r| *r.borrow_mut() = Some(reactor));
    RING_FD_TABLE.with(|t| *t.borrow_mut() = Some(ring_fd_table));
    CURRENT_WAITING_POOL.with(|p| {
        *p.borrow_mut() = Some(waiting_pool.clone());
    });
    CURRENT_PROVIDED_RING.with(|r| {
        *r.borrow_mut() = Some(provided_ring);
    });

    // 8. Set CORE_ID thread-local (read by current_core_id()).
    CORE_ID.with(|id| id.set(config.core_id));

    // 9. Initialize executor.
    //    Store in CURRENT_EXECUTOR so that on_app_message() can register
    //    handlers during init_fn. spawn() goes through SPAWN_QUEUE instead.
    let scheduler = (config.scheduler)();
    CURRENT_EXECUTOR.with(|e| *e.borrow_mut() = Some(
        Executor::new(config.core_id, scheduler)
    ));

    // 10. Run optional core-init function.
    if let Some(init) = config.init_fn {
        init();
    }

    // Take the executor as a local variable for the event loop.
    // CURRENT_EXECUTOR is no longer needed (spawn() uses SPAWN_QUEUE).
    let mut executor = CURRENT_EXECUTOR.with(|e| e.borrow_mut().take().unwrap());

    // Drain any tasks spawned by init_fn.
    executor.drain_spawn_queue();

    // Cache SQPOLL mode flag — constant for this core's lifetime.
    let is_sqpoll = CURRENT_REACTOR.with(|r| {
        r.borrow().as_ref().unwrap().is_sqpoll()
    });

    // Pre-allocate scratch buffer for MSG_RING events — reused each turn.
    let mut msg_events: Vec<(i32, u64)> = Vec::new();

    // 11. Event loop.
    loop {
        // a. Poll completions from both rings → wake tasks.
        //    Hold the reactor borrow only for completion polling,
        //    then release it before running tasks (tasks re-borrow
        //    CURRENT_REACTOR to submit new SQEs).
        CURRENT_REACTOR.with(|r| {
            let mut reactor_ref = r.borrow_mut();
            let reactor = reactor_ref.as_mut().unwrap();

            let _ = reactor.poll_completions(
                |result, payload| {
                    msg_events.push((result, payload));
                },
            );
        });
        for (result, payload) in msg_events.drain(..) {
            executor.handle_msg_ring_cqe(result, payload);
        }

        // b. Drain spawn queue (picks up tasks spawned between turns).
        executor.drain_spawn_queue();

        // c. Run all ready tasks.  The reactor borrow is NOT held here,
        //    so tasks can freely access CURRENT_REACTOR to submit SQEs.
        executor.run_ready();

        // d. Drain again (picks up tasks spawned during run_ready).
        executor.drain_spawn_queue();

        // e. Flush pending SQEs and compute idle/iopoll status.
        let (idle, has_iopoll) = CURRENT_REACTOR.with(|r| {
            let mut reactor_ref = r.borrow_mut();
            let reactor = reactor_ref.as_mut().unwrap();

            // Always flush main ring SQEs (MSG_RING, timers, network).
            if reactor.has_pending() {
                reactor.submit().expect("submit failed");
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
        });

        // f. Check shutdown before blocking — the shutdown MSG_RING CQE
        //    was already consumed above, so no further CQEs will arrive.
        if executor.is_shutdown() {
            break;
        }

        // g. If idle, wait for a CQE to arrive (timer, I/O, or MSG_RING).
        if idle {
            CURRENT_REACTOR.with(|r| {
                let mut reactor_ref = r.borrow_mut();
                let reactor = reactor_ref.as_mut().unwrap();
                if has_iopoll {
                    // IOPOLL ring has in-flight ops — spin-poll the device CQ.
                    // The kernel polls the NVMe/block-device completion queue
                    // directly, returning in microseconds (not milliseconds).
                    let _ = reactor.submit_and_wait_iopoll(1);
                } else {
                    let _ = reactor.submit_and_wait(1);
                }
            });
        }
    }

    // ── Explicit teardown ────────────────────────────────────────────────
    //
    // Thread-local destructors run in unspecified order when the thread
    // exits.  If CURRENT_PROVIDED_RING or CURRENT_WAITING_POOL is destroyed
    // before CURRENT_REACTOR, we free/munmap buffer memory while the
    // kernel's io_uring ring still holds references to it (registered
    // buffers / provided buffer ring) — a use-after-free.
    //
    // Fix: take everything out of thread-locals and drop in a safe order.
    //
    //   1. Executor   — drops all tasks → releases OwnedBuf / ProvidedBufRef
    //   2. Reactor    — ring fd closed → kernel unregisters all resources
    //   3. Buffers    — memory freed (mmap / heap), now safe
    //
    // The kernel automatically unregisters fixed buffers and provided
    // buffer rings when the ring fd is closed, so explicit
    // IORING_UNREGISTER calls are not strictly necessary.  We call
    // unregister_buf_ring anyway for defense-in-depth (makes the
    // unregistration visible, avoids relying on implicit cleanup).

    // 1. Drop executor — all in-flight futures release their buffer handles.
    drop(executor);

    // 2. Take resources out of thread-locals so their destructors don't
    //    fire in an arbitrary order when the thread exits.
    let provided_ring = CURRENT_PROVIDED_RING.with(|r| r.borrow_mut().take());
    let waiting_pool_tl = CURRENT_WAITING_POOL.with(|p| p.borrow_mut().take());
    let mut reactor = CURRENT_REACTOR.with(|r| r.borrow_mut().take());

    // 3. Unregister buffers while the reactor is still alive.
    if let Some(ref mut r) = reactor {
        let _ = r.unregister_buffers();
        if let Some(ref ring) = provided_ring {
            let _ = r.unregister_buf_ring(ring.group_id());
        }
    }

    // 4. Drop reactor — closes ring fd.
    drop(reactor);

    // 5. Now safe to free buffer memory.
    drop(provided_ring);   // ProvidedBufRing::drop → munmap
    drop(waiting_pool_tl); // WaitingBufferPool Rc from thread-local
    drop(waiting_pool);    // local Rc — may be the last ref

    // 6. Clear remaining thread-locals (no ordering constraints).
    RING_FD_TABLE.with(|t| *t.borrow_mut() = None);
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
