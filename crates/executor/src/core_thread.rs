//! Core thread initialization and the main event loop.

use std::sync::{Arc, Barrier};
use std::time::Duration;

use monterey_reactor::{Reactor, RingConfig, RingFdTable, CURRENT_REACTOR, RING_FD_TABLE};
use monterey_buffers::{FixedBufferPool, BufferConfig};

use crate::executor::Executor;
use crate::scheduler::FifoScheduler;
use crate::{CURRENT_EXECUTOR, Scheduler};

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

    // 2. Allocate NUMA-local buffers.
    let buf_pool = FixedBufferPool::new_shared(&config.buffers);

    // 3. Initialize io_uring reactor.
    let mut reactor = Reactor::new(config.core_id, &config.ring)
        .expect("io_uring init failed");
    reactor
        .register_buffers(&*buf_pool.borrow())
        .expect("buffer registration failed");

    // 4. Publish our ring fd and wait for all cores to be ready.
    ring_fd_table.publish(config.core_id, reactor.ring_fd());
    init_barrier.wait();
    // After the barrier, all ring fds are available for MSG_RING.

    // 5. Install thread-locals.
    CURRENT_REACTOR.with(|r| *r.borrow_mut() = Some(reactor));
    RING_FD_TABLE.with(|t| *t.borrow_mut() = Some(ring_fd_table));
    monterey_buffers::CURRENT_BUF_POOL.with(|p| {
        *p.borrow_mut() = Some(buf_pool.clone());
    });

    // 6. Initialize executor.
    //    Store the real executor in CURRENT_EXECUTOR so that spawn() inside
    //    init_fn inserts tasks into the executor that the event loop drives.
    let scheduler = (config.scheduler)();
    CURRENT_EXECUTOR.with(|e| *e.borrow_mut() = Some(
        Executor::new(config.core_id, scheduler)
    ));

    // 7. Run optional core-init function.
    if let Some(init) = config.init_fn {
        init();
    }

    // Take the executor (now containing any tasks spawned by init_fn) back
    // as a local variable for the event loop.  Re-install a placeholder so
    // that spawn() during task execution still has somewhere to go.
    let mut executor = CURRENT_EXECUTOR.with(|e| e.borrow_mut().take().unwrap());
    CURRENT_EXECUTOR.with(|e| *e.borrow_mut() = Some(
        Executor::new(config.core_id, Box::new(FifoScheduler::default()))
    ));

    // 8. Event loop.
    loop {
        // a. Poll completions from both rings → wake tasks.
        //    Hold the reactor borrow only for completion polling,
        //    then release it before running tasks (tasks re-borrow
        //    CURRENT_REACTOR to submit new SQEs).
        CURRENT_REACTOR.with(|r| {
            let mut reactor_ref = r.borrow_mut();
            let reactor = reactor_ref.as_mut().unwrap();

            let mut msg_events: Vec<(i32, u64)> = Vec::new();
            let _ = reactor.poll_completions(
                |task_id| {
                    executor.wake(crate::task::TaskId(task_id));
                },
                |result, payload| {
                    msg_events.push((result, payload));
                },
            );
            for (result, payload) in msg_events.drain(..) {
                executor.handle_msg_ring_cqe(result, payload);
            }
        });

        // b. Run all ready tasks.  The reactor borrow is NOT held here,
        //    so tasks can freely access CURRENT_REACTOR to submit SQEs.
        executor.run_ready();

        // b'. Adopt any tasks spawned by monterey::spawn() during task execution.
        //     Those tasks land in the placeholder CURRENT_EXECUTOR; transfer them
        //     to the real executor so they'll run on the next turn.
        CURRENT_EXECUTOR.with(|e| {
            if let Some(ref mut placeholder) = *e.borrow_mut() {
                if placeholder.task_count() > 0 {
                    executor.adopt_tasks_from(placeholder);
                }
            }
        });

        // c. Flush pending SQEs and compute idle/iopoll status.
        let (idle, has_iopoll) = CURRENT_REACTOR.with(|r| {
            let mut reactor_ref = r.borrow_mut();
            let reactor = reactor_ref.as_mut().unwrap();

            if reactor.has_pending() {
                reactor.submit().expect("submit failed");
            }
            if reactor.has_pending_iopoll() {
                reactor.submit_iopoll().expect("iopoll submit failed");
            }

            (executor.is_idle() && !reactor.has_pending(),
             reactor.has_iopoll_inflight())
        });

        // d. If idle, block until any CQE arrives (timer, I/O, or MSG_RING).
        if idle {
            CURRENT_REACTOR.with(|r| {
                let mut reactor_ref = r.borrow_mut();
                let reactor = reactor_ref.as_mut().unwrap();
                if has_iopoll {
                    // IOPOLL ring needs periodic polling; cap the wait.
                    let _ = reactor.submit_and_wait_timeout(1, Duration::from_millis(1));
                } else {
                    let _ = reactor.submit_and_wait(1);
                }
            });
        }

        if executor.is_shutdown() {
            break;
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
