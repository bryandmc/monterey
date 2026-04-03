//! Async task executor for the monterey runtime.
//!
//! The executor owns task storage and drives futures. All tasks run on a single
//! core thread and never migrate. The scheduling policy is fully delegated to
//! the `Scheduler` trait, allowing the policy to be swapped without changing
//! any I/O or reactor code.

pub mod core_thread;
pub mod executor;
pub mod join;
pub mod queue;
pub(crate) mod raw_task;
pub mod scheduler;
pub mod shared;
pub mod spawn;
pub mod spawn_on;
pub mod task;
pub mod waker;

pub use core_thread::{core_main, request_shutdown, CoreConfig, EVENTFD_FIXED, EVENTFD_RAW};
pub use executor::Executor;
pub use join::{join_all, JoinAll};
pub use queue::{
    IoPriority, QueueConfig, QueueId, TaskQueue, TaskQueueBuilder, CURRENT_QUEUE, DEFAULT_QUEUE,
    MAX_QUEUES,
};
pub use scheduler::{FifoScheduler, QueueScheduler, Scheduler};
pub use shared::{
    current_runtime_id, current_shared, deregister_runtime, get_runtime, register_runtime,
    RuntimeShared, CURRENT_RUNTIME,
};
pub use spawn::{spawn, spawn_on_queue, yield_if_needed, yield_now, JoinHandle};
pub use spawn_on::{spawn_on, RemoteJoinHandle};
pub use task::{TaskId, TaskState};
pub use waker::{
    create_waker, drain_cross_core_wakes, drain_external_spawns, drain_external_wakes,
    external_spawn, external_wake, CURRENT_TASK_ID,
};

thread_local! {
    // Thread-local reference to the current core's executor.
    //
    // Populated during core init so that init_fn can access the executor.
    // Set to `None` before the event loop starts (the executor moves to a
    // local variable). Not used on the hot path.
    pub static CURRENT_EXECUTOR: std::cell::RefCell<Option<Executor>> =
        const { std::cell::RefCell::new(None) };
}

/// Entry in the thread-local spawn queue: a task pointer paired with its queue ID.
pub struct SpawnEntry {
    pub(crate) ptr: std::ptr::NonNull<raw_task::TaskHeader>,
    pub(crate) queue_id: u8,
}

impl Drop for SpawnEntry {
    fn drop(&mut self) {
        // If the spawn queue is abandoned (e.g., core shutdown before drain),
        // drop the task allocation to avoid leaking.
        // SAFETY: ptr is a valid RawTask allocation.
        unsafe {
            let header = self.ptr.as_ref();
            (header.vtable.drop)(self.ptr);
        }
    }
}

thread_local! {
    // Futures pushed by `spawn()` during task execution.
    // Drained into the executor between event-loop turns.
    pub static SPAWN_QUEUE: std::cell::RefCell<Vec<SpawnEntry>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

thread_local! {
    // Current core ID — set once during core init, read by `current_core_id()`.
    pub static CORE_ID: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
    // Physical OS CPU number — set once during core init for `current_physical_core()`.
    pub static PHYSICAL_CORE: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}
