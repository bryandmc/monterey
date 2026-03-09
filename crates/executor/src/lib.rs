//! Async task executor for the monterey runtime.
//!
//! The executor owns task storage and drives futures. All tasks run on a single
//! core thread and never migrate. The scheduling policy is fully delegated to
//! the `Scheduler` trait, allowing the policy to be swapped without changing
//! any I/O or reactor code.

pub mod core_thread;
pub mod executor;
pub(crate) mod raw_task;
pub mod scheduler;
pub mod spawn;
pub mod spawn_on;
pub mod task;
pub mod typed_msg;
pub mod waker;

pub use core_thread::{core_main, CoreConfig, EVENTFD_FIXED, EVENTFD_RAW};
pub use executor::Executor;
pub use scheduler::{
    FifoScheduler, PriorityScheduler, Scheduler, PRIORITY_HIGH, PRIORITY_IDLE, PRIORITY_LEVELS,
    PRIORITY_LOW, PRIORITY_NORMAL,
};
pub use spawn::{spawn, spawn_background, spawn_with_priority, yield_now, JoinHandle};
pub use spawn_on::{spawn_on, spawn_on_with_priority, RemoteJoinHandle};
pub use task::{TaskId, TaskState};
pub use waker::{
    create_waker, drain_external_wakes, init_external_wake_arrays, CURRENT_TASK_ID, EXTERNAL_WAKES,
    WAKE_EVENTFDS,
};

thread_local! {
    // Thread-local reference to the current core's executor.
    //
    // Populated during core init so that `on_app_message()` can register
    // handlers. Set to `None` before the event loop starts (the executor
    // moves to a local variable). Not used on the hot path.
    pub static CURRENT_EXECUTOR: std::cell::RefCell<Option<Executor>> =
        const { std::cell::RefCell::new(None) };
}

/// Entry in the thread-local spawn queue: a task pointer paired with its scheduling priority.
pub struct SpawnEntry {
    pub(crate) ptr: std::ptr::NonNull<raw_task::TaskHeader>,
    pub(crate) priority: usize,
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
}
