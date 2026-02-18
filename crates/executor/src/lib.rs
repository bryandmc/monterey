//! Async task executor for the monterey runtime.
//!
//! The executor owns task storage and drives futures. All tasks run on a single
//! core thread and never migrate. The scheduling policy is fully delegated to
//! the `Scheduler` trait, allowing the policy to be swapped without changing
//! any I/O or reactor code.

pub mod task;
pub mod scheduler;
pub mod executor;
pub mod waker;
pub mod spawn;
pub mod spawn_on;
pub mod core_thread;

pub use task::{Task, TaskId, TaskState};
pub use scheduler::{Scheduler, FifoScheduler, PriorityScheduler, PRIORITY_LEVELS,
                    PRIORITY_HIGH, PRIORITY_NORMAL, PRIORITY_LOW, PRIORITY_IDLE};
pub use executor::Executor;
pub use spawn::{JoinHandle, spawn};
pub use spawn_on::{RemoteJoinHandle, spawn_on};
pub use core_thread::{CoreConfig, core_main};
pub use waker::{create_waker, CURRENT_TASK_ID};

/// Thread-local reference to the current core's executor.
///
/// Populated during core init so that `on_app_message()` can register
/// handlers. Set to `None` before the event loop starts (the executor
/// moves to a local variable). Not used on the hot path.
thread_local! {
    pub static CURRENT_EXECUTOR: std::cell::RefCell<Option<Executor>> =
        const { std::cell::RefCell::new(None) };
}

/// Futures pushed by `spawn()` during task execution.
/// Drained into the executor between event-loop turns.
thread_local! {
    pub static SPAWN_QUEUE: std::cell::RefCell<Vec<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Current core ID — set once during core init, read by `current_core_id()`.
thread_local! {
    pub static CORE_ID: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
