//! Task representation and state.

use std::future::Future;
use std::pin::Pin;

/// Unique identifier for a task within an executor.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub struct TaskId(pub usize);

/// The lifecycle state of a task.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum TaskState {
    /// The task is in the scheduler's ready queue and will be polled.
    Ready,
    /// The task is waiting for an I/O completion or waker.
    Waiting,
    /// The task's future returned `Poll::Ready` — it is complete.
    Complete,
}

/// A pinned, boxed future representing one unit of async work.
pub struct Task {
    pub id: TaskId,
    pub future: Pin<Box<dyn Future<Output = ()> + 'static>>,
    pub state: TaskState,
    /// Scheduling priority (sticky — preserved across wake cycles).
    pub priority: usize,
}
