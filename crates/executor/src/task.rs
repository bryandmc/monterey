//! Task types and state.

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
