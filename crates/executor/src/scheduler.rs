//! Scheduler trait and built-in implementations.
//!
//! The scheduler determines which ready task runs next. It is fully separated
//! from the executor so the scheduling policy can be changed without touching
//! any reactor or I/O code.

use std::collections::VecDeque;
use crate::task::TaskId;

// ── Trait ─────────────────────────────────────────────────────────────────────

/// Determines the order in which ready tasks are polled.
///
/// The scheduler sees only `TaskId`s — no access to task internals or I/O state.
/// All methods are called on the owning core thread — no `Send`/`Sync` needed.
pub trait Scheduler {
    /// Enqueue a task that is now ready to be polled.
    fn enqueue(&mut self, id: TaskId);

    /// Dequeue the next task to poll. Returns `None` when no tasks are ready.
    fn next(&mut self) -> Option<TaskId>;

    /// Returns true if there are no ready tasks.
    fn is_empty(&self) -> bool;

    /// Called after a task completes, allowing the scheduler to clean up
    /// per-task state (e.g., removing from a priority map).
    fn on_complete(&mut self, _id: TaskId) {}

    /// Hint: number of currently ready tasks (for telemetry).
    fn ready_count(&self) -> usize;
}

// ── FifoScheduler ─────────────────────────────────────────────────────────────

/// Simple FIFO scheduler — the default.
///
/// Tasks are polled in the order they became ready.
/// No starvation, no priority inversion, minimal overhead.
#[derive(Default)]
pub struct FifoScheduler {
    queue: VecDeque<TaskId>,
}

impl Scheduler for FifoScheduler {
    fn enqueue(&mut self, id: TaskId) {
        self.queue.push_back(id);
    }

    fn next(&mut self) -> Option<TaskId> {
        self.queue.pop_front()
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    fn ready_count(&self) -> usize {
        self.queue.len()
    }
}

// ── PriorityScheduler ─────────────────────────────────────────────────────────

pub const PRIORITY_LEVELS: usize = 4;
pub const PRIORITY_HIGH: usize = 0;
pub const PRIORITY_NORMAL: usize = 1;
pub const PRIORITY_LOW: usize = 2;
pub const PRIORITY_IDLE: usize = 3;

/// 4-level strict priority scheduler.
///
/// Tasks with lower numeric priority run before tasks with higher numeric
/// priority. Within the same level, order is FIFO.
///
/// Useful for ensuring that latency-sensitive foreground tasks (e.g., query
/// dispatch) preempt background compaction or scrub tasks.
pub struct PriorityScheduler {
    levels: [VecDeque<TaskId>; PRIORITY_LEVELS],
    count: usize,
}

impl Default for PriorityScheduler {
    fn default() -> Self {
        Self {
            levels: Default::default(),
            count: 0,
        }
    }
}

impl PriorityScheduler {
    /// Enqueue a task at a specific priority level.
    pub fn enqueue_at(&mut self, id: TaskId, priority: usize) {
        let p = priority.min(PRIORITY_LEVELS - 1);
        self.levels[p].push_back(id);
        self.count += 1;
    }
}

impl Scheduler for PriorityScheduler {
    fn enqueue(&mut self, id: TaskId) {
        self.enqueue_at(id, PRIORITY_NORMAL);
    }

    fn next(&mut self) -> Option<TaskId> {
        for level in &mut self.levels {
            if let Some(id) = level.pop_front() {
                self.count -= 1;
                return Some(id);
            }
        }
        None
    }

    fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn on_complete(&mut self, _id: TaskId) {
        // VecDeque doesn't support random removal, so we rely on the executor
        // checking task existence before polling stale IDs.
    }

    fn ready_count(&self) -> usize {
        self.count
    }
}
