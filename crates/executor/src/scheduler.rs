//! Scheduler trait and built-in implementations.
//!
//! The scheduler determines which ready task runs next. It is fully separated
//! from the executor so the scheduling policy can be changed without touching
//! any reactor or I/O code.

use crate::task::TaskId;
use std::collections::VecDeque;

// ── Trait ─────────────────────────────────────────────────────────────────────

/// Determines the order in which ready tasks are polled.
///
/// The scheduler sees only `TaskId`s — no access to task internals or I/O state.
/// All methods are called on the owning core thread — no `Send`/`Sync` needed.
pub trait Scheduler {
    /// Enqueue a task that is now ready to be polled.
    fn enqueue(&mut self, id: TaskId);

    /// Enqueue a task at a specific priority level.
    ///
    /// Default implementation ignores priority and delegates to `enqueue()`,
    /// which is correct for schedulers that don't support priority (e.g., FIFO).
    fn enqueue_at(&mut self, id: TaskId, _priority: usize) {
        self.enqueue(id);
    }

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
#[derive(Default)]
pub struct PriorityScheduler {
    levels: [VecDeque<TaskId>; PRIORITY_LEVELS],
    count: usize,
}

impl Scheduler for PriorityScheduler {
    fn enqueue(&mut self, id: TaskId) {
        self.enqueue_at(id, PRIORITY_NORMAL);
    }

    fn enqueue_at(&mut self, id: TaskId, priority: usize) {
        let p = priority.min(PRIORITY_LEVELS - 1);
        self.levels[p].push_back(id);
        self.count += 1;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fifo_enqueue_dequeue() {
        let mut sched = FifoScheduler::default();
        sched.enqueue(TaskId(1));
        sched.enqueue(TaskId(2));
        sched.enqueue(TaskId(3));
        assert_eq!(sched.next(), Some(TaskId(1)));
        assert_eq!(sched.next(), Some(TaskId(2)));
        assert_eq!(sched.next(), Some(TaskId(3)));
        assert_eq!(sched.next(), None);
    }

    #[test]
    fn fifo_empty() {
        let mut sched = FifoScheduler::default();
        assert!(sched.is_empty());
        sched.enqueue(TaskId(0));
        assert!(!sched.is_empty());
        sched.next();
        assert!(sched.is_empty());
    }

    #[test]
    fn fifo_ready_count() {
        let mut sched = FifoScheduler::default();
        assert_eq!(sched.ready_count(), 0);
        sched.enqueue(TaskId(0));
        sched.enqueue(TaskId(1));
        assert_eq!(sched.ready_count(), 2);
        sched.next();
        assert_eq!(sched.ready_count(), 1);
    }

    #[test]
    fn priority_basic() {
        let mut sched = PriorityScheduler::default();
        sched.enqueue_at(TaskId(10), PRIORITY_LOW);
        sched.enqueue_at(TaskId(20), PRIORITY_HIGH);
        sched.enqueue_at(TaskId(30), PRIORITY_NORMAL);
        assert_eq!(sched.next(), Some(TaskId(20))); // HIGH first
        assert_eq!(sched.next(), Some(TaskId(30))); // NORMAL second
        assert_eq!(sched.next(), Some(TaskId(10))); // LOW last
    }

    #[test]
    fn priority_same_level() {
        let mut sched = PriorityScheduler::default();
        sched.enqueue_at(TaskId(1), PRIORITY_NORMAL);
        sched.enqueue_at(TaskId(2), PRIORITY_NORMAL);
        sched.enqueue_at(TaskId(3), PRIORITY_NORMAL);
        assert_eq!(sched.next(), Some(TaskId(1)));
        assert_eq!(sched.next(), Some(TaskId(2)));
        assert_eq!(sched.next(), Some(TaskId(3)));
    }

    #[test]
    fn priority_empty() {
        let sched = PriorityScheduler::default();
        assert!(sched.is_empty());
        assert_eq!(sched.ready_count(), 0);
    }

    #[test]
    fn priority_default_enqueue_uses_normal() {
        let mut sched = PriorityScheduler::default();
        sched.enqueue_at(TaskId(1), PRIORITY_HIGH);
        sched.enqueue(TaskId(2)); // should go to NORMAL
        sched.enqueue_at(TaskId(3), PRIORITY_LOW);
        assert_eq!(sched.next(), Some(TaskId(1)));
        assert_eq!(sched.next(), Some(TaskId(2)));
        assert_eq!(sched.next(), Some(TaskId(3)));
    }

    #[test]
    fn fifo_enqueue_at_ignores_priority() {
        // FifoScheduler's default enqueue_at delegates to enqueue (FIFO order).
        let mut sched = FifoScheduler::default();
        sched.enqueue_at(TaskId(1), PRIORITY_IDLE);
        sched.enqueue_at(TaskId(2), PRIORITY_HIGH);
        sched.enqueue_at(TaskId(3), PRIORITY_NORMAL);
        assert_eq!(sched.next(), Some(TaskId(1)));
        assert_eq!(sched.next(), Some(TaskId(2)));
        assert_eq!(sched.next(), Some(TaskId(3)));
    }

    #[test]
    fn priority_idle_runs_after_all_others() {
        let mut sched = PriorityScheduler::default();
        sched.enqueue_at(TaskId(1), PRIORITY_IDLE);
        sched.enqueue_at(TaskId(2), PRIORITY_LOW);
        sched.enqueue_at(TaskId(3), PRIORITY_NORMAL);
        sched.enqueue_at(TaskId(4), PRIORITY_HIGH);
        assert_eq!(sched.next(), Some(TaskId(4))); // HIGH
        assert_eq!(sched.next(), Some(TaskId(3))); // NORMAL
        assert_eq!(sched.next(), Some(TaskId(2))); // LOW
        assert_eq!(sched.next(), Some(TaskId(1))); // IDLE
        assert!(sched.is_empty());
    }

    #[test]
    fn priority_clamps_out_of_range() {
        // Priority values beyond PRIORITY_LEVELS-1 should be clamped to IDLE.
        let mut sched = PriorityScheduler::default();
        sched.enqueue_at(TaskId(1), 999);
        sched.enqueue_at(TaskId(2), PRIORITY_NORMAL);
        assert_eq!(sched.next(), Some(TaskId(2))); // NORMAL before clamped-to-IDLE
        assert_eq!(sched.next(), Some(TaskId(1)));
    }
}
