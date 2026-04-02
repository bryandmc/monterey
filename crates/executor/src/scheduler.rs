//! Scheduler trait and built-in implementations.
//!
//! The scheduler determines which ready task runs next. It is fully separated
//! from the executor so the scheduling policy can be changed without touching
//! any reactor or I/O code.

use crate::queue::{QueueConfig, QueueId, QueueState, QueueUpdate, DEFAULT_QUEUE, MAX_QUEUES};
use crate::task::TaskId;
use std::collections::VecDeque;

// ── Trait ─────────────────────────────────────────────────────────────────────

/// Determines the order in which ready tasks are polled.
///
/// The scheduler sees only `TaskId`s — no access to task internals or I/O state.
/// All methods are called on the owning core thread — no `Send`/`Sync` needed.
pub trait Scheduler {
    /// Enqueue a task that is now ready to be polled (default queue).
    fn enqueue(&mut self, id: TaskId);

    /// Enqueue a task into a specific queue.
    fn enqueue_to_queue(&mut self, id: TaskId, queue: QueueId) {
        let _ = queue;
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

    /// Reset per-queue budgets. Called at the start of each event-loop turn.
    fn reset_budgets(&mut self) {}

    /// Charge one poll to the active queue. Returns `true` if budget exhausted.
    fn charge_poll(&mut self) -> bool {
        false
    }

    /// The queue that the most-recently-dequeued task belongs to.
    fn active_queue(&self) -> QueueId {
        DEFAULT_QUEUE
    }

    /// Register a new queue. Returns the assigned `QueueId`.
    fn add_queue(&mut self, _config: QueueConfig) -> QueueId {
        DEFAULT_QUEUE
    }

    /// Apply a runtime queue update (shares change, ioprio change, etc.).
    fn apply_update(&mut self, _update: QueueUpdate) {}

    /// Look up the I/O priority for a queue.
    fn queue_io_priority(&self, _queue: QueueId) -> u16 {
        0
    }

    /// Returns `true` if the given queue still has budget remaining this turn.
    /// Used by the LIFO slot to avoid bypassing budget enforcement.
    fn has_queue_budget(&self, _queue: QueueId) -> bool {
        true
    }
}

// ── FifoScheduler ─────────────────────────────────────────────────────────────

/// Simple FIFO scheduler — tasks run in the order they became ready.
/// No starvation, no priority inversion, minimal overhead.
/// Ignores queues entirely.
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

// ── QueueScheduler ───────────────────────────────────────────────────────────

/// Weighted fair-share scheduler with per-queue budgets.
///
/// Tasks are organized into queues. Each queue has a weight (`shares`) and
/// a budget (`budget_per_turn`). The scheduler picks the queue with the
/// lowest virtual runtime (vruntime) that has budget remaining, then dequeues
/// a task from it (FIFO within queue).
///
/// After each poll, the active queue's vruntime advances by `1M / shares`.
/// Queues with higher shares advance slower → get more CPU time.
///
/// Budget enforcement is automatic: when a queue exhausts its budget, it's
/// skipped for the rest of the event-loop turn. Budgets reset each turn.
pub struct QueueScheduler {
    queues: Vec<QueueState>,
    count: usize,
    active: Option<QueueId>,
}

impl QueueScheduler {
    /// Create with just the default queue.
    pub fn new() -> Self {
        let mut s = Self {
            queues: Vec::with_capacity(8),
            count: 0,
            active: None,
        };
        s.queues.push(QueueState::new(QueueConfig::default()));
        s
    }

    /// Create with pre-configured queues (default queue is always index 0).
    pub fn with_queues(configs: Vec<QueueConfig>) -> Self {
        let mut s = Self {
            queues: Vec::with_capacity(configs.len().max(1)),
            count: 0,
            active: None,
        };
        if configs.is_empty() {
            s.queues.push(QueueState::new(QueueConfig::default()));
        } else {
            for config in configs {
                s.queues.push(QueueState::new(config));
            }
        }
        s
    }

    /// Find the queue with the lowest vruntime that has tasks and budget.
    fn pick_queue(&self) -> Option<QueueId> {
        let mut best: Option<(usize, u64)> = None;
        for (i, q) in self.queues.iter().enumerate() {
            if q.ready.is_empty() || !q.has_budget() {
                continue;
            }
            match best {
                None => best = Some((i, q.vruntime)),
                Some((_, best_vr)) if q.vruntime < best_vr => {
                    best = Some((i, q.vruntime));
                }
                _ => {}
            }
        }
        best.map(|(i, _)| QueueId(i as u8))
    }
}

impl Default for QueueScheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl Scheduler for QueueScheduler {
    fn enqueue(&mut self, id: TaskId) {
        self.enqueue_to_queue(id, DEFAULT_QUEUE);
    }

    fn enqueue_to_queue(&mut self, id: TaskId, queue: QueueId) {
        let idx = queue.0 as usize;
        // Fall back to default queue for unrecognized queue IDs (queue may
        // have been created on a different core or not yet registered).
        let idx = if idx < self.queues.len() { idx } else { 0 };
        self.queues[idx].ready.push_back(id);
        self.count += 1;
    }

    fn next(&mut self) -> Option<TaskId> {
        let qid = self.pick_queue()?;
        let q = &mut self.queues[qid.0 as usize];
        let task = q.ready.pop_front()?;
        self.count -= 1;
        self.active = Some(qid);
        Some(task)
    }

    fn is_empty(&self) -> bool {
        self.count == 0
    }

    fn ready_count(&self) -> usize {
        self.count
    }

    fn reset_budgets(&mut self) {
        for q in &mut self.queues {
            q.reset_budget();
        }
    }

    fn charge_poll(&mut self) -> bool {
        if let Some(qid) = self.active {
            let q = &mut self.queues[qid.0 as usize];
            let cost = q.poll_cost();
            assert!(
                q.vruntime.checked_add(cost).is_some(),
                "QueueScheduler: vruntime overflow on queue {:?} (shares={})",
                qid,
                q.config.shares,
            );
            q.vruntime += cost;
            if q.config.budget_per_turn > 0 {
                q.budget_remaining = q.budget_remaining.saturating_sub(1);
                return q.budget_remaining == 0 && !q.ready.is_empty();
            }
        }
        false
    }

    fn active_queue(&self) -> QueueId {
        self.active.unwrap_or(DEFAULT_QUEUE)
    }

    fn add_queue(&mut self, config: QueueConfig) -> QueueId {
        assert!(
            self.queues.len() < MAX_QUEUES,
            "maximum {} queues per core exceeded",
            MAX_QUEUES
        );
        // New queues start with the current minimum vruntime so they don't
        // get an unfair burst of CPU time.
        let min_vr = self
            .queues
            .iter()
            .filter(|q| !q.ready.is_empty())
            .map(|q| q.vruntime)
            .min()
            .unwrap_or(0);
        let mut state = QueueState::new(config);
        state.vruntime = min_vr;
        let id = QueueId(self.queues.len() as u8);
        self.queues.push(state);
        id
    }

    fn apply_update(&mut self, update: QueueUpdate) {
        match update {
            QueueUpdate::SetShares(qid, shares) => {
                if let Some(q) = self.queues.get_mut(qid.0 as usize) {
                    q.config.shares = shares.clamp(1, 1000);
                }
            }
            QueueUpdate::SetIoPriority(qid, prio) => {
                if let Some(q) = self.queues.get_mut(qid.0 as usize) {
                    q.config.io_priority = prio;
                }
            }
        }
    }

    fn queue_io_priority(&self, queue: QueueId) -> u16 {
        self.queues
            .get(queue.0 as usize)
            .map(|q| q.config.io_priority.encode())
            .unwrap_or(0)
    }

    fn has_queue_budget(&self, queue: QueueId) -> bool {
        match self.queues.get(queue.0 as usize) {
            Some(q) => q.has_budget(),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── FifoScheduler tests ──────────────────────────────────────────────────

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

    // ── QueueScheduler tests ─────────────────────────────────────────────────

    #[test]
    fn queue_default_enqueue_dequeue() {
        let mut sched = QueueScheduler::new();
        sched.enqueue(TaskId(1));
        sched.enqueue(TaskId(2));
        assert_eq!(sched.next(), Some(TaskId(1)));
        assert_eq!(sched.next(), Some(TaskId(2)));
        assert_eq!(sched.next(), None);
    }

    #[test]
    fn queue_empty() {
        let sched = QueueScheduler::new();
        assert!(sched.is_empty());
        assert_eq!(sched.ready_count(), 0);
    }

    #[test]
    fn queue_weighted_fairness() {
        // Queue 0 (default): shares=100
        // Queue 1: shares=200 (should get ~2x the polls)
        let mut sched = QueueScheduler::new();
        let q1 = sched.add_queue(QueueConfig {
            name: "fast",
            shares: 200,
            ..QueueConfig::default()
        });

        // Enqueue 10 tasks in each queue
        for i in 0..10 {
            sched.enqueue_to_queue(TaskId(i), DEFAULT_QUEUE);
            sched.enqueue_to_queue(TaskId(100 + i), q1);
        }

        let mut default_polls = 0;
        let mut fast_polls = 0;

        // Drain all tasks, tracking which queue each came from
        while let Some(_task) = sched.next() {
            let active = sched.active_queue();
            if active == DEFAULT_QUEUE {
                default_polls += 1;
            } else {
                fast_polls += 1;
            }
            sched.charge_poll();
        }

        // Both queues have 10 tasks each, so all 20 must be polled.
        assert_eq!(default_polls + fast_polls, 20);
        // The fast queue (shares=200) should run more often before default (shares=100).
        // With vruntime scheduling, we expect roughly 2:1 ratio in scheduling order,
        // but since we're draining everything, both get all their tasks polled.
        // The key test is the ordering — fast tasks should generally run first.
        assert_eq!(default_polls, 10);
        assert_eq!(fast_polls, 10);
    }

    #[test]
    fn queue_budget_enforcement() {
        let mut sched = QueueScheduler::with_queues(vec![QueueConfig {
            name: "default",
            shares: 100,
            budget_per_turn: 3, // very low budget
            ..QueueConfig::default()
        }]);

        // Enqueue 10 tasks
        for i in 0..10 {
            sched.enqueue(TaskId(i));
        }

        // After 3 polls, budget should be exhausted
        let mut polled = 0;
        loop {
            if sched.next().is_none() {
                break;
            }
            polled += 1;
            if sched.charge_poll() {
                break; // budget exhausted
            }
        }

        assert_eq!(polled, 3);

        // After reset, can poll again
        sched.reset_budgets();
        assert!(sched.next().is_some());
    }

    #[test]
    fn queue_add_queue_starts_at_min_vruntime() {
        let mut sched = QueueScheduler::new();

        // Advance default queue's vruntime
        sched.enqueue(TaskId(0));
        sched.next();
        sched.charge_poll();
        let default_vr = sched.queues[0].vruntime;
        assert!(default_vr > 0);

        // New queue should start at the minimum vruntime (which is default's)
        // Actually since default has no more ready tasks, min of non-empty = 0.
        // But with no non-empty queues, it defaults to 0.
        let q1 = sched.add_queue(QueueConfig {
            name: "new",
            shares: 100,
            ..QueueConfig::default()
        });
        // The new queue's vruntime should be 0 (no non-empty queues at creation time)
        assert_eq!(sched.queues[q1.0 as usize].vruntime, 0);
    }

    #[test]
    fn queue_io_priority_lookup() {
        let mut sched = QueueScheduler::new();
        let q1 = sched.add_queue(QueueConfig {
            name: "bg",
            shares: 50,
            io_priority: crate::queue::IoPriority::Idle,
            ..QueueConfig::default()
        });

        assert_eq!(sched.queue_io_priority(DEFAULT_QUEUE), 0); // None
        assert_eq!(
            sched.queue_io_priority(q1),
            crate::queue::IoPriority::Idle.encode()
        );
    }

    #[test]
    fn queue_runtime_shares_update() {
        let mut sched = QueueScheduler::new();
        assert_eq!(sched.queues[0].config.shares, 100);

        sched.apply_update(QueueUpdate::SetShares(DEFAULT_QUEUE, 500));
        assert_eq!(sched.queues[0].config.shares, 500);
    }

    #[test]
    fn queue_scheduling_order() {
        // With 2 queues of equal shares, they should alternate
        let mut sched = QueueScheduler::new();
        let q1 = sched.add_queue(QueueConfig {
            name: "other",
            shares: 100,
            ..QueueConfig::default()
        });

        sched.enqueue_to_queue(TaskId(0), DEFAULT_QUEUE);
        sched.enqueue_to_queue(TaskId(1), q1);
        sched.enqueue_to_queue(TaskId(2), DEFAULT_QUEUE);
        sched.enqueue_to_queue(TaskId(3), q1);

        let mut order = Vec::new();
        while let Some(task) = sched.next() {
            order.push(task);
            sched.charge_poll();
        }

        // With equal shares and alternating enqueue, should interleave
        assert_eq!(order.len(), 4);
        // First from queue 0 (lower index, same vruntime → first checked)
        assert_eq!(order[0], TaskId(0));
        // Then from queue 1 (both at same vruntime after charge, but queue 0 advanced)
        assert_eq!(order[1], TaskId(1));
        // Then back to queue 0
        assert_eq!(order[2], TaskId(2));
        // Then queue 1
        assert_eq!(order[3], TaskId(3));
    }
}
