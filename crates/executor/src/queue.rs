//! Task queues: named, weighted-fair-share scheduling units.
//!
//! A `TaskQueue` controls CPU scheduling (shares, budget) and I/O priority
//! for tasks spawned into it. Queues are created dynamically at runtime
//! from any task — no upfront configuration needed.
//!
//! ```
//! monterey::run(|| {
//!     monterey::spawn(async {
//!         use monterey_executor::{TaskQueue, IoPriority, spawn};
//!
//!         let q = TaskQueue::build("compaction")
//!             .shares(50)
//!             .io_priority(IoPriority::Idle)
//!             .create();
//!
//!         q.spawn(async { /* compaction work */ });
//!
//!         // Or scope — all spawns inside inherit this queue:
//!         q.run(async {
//!             spawn(async { /* inherits "compaction" */ });
//!         }).await;
//! #       monterey::request_shutdown();
//!     });
//! }).unwrap();
//! ```

use std::cell::Cell;
use std::collections::VecDeque;
use std::future::Future;

use crate::spawn::JoinHandle;
use crate::task::TaskId;

// ── QueueId ──────────────────────────────────────────────────────────────────

/// Identifies a task queue. Lightweight (1 byte), Copy.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
#[repr(transparent)]
pub struct QueueId(pub u8);

/// The default queue — all tasks land here unless explicitly assigned.
pub const DEFAULT_QUEUE: QueueId = QueueId(0);

/// Maximum number of queues per core.
pub const MAX_QUEUES: usize = 64;

// ── IoPriority ───────────────────────────────────────────────────────────────

/// I/O priority stamped onto SQEs submitted by tasks in this queue.
///
/// Maps to Linux `ioprio` values consumed by BFQ/mq-deadline schedulers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoPriority {
    /// No I/O priority hint (kernel default).
    None,
    /// Best-effort class. `level` 0 (highest) through 7 (lowest).
    BestEffort(u8),
    /// Idle class — only serviced when no other I/O is pending.
    Idle,
}

impl IoPriority {
    /// Encode to the kernel's 16-bit ioprio format.
    ///
    /// Layout: `(class << 13) | level`
    /// - IOPRIO_CLASS_BE  = 2
    /// - IOPRIO_CLASS_IDLE = 3
    pub fn encode(self) -> u16 {
        match self {
            IoPriority::None => 0,
            IoPriority::BestEffort(level) => (2 << 13) | (level as u16 & 7),
            IoPriority::Idle => 3 << 13,
        }
    }
}

// ── QueueConfig ──────────────────────────────────────────────────────────────

/// Configuration for a task queue.
#[derive(Clone, Debug)]
pub struct QueueConfig {
    /// Human-readable name (for debugging/metrics).
    pub name: &'static str,
    /// Scheduling weight (1-1000). Higher = more CPU time.
    /// A queue with shares=200 gets 2x the CPU of shares=100.
    pub shares: u32,
    /// I/O priority applied to SQEs from this queue's tasks.
    pub io_priority: IoPriority,
    /// Max polls per event-loop turn before forced yield. 0 = unlimited.
    pub budget_per_turn: u32,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            name: "default",
            shares: 100,
            io_priority: IoPriority::None,
            budget_per_turn: 128,
        }
    }
}

// ── QueueState (scheduler internals) ─────────────────────────────────────────

/// Per-queue runtime state, owned by the `QueueScheduler`.
pub(crate) struct QueueState {
    pub config: QueueConfig,
    /// Virtual runtime — lower means "owed more CPU time".
    /// Incremented by `1_000_000 / shares` per poll.
    pub vruntime: u64,
    /// Remaining budget for this event-loop turn.
    pub budget_remaining: u32,
    /// Ready tasks in this queue (FIFO within queue).
    pub ready: VecDeque<TaskId>,
}

impl QueueState {
    pub fn new(config: QueueConfig) -> Self {
        let budget = config.budget_per_turn;
        Self {
            config,
            vruntime: 0,
            budget_remaining: budget,
            ready: VecDeque::new(),
        }
    }

    /// Cost per poll: lower shares = higher cost = advances vruntime faster.
    #[inline]
    pub fn poll_cost(&self) -> u64 {
        1_000_000 / self.config.shares.max(1) as u64
    }

    /// Reset budget at the start of each event-loop turn.
    pub fn reset_budget(&mut self) {
        self.budget_remaining = self.config.budget_per_turn;
    }

    /// Has budget remaining (0 = unlimited).
    #[inline]
    pub fn has_budget(&self) -> bool {
        self.config.budget_per_turn == 0 || self.budget_remaining > 0
    }
}

// ── CURRENT_QUEUE TLS ────────────────────────────────────────────────────────

// Note: CURRENT_QUEUE uses TLS (Cell<u8>) because spawn() is a free function
// called from user code without access to the executor. This is the same
// pattern as CURRENT_TASK_ID and CORE_ID — a single Cell<u8> read is ~1ns.
//
// I/O priority is stored on the Reactor (inside CoreContext) instead, since
// push_sqe() already accesses the reactor via cached raw pointer (zero TLS).

thread_local! {
    /// The queue ID of the currently-executing task.
    /// Set by the executor before polling each task, read by `spawn()` for inheritance.
    pub static CURRENT_QUEUE: Cell<u8> = const { Cell::new(0) };
}

// ── TaskQueue (user-facing API) ──────────────────────────────────────────────

/// A handle to a task queue on the current core.
///
/// Created dynamically from any task. `!Send` — lives on one core.
pub struct TaskQueue {
    id: QueueId,
}

impl TaskQueue {
    /// Create a builder for a new task queue with the given name.
    pub fn build(name: &'static str) -> TaskQueueBuilder {
        TaskQueueBuilder {
            config: QueueConfig {
                name,
                ..QueueConfig::default()
            },
        }
    }

    /// Get this queue's ID.
    pub fn id(&self) -> QueueId {
        self.id
    }

    /// Spawn a future into this queue.
    pub fn spawn<F, T>(&self, future: F) -> JoinHandle<T>
    where
        F: Future<Output = T> + 'static,
        T: 'static,
    {
        crate::spawn::spawn_on_queue(self.id, future)
    }

    /// Run a future in this queue's context — all `spawn()` calls inside
    /// inherit this queue automatically via TLS.
    pub async fn run<F, T>(&self, future: F) -> T
    where
        F: Future<Output = T>,
    {
        let prev = CURRENT_QUEUE.with(|q| {
            let prev = q.get();
            q.set(self.id.0);
            prev
        });
        let result = future.await;
        CURRENT_QUEUE.with(|q| q.set(prev));
        result
    }

    /// Update this queue's shares at runtime.
    pub fn set_shares(&self, shares: u32) {
        QUEUE_UPDATES.with(|q| {
            let updates = unsafe { &mut *q.get() };
            updates.push(QueueUpdate::SetShares(self.id, shares));
        });
    }

    /// Update this queue's I/O priority at runtime.
    pub fn set_io_priority(&self, priority: IoPriority) {
        QUEUE_UPDATES.with(|q| {
            let updates = unsafe { &mut *q.get() };
            updates.push(QueueUpdate::SetIoPriority(self.id, priority));
        });
    }
}

// ── TaskQueueBuilder ─────────────────────────────────────────────────────────

/// Builder for configuring a `TaskQueue` before creation.
pub struct TaskQueueBuilder {
    config: QueueConfig,
}

impl TaskQueueBuilder {
    /// Set scheduling weight (1-1000, default 100).
    pub fn shares(mut self, shares: u32) -> Self {
        self.config.shares = shares.clamp(1, 1000);
        self
    }

    /// Set I/O priority for SQEs from this queue's tasks.
    pub fn io_priority(mut self, priority: IoPriority) -> Self {
        self.config.io_priority = priority;
        self
    }

    /// Set max polls per event-loop turn (default 128, 0 = unlimited).
    pub fn budget(mut self, budget: u32) -> Self {
        self.config.budget_per_turn = budget;
        self
    }

    /// Finalize and register the queue on the current core.
    ///
    /// # Panics
    /// Panics if MAX_QUEUES have already been created on this core.
    pub fn create(self) -> TaskQueue {
        QUEUE_CREATES.with(|q| {
            let creates = unsafe { &mut *q.get() };
            creates.push(self.config);
        });
        let id = NEXT_QUEUE_ID.with(|n| {
            let id = n.get();
            assert!(
                (id as usize) < MAX_QUEUES,
                "maximum {} queues per core exceeded (would allocate QueueId({}))",
                MAX_QUEUES,
                id
            );
            n.set(id + 1);
            id
        });
        TaskQueue {
            id: QueueId(id),
        }
    }
}

// ── Deferred queue operations ────────────────────────────────────────────────

/// Pending queue modifications, drained by the executor each turn.
pub enum QueueUpdate {
    SetShares(QueueId, u32),
    SetIoPriority(QueueId, IoPriority),
}

thread_local! {
    /// Pending queue creations — drained by the executor.
    pub(crate) static QUEUE_CREATES: std::cell::UnsafeCell<Vec<QueueConfig>> =
        const { std::cell::UnsafeCell::new(Vec::new()) };

    /// Pending queue updates — drained by the executor.
    pub(crate) static QUEUE_UPDATES: std::cell::UnsafeCell<Vec<QueueUpdate>> =
        const { std::cell::UnsafeCell::new(Vec::new()) };

    /// Monotonic counter for assigning queue IDs.
    /// Starts at 1 (0 = DEFAULT_QUEUE, pre-created).
    static NEXT_QUEUE_ID: Cell<u8> = const { Cell::new(1) };
}
