//! Core executor: task storage, wake dispatch, and the run loop.

use std::ptr::NonNull;
use std::task::Context;
use std::time::{Duration, Instant};

use slab::Slab;

use crate::queue::{QueueId, CURRENT_QUEUE, DEFAULT_QUEUE, QUEUE_CREATES, QUEUE_UPDATES};
use crate::raw_task::{RawTask, TaskHeader};
use crate::scheduler::Scheduler;
use crate::task::{TaskId, TaskState};
use crate::typed_msg::TypedEnvelope;
use crate::waker::{create_waker, CURRENT_TASK_ID, PENDING_WAKES};

/// Default wall-clock budget per `run_ready()` pass.
const DEFAULT_PREEMPT_TIMER: Duration = Duration::from_millis(10);

/// Per-core async task executor.
///
/// Owns task storage and drives futures. All scheduling policy is delegated
/// to the `Scheduler` — the executor doesn't know or care which task comes next.
pub struct Executor {
    pub(crate) core_id: usize,
    pub(crate) tasks: Slab<NonNull<TaskHeader>>,
    pub(crate) scheduler: Box<dyn Scheduler>,
    pub(crate) task_count: usize,
    /// LIFO slot: cache-hot task from the most recent I/O completion.
    /// Checked before the scheduler queue in `run_ready()`.
    /// Stores `(TaskId, QueueId)` so displaced tasks can be enqueued
    /// without borrowing the task slab.
    lifo_slot: Option<(TaskId, QueueId)>,
    /// Handler for application-level cross-core messages (64-bit payloads).
    pub(crate) app_message_handler: Option<Box<dyn Fn(u64)>>,
    /// Handler for typed cross-core messages ([`TypedEnvelope`] payloads).
    pub(crate) typed_message_handler: Option<Box<dyn Fn(TypedEnvelope)>>,
    /// Flag set when shutdown has been requested.
    pub(crate) shutdown: bool,
    /// Wall-clock budget per `run_ready()` pass.
    preempt_timer: Duration,
}

impl Executor {
    pub fn new(core_id: usize, scheduler: Box<dyn Scheduler>) -> Self {
        Self {
            core_id,
            tasks: Slab::new(),
            scheduler,
            task_count: 0,
            lifo_slot: None,
            app_message_handler: None,
            typed_message_handler: None,
            shutdown: false,
            preempt_timer: DEFAULT_PREEMPT_TIMER,
        }
    }

    /// Set the wall-clock budget per `run_ready()` pass.
    pub fn set_preempt_timer(&mut self, duration: Duration) {
        self.preempt_timer = duration;
    }

    /// Place a task in the LIFO slot (cache-hot scheduling) or enqueue to
    /// the scheduler.
    fn enqueue_or_lifo(&mut self, task_id: TaskId, queue_id: QueueId) {
        if let Some((displaced_id, displaced_queue)) =
            self.lifo_slot.replace((task_id, queue_id))
        {
            self.scheduler.enqueue_to_queue(displaced_id, displaced_queue);
        }
    }

    /// Access the header of a task by slab index.
    #[inline]
    #[cfg(test)]
    fn header(&self, idx: usize) -> &TaskHeader {
        // SAFETY: single-threaded, pointer is valid while in the slab.
        unsafe { self.tasks[idx].as_ref() }
    }

    /// Access the header of a task mutably by slab index.
    ///
    /// # Safety
    /// The pointer in the slab must be valid (always true while the entry exists).
    #[inline]
    fn header_mut(&mut self, idx: usize) -> &mut TaskHeader {
        // SAFETY: single-threaded, pointer is valid while in the slab.
        unsafe { self.tasks[idx].as_mut() }
    }

    /// Spawn a task on this core into the given queue. Returns its `TaskId`.
    pub fn spawn_in_queue<F>(&mut self, future: F, queue_id: QueueId) -> TaskId
    where
        F: std::future::Future<Output = ()> + 'static,
    {
        let id = TaskId(self.tasks.vacant_key());
        let waker = create_waker(id);
        let ptr = RawTask::allocate(future, queue_id.0, waker);
        self.tasks.insert(ptr);
        self.scheduler.enqueue_to_queue(id, queue_id);
        self.task_count += 1;
        id
    }

    /// Spawn a task on this core in the default queue. Returns its `TaskId`.
    pub fn spawn<F>(&mut self, future: F) -> TaskId
    where
        F: std::future::Future<Output = ()> + 'static,
    {
        self.spawn_in_queue(future, DEFAULT_QUEUE)
    }

    /// Wake a task by `TaskId` — called from the reactor's CQE dispatch path.
    ///
    /// Re-enqueues into the task's stored queue (sticky scheduling).
    pub fn wake(&mut self, task_id: TaskId) {
        let queue_id = match self.tasks.get(task_id.0) {
            Some(ptr) => {
                // SAFETY: single-threaded, pointer is valid.
                let header = unsafe { ptr.as_ref() };
                if header.state != TaskState::Waiting {
                    return;
                }
                QueueId(header.queue_id)
            }
            None => return,
        };
        self.header_mut(task_id.0).state = TaskState::Ready;
        self.enqueue_or_lifo(task_id, queue_id);
    }

    /// Handle a cross-core MSG_RING CQE.
    ///
    /// `result` encodes the `MsgType`; `payload` carries the 64-bit message.
    pub fn handle_msg_ring_cqe(&mut self, result: i32, payload: u64) {
        match result as u32 {
            1 => {
                // RemoteWake
                let task_id = TaskId(payload as usize);
                self.wake(task_id);
            }
            2 => {
                // SpawnRemote — payload is a pointer to a heap-allocated SpawnPayload.
                // SAFETY: the sender Box::into_raw'd this payload.
                let spawn_fn: Box<SpawnPayload> =
                    unsafe { Box::from_raw(payload as *mut SpawnPayload) };
                self.spawn_in_queue((spawn_fn.make_future)(), spawn_fn.queue_id);
            }
            3 => {
                // AppMessage
                if let Some(ref handler) = self.app_message_handler {
                    handler(payload);
                }
            }
            4 => {
                // Shutdown
                self.initiate_shutdown();
            }
            5 => {
                // TypedMessage — payload is a pointer to a heap-allocated TypedEnvelope.
                // SAFETY: the sender Box::into_raw'd this envelope.
                let envelope: Box<TypedEnvelope> =
                    unsafe { Box::from_raw(payload as *mut TypedEnvelope) };
                if let Some(ref handler) = self.typed_message_handler {
                    handler(*envelope);
                } else {
                    // No handler registered — drop the contained message to avoid leaks.
                    unsafe {
                        envelope.drop_data();
                    }
                }
            }
            6 => {
                // ChannelMessage — payload is a pointer to a ChannelEnvelope.
                // The envelope carries monomorphized function pointers that
                // handle dispatch directly (no registry, no handler).
                // SAFETY: the sender Box::into_raw'd this envelope.
                let envelope = unsafe {
                    Box::from_raw(payload as *mut crate::cross_core::ChannelEnvelope)
                };
                unsafe { (envelope.push_fn)(envelope.inbox, envelope.data) };
            }
            7 => {
                // ChannelClose — payload is a pointer to a CloseEnvelope.
                // SAFETY: the sender Box::into_raw'd this envelope.
                let envelope = unsafe {
                    Box::from_raw(payload as *mut crate::cross_core::CloseEnvelope)
                };
                unsafe {
                    (envelope.close_fn)(envelope.inbox);
                    (envelope.rc_drop_fn)(envelope.rc_ptr);
                };
            }
            8 => {
                // BufferTransfer — envelope carries push_fn for direct dispatch.
                let envelope = unsafe {
                    *Box::from_raw(payload as *mut crate::cross_core::BufferTransferEnvelope)
                };
                unsafe { (envelope.push_fn)(envelope.inbox, envelope) };
            }
            9 => {
                // BufferReturn — payload encodes (pool_id, index).
                // Release buffer back to its origin pool on this core.
                let pool_id = monterey_buffers::PoolId((payload >> 16) as u8);
                let index = payload as u16;
                let pool = monterey_reactor::waiting_pool(pool_id);
                monterey_buffers::BufferPool::release(
                    &mut *pool.borrow_mut(),
                    index,
                );
            }
            10 => {
                // BufferChannelClose — envelope carries close_fn + rc_drop_fn.
                let envelope = unsafe {
                    Box::from_raw(payload as *mut crate::cross_core::BufferCloseEnvelope)
                };
                unsafe {
                    (envelope.close_fn)(envelope.inbox);
                    (envelope.rc_drop_fn)(envelope.rc_ptr);
                };
            }
            _ => {
                // Unknown message type — ignore.
            }
        }
    }

    pub fn core_id(&self) -> usize {
        self.core_id
    }

    pub fn set_app_message_handler(&mut self, handler: Box<dyn Fn(u64)>) {
        self.app_message_handler = Some(handler);
    }

    pub fn set_typed_message_handler(&mut self, handler: Box<dyn Fn(TypedEnvelope)>) {
        self.typed_message_handler = Some(handler);
    }


    pub fn deliver_app_message(&self, payload: u64) {
        if let Some(ref handler) = self.app_message_handler {
            handler(payload);
        }
    }

    pub fn initiate_shutdown(&mut self) {
        self.shutdown = true;
    }

    pub fn is_shutdown(&self) -> bool {
        self.shutdown
    }

    /// True when no tasks are ready to poll.
    pub fn is_idle(&self) -> bool {
        self.lifo_slot.is_none() && self.scheduler.is_empty()
    }

    pub fn task_count(&self) -> usize {
        self.task_count
    }

    /// Drain the thread-local spawn queue into this executor.
    ///
    /// Futures pushed by `spawn()` during task execution (or init) land in
    /// `SPAWN_QUEUE`. This method moves them into the executor's slab and
    /// enqueues them for scheduling.
    pub fn drain_spawn_queue(&mut self) {
        // First, process any pending queue creations.
        QUEUE_CREATES.with(|q| {
            let creates = unsafe { &mut *q.get() };
            for config in creates.drain(..) {
                self.scheduler.add_queue(config);
            }
        });

        // Process pending queue updates.
        QUEUE_UPDATES.with(|q| {
            let updates = unsafe { &mut *q.get() };
            for update in updates.drain(..) {
                self.scheduler.apply_update(update);
            }
        });

        crate::SPAWN_QUEUE.with(|q| {
            for entry in q.borrow_mut().drain(..) {
                // Extract data and suppress SpawnEntry::Drop (we're
                // transferring ownership of the RawTask to the slab).
                let ptr = entry.ptr;
                let queue_id = QueueId(entry.queue_id);
                std::mem::forget(entry);

                let id = TaskId(self.tasks.vacant_key());
                let waker = create_waker(id);
                // Patch the placeholder waker with the real one now that we
                // know the TaskId/slab index.
                // SAFETY: ptr is valid, single-threaded.
                unsafe {
                    (*ptr.as_ptr()).waker = waker;
                }
                self.tasks.insert(ptr);
                self.scheduler.enqueue_to_queue(id, queue_id);
                self.task_count += 1;
            }
        });
    }

    // ── Wake queue drain ─────────────────────────────────────────────────────

    /// Drain the thread-local wake queue into the ready queue.
    /// Called at the start of each executor turn, before `run_ready()`.
    pub fn drain_pending_wakes(&mut self) {
        PENDING_WAKES.with(|q| {
            // SAFETY: single-threaded, no concurrent access.
            let queue = unsafe { &mut *q.get() };
            while let Some(task_id) = queue.pop_front() {
                let queue_id = match self.tasks.get(task_id.0) {
                    Some(ptr) => {
                        let header = unsafe { ptr.as_ref() };
                        if header.state != TaskState::Waiting {
                            continue;
                        }
                        QueueId(header.queue_id)
                    }
                    None => continue,
                };
                self.header_mut(task_id.0).state = TaskState::Ready;
                self.enqueue_or_lifo(task_id, queue_id);
            }
        });
    }

    // ── Run loop ─────────────────────────────────────────────────────────────

    /// Poll all ready tasks once, in scheduler order.
    ///
    /// New tasks may become ready during this pass (via channel sends, etc.).
    /// `drain_pending_wakes()` is called before and between each task to capture
    /// synchronous wakeups posted by the previous task's poll.
    pub fn run_ready(&mut self) {
        self.scheduler.reset_budgets();
        monterey_reactor::set_need_preempt(false);
        self.drain_pending_wakes();

        let deadline = Instant::now() + self.preempt_timer;
        let mut polls = 0u32;

        loop {
            // Check LIFO slot first (cache-hot from recent I/O completion),
            // then fall back to the scheduler queue.
            let task_id = match self.lifo_slot.take() {
                Some((id, _)) => id,
                None => match self.scheduler.next() {
                    Some(id) => id,
                    None => break,
                },
            };

            // The task may no longer exist (e.g., completed and removed by a
            // previous iteration). Skip silently.
            if !self.tasks.contains(task_id.0) {
                continue;
            }

            let ptr = self.tasks[task_id.0];
            // SAFETY: single-threaded, pointer is valid while in the slab.
            let header = unsafe { ptr.as_ref() };

            // Set TLS for queue inheritance and I/O priority.
            let queue_id = QueueId(header.queue_id);
            CURRENT_QUEUE.with(|q| q.set(queue_id.0));
            // Set I/O priority on the reactor (via CoreContext pointer).
            let ioprio = self.scheduler.queue_io_priority(queue_id);
            monterey_reactor::set_current_io_priority(ioprio);

            let mut cx = Context::from_waker(&header.waker);

            CURRENT_TASK_ID.with(|id| id.set(task_id.0));
            // SAFETY: vtable.poll is safe to call with this pointer.
            let poll_result = unsafe { (header.vtable.poll)(ptr, &mut cx) };
            CURRENT_TASK_ID.with(|id| id.set(usize::MAX));

            match poll_result {
                std::task::Poll::Pending => {
                    // SAFETY: single-threaded, pointer is valid.
                    unsafe { (*ptr.as_ptr()).state = TaskState::Waiting };
                }
                std::task::Poll::Ready(()) => {
                    // Task completed — remove from slab, then drop the allocation.
                    self.scheduler.on_complete(task_id);
                    self.tasks.remove(task_id.0);
                    self.task_count -= 1;
                    // SAFETY: we own the allocation, remove it from slab first.
                    unsafe { (header.vtable.drop)(ptr) };
                }
            }

            // Charge the poll to the active queue's budget.
            // LIFO slot tasks also count against budget — otherwise a
            // hot queue could monopolize the CPU via repeated LIFO hits.
            if self.scheduler.charge_poll() {
                // Budget exhausted for this queue — move on. Other queues
                // may still have budget. The scheduler's next() will skip
                // the exhausted queue.
            }

            // A just-polled task may have synchronously woken another task
            // via a channel send or Notify. Drain again so those tasks run
            // in the same turn.
            self.drain_pending_wakes();

            // Wall-clock preemption: check every 8 polls to amortize
            // the cost of Instant::now().
            polls += 1;
            if polls & 7 == 0 && Instant::now() >= deadline {
                monterey_reactor::set_need_preempt(true);
                break;
            }
        }

        // Reset I/O priority to default at end of run.
        monterey_reactor::set_current_io_priority(0);
    }
}

impl Drop for Executor {
    fn drop(&mut self) {
        for (_, ptr) in self.tasks.iter() {
            // SAFETY: each pointer is a valid RawTask allocation.
            unsafe {
                let header = ptr.as_ref();
                (header.vtable.drop)(*ptr);
            }
        }
        // Clear the slab so it doesn't try to drop NonNull pointers
        // (which are Copy and have no Drop, but we don't want stale entries).
        self.tasks.clear();
    }
}

/// Type-erased future factory for remote task spawning via MSG_RING.
pub struct SpawnPayload {
    pub make_future: Box<
        dyn FnOnce() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>> + Send,
    >,
    /// Queue to spawn the task into on the target core.
    pub queue_id: QueueId,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::FifoScheduler;

    fn make_executor() -> Executor {
        // Set CORE_ID so waker encoding doesn't hit the debug_assert.
        crate::CORE_ID.with(|id| id.set(0));
        Executor::new(0, Box::new(FifoScheduler::default()))
    }

    #[test]
    fn executor_spawn() {
        let mut exec = make_executor();
        assert_eq!(exec.task_count(), 0);
        let id = exec.spawn(async {});
        assert_eq!(id, TaskId(0));
        assert_eq!(exec.task_count(), 1);
    }

    #[test]
    fn executor_wake() {
        let mut exec = make_executor();
        let id = exec.spawn(std::future::pending::<()>());
        // Task starts as Ready (enqueued by spawn).
        // Simulate running it once so it becomes Waiting.
        exec.header_mut(id.0).state = TaskState::Waiting;
        exec.wake(id);
        assert_eq!(exec.header(id.0).state, TaskState::Ready);
    }

    #[test]
    fn executor_is_idle() {
        let mut exec = make_executor();
        assert!(exec.is_idle());
        exec.spawn(async {});
        assert!(!exec.is_idle());
    }

    #[test]
    fn executor_shutdown() {
        let mut exec = make_executor();
        assert!(!exec.is_shutdown());
        exec.initiate_shutdown();
        assert!(exec.is_shutdown());
    }

    #[test]
    fn executor_core_id() {
        let exec = Executor::new(7, Box::new(FifoScheduler::default()));
        assert_eq!(exec.core_id(), 7);
    }
}
