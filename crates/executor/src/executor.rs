//! Core executor: task storage, wake dispatch, and the run loop.

use std::ptr::NonNull;
use std::task::Context;

use slab::Slab;

use crate::raw_task::{RawTask, TaskHeader};
use crate::scheduler::{Scheduler, PRIORITY_IDLE, PRIORITY_NORMAL};
use crate::task::{TaskId, TaskState};
use crate::typed_msg::TypedEnvelope;
use crate::waker::{create_waker, CURRENT_TASK_ID, PENDING_WAKES};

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
    /// Stores `(TaskId, priority)` so displaced tasks can be enqueued
    /// without borrowing the task slab.
    lifo_slot: Option<(TaskId, usize)>,
    /// Handler for application-level cross-core messages (64-bit payloads).
    pub(crate) app_message_handler: Option<Box<dyn Fn(u64)>>,
    /// Handler for typed cross-core messages ([`TypedEnvelope`] payloads).
    pub(crate) typed_message_handler: Option<Box<dyn Fn(TypedEnvelope)>>,
    /// Flag set when shutdown has been requested.
    pub(crate) shutdown: bool,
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
        }
    }

    /// Place a task in the LIFO slot (cache-hot scheduling) or enqueue to
    /// the scheduler. IDLE-priority tasks bypass the slot to prevent background
    /// work from preempting I/O completions.
    fn enqueue_or_lifo(&mut self, task_id: TaskId, priority: usize) {
        if priority >= PRIORITY_IDLE {
            self.scheduler.enqueue_at(task_id, priority);
            return;
        }
        if let Some((displaced_id, displaced_priority)) =
            self.lifo_slot.replace((task_id, priority))
        {
            self.scheduler.enqueue_at(displaced_id, displaced_priority);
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

    /// Spawn a task on this core at the given priority. Returns its `TaskId`.
    pub fn spawn_at<F>(&mut self, future: F, priority: usize) -> TaskId
    where
        F: std::future::Future<Output = ()> + 'static,
    {
        let id = TaskId(self.tasks.vacant_key());
        let waker = create_waker(id);
        let ptr = RawTask::allocate(future, priority as u8, waker);
        self.tasks.insert(ptr);
        self.scheduler.enqueue_at(id, priority);
        self.task_count += 1;
        id
    }

    /// Spawn a task on this core at NORMAL priority. Returns its `TaskId`.
    pub fn spawn<F>(&mut self, future: F) -> TaskId
    where
        F: std::future::Future<Output = ()> + 'static,
    {
        self.spawn_at(future, PRIORITY_NORMAL)
    }

    /// Wake a task by `TaskId` — called from the reactor's CQE dispatch path.
    ///
    /// Re-enqueues at the task's stored priority (sticky scheduling).
    pub fn wake(&mut self, task_id: TaskId) {
        let priority = match self.tasks.get(task_id.0) {
            Some(ptr) => {
                // SAFETY: single-threaded, pointer is valid.
                let header = unsafe { ptr.as_ref() };
                if header.state != TaskState::Waiting {
                    return;
                }
                header.priority as usize
            }
            None => return,
        };
        self.header_mut(task_id.0).state = TaskState::Ready;
        self.enqueue_or_lifo(task_id, priority);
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
                self.spawn_at((spawn_fn.make_future)(), spawn_fn.priority);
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
        crate::SPAWN_QUEUE.with(|q| {
            for entry in q.borrow_mut().drain(..) {
                // Extract data and suppress SpawnEntry::Drop (we're
                // transferring ownership of the RawTask to the slab).
                let ptr = entry.ptr;
                let priority = entry.priority;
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
                self.scheduler.enqueue_at(id, priority);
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
                let priority = match self.tasks.get(task_id.0) {
                    Some(ptr) => {
                        let header = unsafe { ptr.as_ref() };
                        if header.state != TaskState::Waiting {
                            continue;
                        }
                        header.priority as usize
                    }
                    None => continue,
                };
                self.header_mut(task_id.0).state = TaskState::Ready;
                self.enqueue_or_lifo(task_id, priority);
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
        self.drain_pending_wakes();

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

            // A just-polled task may have synchronously woken another task
            // via a channel send or Notify. Drain again so those tasks run
            // in the same turn.
            self.drain_pending_wakes();
        }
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
    /// Scheduling priority for the spawned task.
    pub priority: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::FifoScheduler;

    fn make_executor() -> Executor {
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
