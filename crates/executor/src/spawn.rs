//! Task spawning and JoinHandle.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::queue::{QueueId, CURRENT_QUEUE};
use crate::raw_task::RawTask;
use crate::SPAWN_QUEUE;

// ── JoinState ─────────────────────────────────────────────────────────────────

pub(crate) struct JoinState<T> {
    result: Cell<Option<T>>,
    waker: RefCell<Option<Waker>>,
}

impl<T> JoinState<T> {
    fn new() -> Rc<Self> {
        Rc::new(Self {
            result: Cell::new(None),
            waker: RefCell::new(None),
        })
    }

    /// Called by the child task wrapper when the inner future resolves.
    fn complete(&self, value: T) {
        self.result.set(Some(value));
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }
}

// ── JoinHandle ────────────────────────────────────────────────────────────────

/// A future that resolves to the output of a spawned task.
///
/// `JoinHandle<T>` is `!Send` — it can only be awaited on the core that
/// spawned the task. For cross-core results, use `RemoteJoinHandle`.
pub struct JoinHandle<T> {
    state: Rc<JoinState<T>>,
}

impl<T: 'static> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
        if let Some(val) = self.state.result.take() {
            return Poll::Ready(val);
        }
        *self.state.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
}

// ── JoinableTask wrapper ──────────────────────────────────────────────────────

/// Wraps a user future, notifying the `JoinHandle` on completion.
struct JoinableTask<F: Future> {
    inner: F,
    state: Rc<JoinState<F::Output>>,
}

impl<F: Future + 'static> Future for JoinableTask<F>
where
    F::Output: 'static,
{
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // SAFETY: structural pinning — `inner` is pinned because `self` is.
        let this = unsafe { self.get_unchecked_mut() };
        match unsafe { Pin::new_unchecked(&mut this.inner) }.poll(cx) {
            Poll::Ready(val) => {
                this.state.complete(val);
                Poll::Ready(())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

// ── Public API ────────────────────────────────────────────────────────────────

/// Spawn a task into a specific queue.
///
/// The task is enqueued into the given queue for weighted fair-share scheduling.
pub fn spawn_on_queue<F, T>(queue: QueueId, future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    let state = JoinState::new();
    let handle = JoinHandle {
        state: state.clone(),
    };
    let wrapper = JoinableTask {
        inner: future,
        state,
    };

    // Allocate with a placeholder (noop) waker — the real waker is patched
    // by drain_spawn_queue() once the TaskId/slab index is known.
    let ptr = RawTask::allocate(wrapper, queue.0, Waker::noop().clone());

    SPAWN_QUEUE.with(|q| {
        q.borrow_mut().push(crate::SpawnEntry {
            ptr,
            queue_id: queue.0,
        });
    });

    handle
}

/// Spawn a task on the current core, inheriting the parent's queue.
///
/// If called from within a `TaskQueue::run()` scope, the new task lands in
/// that queue. Otherwise it goes to the default queue.
///
/// Requires `'static` but NOT `Send` — a key advantage of thread-per-core.
///
/// # Examples
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         let handle = monterey_executor::spawn(async { 42 });
///         let result = handle.await;
///         assert_eq!(result, 42);
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub fn spawn<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    let queue = CURRENT_QUEUE.with(|q| QueueId(q.get()));
    spawn_on_queue(queue, future)
}

/// Yield execution, re-enqueueing the current task in its queue.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Cooperative preemption point.
///
/// No-op if preemption is not needed (single TLS read). Yields if the
/// executor's wall-clock preemption timer has fired or the current queue's
/// budget has been exceeded.
///
/// Insert this in hot loops to give other tasks a chance to run:
///
/// ```ignore
/// for item in big_batch {
///     process(item).await;
///     monterey_executor::yield_if_needed().await;
/// }
/// ```
pub async fn yield_if_needed() {
    if monterey_reactor::need_preempt() {
        yield_now().await;
    }
}
