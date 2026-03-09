//! Task spawning and JoinHandle.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::raw_task::RawTask;
use crate::scheduler::{PRIORITY_IDLE, PRIORITY_NORMAL};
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

/// Spawn a task on the current core at the given priority.
///
/// Requires `'static` but NOT `Send` — a key advantage of thread-per-core.
///
/// # Examples
///
/// ```ignore
/// use monterey::{spawn_with_priority, PRIORITY_HIGH};
///
/// spawn_with_priority(async {
///     // high-priority request handling
/// }, PRIORITY_HIGH);
/// ```
pub fn spawn_with_priority<F, T>(future: F, priority: usize) -> JoinHandle<T>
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
    let ptr = RawTask::allocate(wrapper, priority as u8, Waker::noop().clone());

    SPAWN_QUEUE.with(|q| {
        q.borrow_mut().push(crate::SpawnEntry { ptr, priority });
    });

    handle
}

/// Spawn a task on the current core at NORMAL priority.
///
/// Requires `'static` but NOT `Send` — a key advantage of thread-per-core.
///
/// # Examples
///
/// ```ignore
/// let handle = spawn(async { 42 });
/// let result = handle.await;  // 42
/// ```
pub fn spawn<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    spawn_with_priority(future, PRIORITY_NORMAL)
}

/// Spawn a background task that only runs when no higher-priority tasks are ready.
///
/// Equivalent to `spawn_with_priority(future, PRIORITY_IDLE)`.
pub fn spawn_background<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    spawn_with_priority(future, PRIORITY_IDLE)
}

/// Yield execution, re-enqueueing the current task at its original priority.
///
/// An IDLE task remains IDLE after yielding. Useful for long-running
/// background work that wants to cooperatively yield to higher-priority tasks.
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
