//! Task spawning and JoinHandle.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::executor::Executor;
use crate::task::TaskId;
use crate::CURRENT_EXECUTOR;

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

/// Spawn a task on the current core and return a handle to its result.
///
/// Requires `'static` but NOT `Send` — a key advantage of thread-per-core.
pub fn spawn<F, T>(future: F) -> JoinHandle<T>
where
    F: Future<Output = T> + 'static,
    T: 'static,
{
    let state = JoinState::new();
    let handle = JoinHandle { state: state.clone() };
    let wrapper = JoinableTask { inner: future, state };

    CURRENT_EXECUTOR.with(|exec| {
        exec.borrow_mut()
            .as_mut()
            .expect("spawn called outside of a monterey runtime")
            .spawn(wrapper);
    });

    handle
}
