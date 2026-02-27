//! Async barrier — blocks until N tasks arrive, then releases all.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

struct Inner {
    threshold: usize,
    count: usize,
    generation: u64,
    waiters: Vec<Waker>,
}

/// Async barrier that blocks until `count` tasks have called [`wait()`](Barrier::wait).
///
/// `!Send`, `!Sync`, no atomics — only usable on the core that created it.
/// Can be cloned; all clones share the same barrier state.
pub struct Barrier {
    inner: Rc<RefCell<Inner>>,
}

impl Barrier {
    /// Create a barrier that releases after `count` tasks arrive.
    ///
    /// # Panics
    ///
    /// Panics if `count` is 0.
    pub fn new(count: usize) -> Self {
        assert!(count > 0, "barrier count must be at least 1");
        Self {
            inner: Rc::new(RefCell::new(Inner {
                threshold: count,
                count: 0,
                generation: 0,
                waiters: Vec::new(),
            })),
        }
    }

    /// Wait until all `count` tasks have called `wait()`.
    ///
    /// Exactly one task receives a [`BarrierWaitResult`] where
    /// [`is_leader()`](BarrierWaitResult::is_leader) returns `true` — the
    /// task that tips the count over the threshold.
    pub async fn wait(&self) -> BarrierWaitResult {
        WaitFuture {
            inner: Rc::clone(&self.inner),
            registered: false,
            generation: 0,
        }
        .await
    }
}

impl Clone for Barrier {
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

/// Result returned by [`Barrier::wait()`].
pub struct BarrierWaitResult {
    leader: bool,
}

impl BarrierWaitResult {
    /// Returns `true` for exactly one task per barrier round.
    pub fn is_leader(&self) -> bool {
        self.leader
    }
}

struct WaitFuture {
    inner: Rc<RefCell<Inner>>,
    registered: bool,
    generation: u64,
}

impl Future for WaitFuture {
    type Output = BarrierWaitResult;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<BarrierWaitResult> {
        let mut inner = self.inner.borrow_mut();

        if self.registered {
            // We were woken — the generation has advanced past ours, so we're released.
            // (Non-leaders always return here after being woken.)
            debug_assert!(inner.generation > self.generation);
            return Poll::Ready(BarrierWaitResult { leader: false });
        }

        inner.count += 1;

        if inner.count == inner.threshold {
            // We are the leader — reset the barrier for reuse.
            inner.count = 0;
            inner.generation += 1;
            let wakers: Vec<Waker> = inner.waiters.drain(..).collect();
            drop(inner);
            for w in wakers {
                w.wake();
            }
            Poll::Ready(BarrierWaitResult { leader: true })
        } else {
            // Not enough arrivals yet — park.
            let gen = inner.generation;
            inner.waiters.push(cx.waker().clone());
            drop(inner);
            self.registered = true;
            self.generation = gen;
            Poll::Pending
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{RawWaker, RawWakerVTable, Waker};

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_once<F: Future>(f: &mut F) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        unsafe { Pin::new_unchecked(f).poll(&mut cx) }
    }

    #[test]
    fn barrier_single() {
        // With count=1 the barrier should release immediately.
        let b = Barrier::new(1);
        let mut fut = b.wait();
        match poll_once(&mut fut) {
            Poll::Ready(res) => assert!(res.is_leader()),
            Poll::Pending => panic!("expected Ready for count=1 barrier"),
        }
    }

    #[test]
    fn barrier_leader() {
        // Exactly one of N waiters should be the leader.
        let b = Barrier::new(3);
        let mut f1 = b.wait();
        let mut f2 = b.wait();
        let mut f3 = b.wait();

        // First two arrivals should pend.
        assert!(matches!(poll_once(&mut f1), Poll::Pending));
        assert!(matches!(poll_once(&mut f2), Poll::Pending));

        // Third arrival tips the threshold — leader is Ready immediately.
        let r3 = poll_once(&mut f3);
        assert!(matches!(r3, Poll::Ready(ref res) if res.is_leader()));

        // The other two should now resolve as non-leaders.
        let r1 = poll_once(&mut f1);
        let r2 = poll_once(&mut f2);
        assert!(matches!(r1, Poll::Ready(ref res) if !res.is_leader()));
        assert!(matches!(r2, Poll::Ready(ref res) if !res.is_leader()));
    }

    #[test]
    fn barrier_reuse() {
        // Barrier can be used across multiple rounds.
        let b = Barrier::new(2);

        // --- Round 1 ---
        let mut f1 = b.wait();
        let mut f2 = b.wait();
        assert!(matches!(poll_once(&mut f1), Poll::Pending));
        let r2 = poll_once(&mut f2);
        assert!(matches!(r2, Poll::Ready(ref res) if res.is_leader()));
        let r1 = poll_once(&mut f1);
        assert!(matches!(r1, Poll::Ready(ref res) if !res.is_leader()));

        // --- Round 2 ---
        let mut g1 = b.wait();
        let mut g2 = b.wait();
        assert!(matches!(poll_once(&mut g1), Poll::Pending));
        let s2 = poll_once(&mut g2);
        assert!(matches!(s2, Poll::Ready(ref res) if res.is_leader()));
        let s1 = poll_once(&mut g1);
        assert!(matches!(s1, Poll::Ready(ref res) if !res.is_leader()));
    }

    #[test]
    #[should_panic(expected = "barrier count must be at least 1")]
    fn barrier_zero_panics() {
        Barrier::new(0);
    }

    #[test]
    fn barrier_clone_shared_state() {
        // Cloned barriers share the same inner state.
        let b1 = Barrier::new(2);
        let b2 = b1.clone();

        let mut f1 = b1.wait();
        let mut f2 = b2.wait();

        assert!(matches!(poll_once(&mut f1), Poll::Pending));
        let r2 = poll_once(&mut f2);
        assert!(matches!(r2, Poll::Ready(ref res) if res.is_leader()));
        let r1 = poll_once(&mut f1);
        assert!(matches!(r1, Poll::Ready(ref res) if !res.is_leader()));
    }
}
