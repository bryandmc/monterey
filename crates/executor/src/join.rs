//! Cooperative join utilities for multiplexing futures within a single task.
//!
//! Unlike `spawn`, these do NOT create new tasks. All futures are polled
//! within the calling task, which means:
//! - No `'static` requirement — futures can borrow local data
//! - No task allocation overhead
//! - All SQEs from concurrent futures are batched into the same io_uring submission

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

/// Poll all futures concurrently within the current task, returning
/// their outputs in order once all have completed.
///
/// This is the cooperative counterpart to spawning individual tasks.
/// Futures are polled round-robin each time the parent task is polled.
/// Since monterey batches io_uring SQEs from a single task, all I/O
/// operations across the futures get submitted in one `io_uring_enter()`.
///
/// # Examples
///
/// ```ignore
/// let results = join_all(vec![
///     async { 1 },
///     async { 2 },
///     async { 3 },
/// ]).await;
/// assert_eq!(results, vec![1, 2, 3]);
/// ```
pub fn join_all<F, T>(futures: impl IntoIterator<Item = F>) -> JoinAll<F, T>
where
    F: Future<Output = T>,
{
    let futures: Vec<_> = futures
        .into_iter()
        .map(|f| JoinSlot {
            // SAFETY: we never move the future after pinning — see poll below.
            future: Some(f),
            result: None,
        })
        .collect();
    let remaining = futures.len();
    JoinAll {
        futures,
        remaining,
    }
}

struct JoinSlot<F, T> {
    future: Option<F>,
    result: Option<T>,
}

/// Future returned by [`join_all`].
pub struct JoinAll<F, T> {
    futures: Vec<JoinSlot<F, T>>,
    remaining: usize,
}

impl<F: Future<Output = T>, T> Future for JoinAll<F, T> {
    type Output = Vec<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Vec<T>> {
        // SAFETY: We never move individual futures out of the Vec after
        // first poll. The Vec itself may be moved (via Pin<&mut Self>),
        // but that moves the Vec header, not the heap-allocated slots.
        // Each future stays at its heap address for its entire lifetime.
        let this = unsafe { self.get_unchecked_mut() };

        for slot in this.futures.iter_mut() {
            if slot.result.is_some() {
                continue; // Already completed.
            }
            if let Some(ref mut fut) = slot.future {
                // SAFETY: The future lives in a heap-allocated Vec slot
                // and is never moved after this point.
                let pinned = unsafe { Pin::new_unchecked(fut) };
                if let Poll::Ready(val) = pinned.poll(cx) {
                    slot.result = Some(val);
                    slot.future = None;
                    this.remaining -= 1;
                }
            }
        }

        if this.remaining == 0 {
            let results = this
                .futures
                .iter_mut()
                .map(|slot| slot.result.take().unwrap())
                .collect();
            Poll::Ready(results)
        } else {
            Poll::Pending
        }
    }
}
