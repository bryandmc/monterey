//! Cross-core task spawning via eventfd.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use crate::executor::SpawnPayload;
use crate::queue::{QueueId, CURRENT_QUEUE};
use crate::waker::CURRENT_TASK_ID;

// ── Cross-core result slot ────────────────────────────────────────────────────

/// Shared state between a `RemoteJoinHandle` (local core) and the spawned
/// task (remote core).
struct CrossCoreState<T> {
    /// The result produced by the remote task; `None` until it completes.
    result: Option<T>,
    /// Where to send the wake-up: `(core_id, task_id)`.
    /// Stored by `RemoteJoinHandle::poll` so the remote task can wake us.
    wake: Option<(usize, usize)>,
}

// ── RemoteJoinHandle ──────────────────────────────────────────────────────────

/// A future that resolves to the result of a task spawned on a remote core.
///
/// The result is transmitted back to the spawning core via `IORING_OP_MSG_RING`
/// (a `RemoteWake` message carrying the local task ID) once the remote task
/// completes. The local executor wakes the `RemoteJoinHandle`'s task on the
/// next event-loop iteration.
pub struct RemoteJoinHandle<T: Send + 'static> {
    slot: Arc<Mutex<CrossCoreState<T>>>,
}

impl<T: Send + 'static> Future for RemoteJoinHandle<T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.slot.lock().unwrap();

        // Fast path — result already arrived.
        if let Some(val) = state.result.take() {
            return Poll::Ready(Some(val));
        }

        // Register (core_id, task_id) so the remote task can wake this task
        // via eventfd when it completes.
        let core_id = crate::CORE_ID.with(|id| id.get());
        let task_id = CURRENT_TASK_ID.with(|id| id.get());

        state.wake = Some((core_id, task_id));
        Poll::Pending
    }
}

// ── spawn_on ──────────────────────────────────────────────────────────────────

/// Spawn a future on a specific core, inheriting the current queue.
///
/// Sends an `IORING_OP_MSG_RING` SQE that posts a `SpawnRemote` CQE on the
/// target core's ring. The target core spawns the task in the default queue
/// when it processes the message.
///
/// Requires `Send` because the future and its result cross a thread boundary.
///
/// # Examples
///
/// ```no_run
/// monterey::run_on(2, || {
///     if monterey::current_core_id() == 0 {
///         monterey::spawn(async {
///             let handle = monterey::spawn_on(1, async { "computed on core 1" });
///             let result = handle.await;
///             assert_eq!(result, Some("computed on core 1"));
///         });
///     }
/// }).unwrap();
/// ```
pub fn spawn_on<F, T>(core_id: usize, future: F) -> RemoteJoinHandle<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    let queue_id = CURRENT_QUEUE.with(|q| QueueId(q.get()));

    // Shared slot — cloned into both the local handle and the remote closure.
    let slot: Arc<Mutex<CrossCoreState<T>>> = Arc::new(Mutex::new(CrossCoreState {
        result: None,
        wake: None,
    }));
    let slot_remote = Arc::clone(&slot);

    let payload = Box::into_raw(Box::new(SpawnPayload {
        make_future: Box::new(move || {
            Box::pin(async move {
                let val = future.await;

                // Store the result and extract the wake target atomically.
                let wake_info = {
                    let mut state = slot_remote.lock().unwrap();
                    state.result = Some(val);
                    state.wake.take()
                };

                // Wake the spawning core's task via eventfd.
                if let Some((home_core, task_id)) = wake_info {
                    let shared_ptr = crate::shared::current_shared();
                    if !shared_ptr.is_null() {
                        let shared = unsafe { &*shared_ptr };
                        crate::waker::external_wake(
                            shared,
                            home_core,
                            crate::task::TaskId(task_id),
                        );
                    }
                }
            }) as Pin<Box<dyn Future<Output = ()> + 'static>>
        }),
        queue_id,
    }));

    // Send via eventfd instead of MSG_RING for lower latency.
    let shared_ptr = crate::shared::current_shared();
    assert!(
        !shared_ptr.is_null(),
        "spawn_on: not on a monterey core thread"
    );
    let shared = unsafe { &*shared_ptr };
    crate::waker::external_spawn(shared, core_id, crate::waker::SendPtr(payload as *mut u8));

    RemoteJoinHandle { slot }
}
