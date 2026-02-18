//! Cross-core task spawning via `IORING_OP_MSG_RING`.

use std::future::Future;
use std::os::unix::io::RawFd;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use monterey_reactor::{CURRENT_REACTOR, RING_FD_TABLE};

use crate::executor::SpawnPayload;
use crate::waker::CURRENT_TASK_ID;

// ── Cross-core result slot ────────────────────────────────────────────────────

/// Shared state between a `RemoteJoinHandle` (local core) and the spawned
/// task (remote core).
struct CrossCoreState<T> {
    /// The result produced by the remote task; `None` until it completes.
    result: Option<T>,
    /// Where to send the wake-up MSG_RING: `(ring_fd, task_id)`.
    /// Stored by `RemoteJoinHandle::poll` so the remote task can wake us.
    wake: Option<(RawFd, usize)>,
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

        // Register (ring_fd, task_id) so the remote task can wake this task
        // via MSG_RING when it completes.
        //
        // ring_fd: the local core's main ring fd (for MSG_RING targeting).
        // task_id: read from the CURRENT_TASK_ID thread-local set by the
        //          executor just before calling this poll().
        let ring_fd = CURRENT_REACTOR.with(|r| {
            r.borrow()
                .as_ref()
                .map(|reactor| reactor.ring_fd())
                .unwrap_or(-1)
        });

        let task_id = CURRENT_TASK_ID.with(|id| id.get());

        state.wake = Some((ring_fd, task_id));
        Poll::Pending
    }
}

// ── spawn_on ──────────────────────────────────────────────────────────────────

/// Spawn a future on a specific core and return a handle to its result.
///
/// Sends an `IORING_OP_MSG_RING` SQE that posts a `SpawnRemote` CQE on the
/// target core's ring. The target core spawns the task when it processes the
/// message.
///
/// Requires `Send` because the future and its result cross a thread boundary.
pub fn spawn_on<F, T>(core_id: usize, future: F) -> RemoteJoinHandle<T>
where
    F: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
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

                // Send a RemoteWake MSG_RING to the spawning core so it wakes
                // the RemoteJoinHandle's task on its next event-loop iteration.
                if let Some((ring_fd, task_id)) = wake_info {
                    CURRENT_REACTOR.with(|r| {
                        let mut guard = r.borrow_mut();
                        if let Some(reactor) = guard.as_mut() {
                            // MsgType::RemoteWake = 1
                            reactor.send_msg(ring_fd, 1, task_id as u64);
                        }
                    });
                }
            }) as Pin<Box<dyn Future<Output = ()> + 'static>>
        }),
    }));

    RING_FD_TABLE.with(|table| {
        let table_ref = table.borrow();
        let table = table_ref
            .as_ref()
            .expect("spawn_on called outside of a monterey runtime");
        let target_fd = table.get(core_id);

        CURRENT_REACTOR.with(|reactor| {
            let mut reactor_ref = reactor.borrow_mut();
            let reactor = reactor_ref
                .as_mut()
                .expect("spawn_on: reactor not initialized");

            // MsgType::SpawnRemote = 2
            let sqe = io_uring::opcode::MsgRingData::new(
                io_uring::types::Fd(target_fd),
                2_i32,
                payload as u64,
                None,
            )
            .build();

            reactor.push_sqe(sqe);
        });
    });

    RemoteJoinHandle { slot }
}
