//! Blocking task support: run CPU-bound or blocking work off the event loop.
//!
//! `spawn_blocking` spawns an OS thread, runs a closure, and wakes the caller
//! back on the monterey core via an eventfd. The eventfd raw fd is captured
//! at poll time so it's resilient to global array updates (important when
//! multiple runtimes run in the same process, e.g. tests).

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use monterey_executor::{TaskId, EVENTFD_FIXED, EVENTFD_RAW, EXTERNAL_WAKES};
use monterey_reactor::FixedFd;

/// Spawn the eventfd reader task on this core.
///
/// Called during core init (from `Runtime::start`'s init_fn wrapper).
/// The task loops forever, reading from the eventfd and draining the
/// external wake queue into thread-local PENDING_WAKES.
pub(crate) fn spawn_eventfd_reader(core_id: usize) {
    let eventfd_fd = EVENTFD_FIXED
        .with(|f| f.get())
        .expect("eventfd not initialized before reader spawn");

    monterey_executor::spawn(async move {
        eventfd_wake_reader(eventfd_fd, core_id).await;
    });
}

/// Async loop that reads from the core's eventfd and drains external wakes.
///
/// When idle, the READ SQE is in-flight on the ring. When an external thread
/// writes to the eventfd, the READ completes → CQE → core unblocks → this
/// task runs → drains the external wake queue → pushes real task wakes.
async fn eventfd_wake_reader(eventfd_fd: FixedFd, core_id: usize) {
    let mut buf = [0u8; 8];
    loop {
        // Async read via io_uring — blocks until external thread writes to eventfd.
        // eventfd ignores offset; we pass 0.
        let _ = monterey_fs::read_into(eventfd_fd, 0, &mut buf).await;
        // Drain the external wake queue → push_wake for each task.
        monterey_executor::drain_external_wakes(core_id);
    }
}

// ── spawn_blocking ──────────────────────────────────────────────────────────

/// Shared state between the `BlockingJoinHandle` (monterey core) and the
/// OS thread running the blocking closure.
struct BlockingState<T> {
    result: Option<T>,
    panic: Option<Box<dyn std::any::Any + Send>>,
    /// Wake target captured at poll time: (core_id, task_id, eventfd_raw_fd).
    /// Using captured values ensures we signal the correct core's eventfd even
    /// if the global WAKE_EVENTFDS array is later overwritten by another runtime.
    wake_target: Option<(usize, TaskId, i32)>,
}

/// A future that resolves to the result of a blocking closure run on an OS thread.
///
/// If dropped before the closure completes, the OS thread runs to completion
/// but its result is discarded.
pub struct BlockingJoinHandle<T> {
    state: Arc<Mutex<BlockingState<T>>>,
}

impl<T: Send + 'static> Future for BlockingJoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
        let mut state = self.state.lock().unwrap();

        if let Some(payload) = state.panic.take() {
            std::panic::resume_unwind(payload);
        }
        if let Some(val) = state.result.take() {
            return Poll::Ready(val);
        }

        // Capture the wake target from the current core's thread-local context.
        // Using the thread-local EVENTFD_RAW ensures we get THIS runtime's eventfd,
        // not one that was overwritten by another runtime sharing the same core_id.
        let core_id = monterey_executor::CORE_ID.with(|id| id.get());
        let task_id_raw = monterey_executor::CURRENT_TASK_ID.with(|id| id.get());
        let eventfd_raw = EVENTFD_RAW.with(|f| f.get());
        state.wake_target = Some((core_id, TaskId(task_id_raw), eventfd_raw));

        Poll::Pending
    }
}

/// Run a blocking closure on a dedicated OS thread, returning a future for its result.
///
/// The closure runs on a newly-spawned OS thread (no thread pool for now).
/// When it completes, the result is stored and the calling monterey task is
/// woken via the external wake path (eventfd).
///
/// # Panics
///
/// If the closure panics, the panic is captured and re-raised when the
/// `BlockingJoinHandle` is polled.
///
/// # Examples
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         let result = monterey::spawn_blocking(|| {
///             // CPU-intensive work that would block the event loop
///             2 + 2
///         }).await;
///         assert_eq!(result, 4);
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub fn spawn_blocking<F, T>(f: F) -> BlockingJoinHandle<T>
where
    F: FnOnce() -> T + Send + 'static,
    T: Send + 'static,
{
    let state = Arc::new(Mutex::new(BlockingState {
        result: None,
        panic: None,
        wake_target: None,
    }));
    let state2 = Arc::clone(&state);

    std::thread::spawn(move || {
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
        let wake_target = {
            let mut s = state2.lock().unwrap();
            match result {
                Ok(val) => s.result = Some(val),
                Err(payload) => s.panic = Some(payload),
            }
            s.wake_target.take()
        };
        // Signal the correct core's eventfd using the captured wake target.
        // This bypasses the waker's do_wake → external_wake path, which would
        // look up WAKE_EVENTFDS[core_id] (potentially overwritten by another runtime).
        if let Some((core_id, task_id, eventfd_raw)) = wake_target {
            if let Some(queues) = EXTERNAL_WAKES.get() {
                queues[core_id].lock().unwrap().push(task_id);
            }
            if eventfd_raw >= 0 {
                let val: u64 = 1;
                unsafe {
                    libc::write(eventfd_raw, &val as *const u64 as *const libc::c_void, 8);
                }
            }
        }
        // If wake_target is None, the OS thread completed before the first poll.
        // The result is stored in the Arc<Mutex> and will be found on the next poll.
    });

    BlockingJoinHandle { state }
}
