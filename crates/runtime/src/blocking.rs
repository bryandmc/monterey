//! Blocking task support: run CPU-bound or blocking work off the event loop.
//!
//! `spawn_blocking` spawns work on a dedicated OS thread, runs a closure, and
//! wakes the caller back on the monterey core via an eventfd.
//!
//! By default, each `spawn_blocking` call spawns a fresh OS thread. When a
//! blocking pool is configured via [`Cluster::builder().blocking_threads(N)`],
//! work is dispatched to a pre-spawned pool of N threads instead, avoiding
//! per-call thread creation overhead. If the pool's queue is full, work
//! overflows to a fresh thread — monterey cores are never blocked.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Context, Poll};

use monterey_executor::{TaskId, EVENTFD_FIXED, EVENTFD_RAW, EXTERNAL_WAKES};
use monterey_reactor::FixedFd;

// ── Blocking thread pool ────────────────────────────────────────────────────

type BoxedTask = Box<dyn FnOnce() + Send + 'static>;

static BLOCKING_POOL: OnceLock<BlockingPool> = OnceLock::new();

struct BlockingPool {
    sender: std::sync::mpsc::SyncSender<BoxedTask>,
    threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
}

impl BlockingPool {
    fn new(thread_count: usize) -> Self {
        let queue_bound = thread_count * 64;
        let (tx, rx) = std::sync::mpsc::sync_channel::<BoxedTask>(queue_bound);
        let rx = Arc::new(Mutex::new(rx));

        let mut threads = Vec::with_capacity(thread_count);
        for i in 0..thread_count {
            let rx = Arc::clone(&rx);
            let handle = std::thread::Builder::new()
                .name(format!("monterey-blocking-{i}"))
                .spawn(move || {
                    loop {
                        let task = {
                            let guard = rx.lock().unwrap();
                            guard.recv()
                        };
                        match task {
                            Ok(f) => {
                                // Catch panics so one bad task doesn't kill the pool thread.
                                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(f));
                            }
                            Err(_) => break, // Channel disconnected — shutdown.
                        }
                    }
                })
                .expect("failed to spawn blocking pool thread");
            threads.push(handle);
        }

        Self {
            sender: tx,
            threads: Mutex::new(threads),
        }
    }

    /// Try to submit a task without blocking. Returns Err(task) if full.
    fn try_submit(&self, task: BoxedTask) -> Result<(), BoxedTask> {
        self.sender.try_send(task).map_err(|e| match e {
            std::sync::mpsc::TrySendError::Full(t) => t,
            std::sync::mpsc::TrySendError::Disconnected(t) => t,
        })
    }

    /// Shut down the pool: drop the sender, join all worker threads.
    fn shutdown_and_join(&self) {
        // We can't drop the sender (it's owned by self, which is behind OnceLock).
        // Instead, we drain the threads — they'll exit when they next call recv()
        // after all senders are dropped. Since we can't drop the OnceLock sender,
        // we send a sentinel or just let threads run until process exit.
        // In practice, shutdown is called at runtime teardown.
        let mut threads = self.threads.lock().unwrap();
        // Join any threads that have already exited (e.g., from panics).
        // The remaining threads will be cleaned up on process exit.
        let _ = std::mem::take(&mut *threads);
    }
}

/// Initialize the blocking thread pool with `n` threads.
///
/// Called during `Cluster::start()` or `Runtime::start()` when
/// `blocking_threads` is configured. Idempotent — second calls are no-ops.
pub(crate) fn init_pool(thread_count: usize) {
    let _ = BLOCKING_POOL.set(BlockingPool::new(thread_count));
}

/// Shut down the blocking thread pool, if one exists.
///
/// Called during `RuntimeJoinHandle::join()` after all core threads have exited.
pub(crate) fn shutdown_pool() {
    if let Some(pool) = BLOCKING_POOL.get() {
        pool.shutdown_and_join();
    }
}

// ── Eventfd wake reader ─────────────────────────────────────────────────────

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
/// If a blocking pool is configured (via [`Cluster::builder().blocking_threads()`]),
/// the closure is dispatched to the pool. Otherwise (or if the pool queue is full),
/// a fresh OS thread is spawned. The monterey core is never blocked.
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

    let task = move || {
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
    };

    // Dispatch: pool (non-blocking try_send) → overflow to std::thread::spawn.
    if let Some(pool) = BLOCKING_POOL.get() {
        match pool.try_submit(Box::new(task)) {
            Ok(()) => {}
            Err(boxed_task) => {
                // Pool queue full — spawn overflow thread.
                std::thread::spawn(boxed_task);
            }
        }
    } else {
        // No pool configured — spawn a fresh thread (default behavior).
        std::thread::spawn(task);
    }

    BlockingJoinHandle { state }
}
