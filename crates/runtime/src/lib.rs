//! monterey — Thread-per-core async runtime with io_uring and NVMe passthrough.
//!
//! # Overview
//!
//! monterey is a thread-per-core async runtime built on Linux `io_uring`.
//! Each core runs its own `io_uring` instance, executor, and buffer pool.
//! There is no work-stealing, no shared run queues, and no cross-core
//! synchronization on the hot path.
//!
//! # Minimum Requirements
//!
//! - Linux 6.7+ (uses `IORING_OP_FIXED_FD_INSTALL`, `IORING_OP_FUTEX_WAIT`)
//! - NVMe passthrough via `/dev/ngXnY` character devices
//!
//! # Quick Start
//!
//! ```no_run
//! use monterey::{Runtime, RuntimeConfig, spawn};
//!
//! fn main() -> std::io::Result<()> {
//!     let config = RuntimeConfig {
//!         core_count: 2,
//!         ..RuntimeConfig::default()
//!     };
//!     let (handle, join) = Runtime::start(config)?;
//!     drop(handle);
//!     join.join()
//! }
//! ```

use std::io;
use std::sync::{Arc, Barrier as StdBarrier};
use std::thread;

use monterey_reactor::with_reactor_mut;

// ── Re-exports ────────────────────────────────────────────────────────────────

// Buffer management.
pub use monterey_buffers::{
    AlignedBuffer, HugePages, MmapRegion,
    BufferConfig, BufferPool, BufferRef, FixedBufSlice, OwnedBuf,
    FixedBufferPool,
    ProvidedBufRef, ProvidedBufRing, DetachedBuf,
    SharedBufferPool, acquire_buf,
    WaitingBufferPool, SharedWaitingPool, AcquireFuture,
};

// Re-export from reactor (new consolidated API).
pub use monterey_reactor::{
    acquire_buf_async,
    current_buf_pool,
    current_provided_ring,
    current_waiting_pool,
};

// Reactor / io_uring layer (low-level; most apps don't need these directly).
pub use monterey_reactor::{
    FixedFd,
    RingConfig, SqPollConfig, IoPollConfig, IoStrategy,
    LinkedChain, ChainFuture, ChainError, submit_linked_chain,
    submit_sqe,
    RING_FD_TABLE,
};

// Executor and task system.
pub use monterey_executor::{
    Executor,
    JoinHandle,
    RemoteJoinHandle,
    FifoScheduler, PriorityScheduler,
    PRIORITY_HIGH, PRIORITY_NORMAL, PRIORITY_LOW, PRIORITY_IDLE,
    CoreConfig, core_main,
    CURRENT_EXECUTOR,
    create_waker,
};

// High-level spawn API.
pub use monterey_executor::spawn;
pub use monterey_executor::spawn_with_priority;
pub use monterey_executor::spawn_background;
pub use monterey_executor::yield_now;
pub use monterey_executor::spawn_on;
pub use monterey_executor::spawn_on_with_priority;

// NVMe passthrough.
pub use monterey_nvme::{
    NvmeCommand, NvmeDevice, NvmeDeviceParams, NvmeError, NvmeResult,
    nvme_passthru, nvme_read, nvme_write, nvme_write_fua, nvme_flush,
};

// Network I/O.
pub use monterey_net::{
    tcp_listen, tcp_listen_reuseport, tcp_connect, setsockopt,
    udp_bind, udp_connect, send_to, recv_from,
    accept, accept_once, AcceptStream, LazySocketAddr,
    recv, recv_once, RecvStream,
    send, send_fixed, send_zc, send_zc_report, ZcSendResult,
    shutdown, close, Shutdown,
    ZcRxConfig, ZcRxIfq, ZcRxBuf, recv_zc, ZcRxStream,
};

// Local channels.
pub use monterey_channel::{
    bounded, Sender, Receiver, SendError, TrySendError, TryRecvError,
    unbounded, UnboundedSender, UnboundedReceiver,
    oneshot, OneshotSender, OneshotReceiver, RecvError,
};

// Sync primitives.
pub use monterey_sync::{
    Mutex, MutexGuard,
    RwLock, ReadGuard, WriteGuard,
    Semaphore, SemaphorePermit,
    Notify,
    Barrier, BarrierWaitResult,
    FutexMutex, FutexMutexGuard,
    FutexCondvar,
};

// Filesystem.
pub use monterey_fs::{
    open, read, read_buf, read_buf_n, read_into, read_direct, readv, readv_direct,
    write, write_buf, write_buf_n, write_direct, write_provided,
    writev, writev_direct, fsync, fdatasync,
    fallocate, ftruncate, fadvise, sync_file_range,
    OpenFlags, IoChain,
    rename, rename_noreplace, mkdir, unlink, rmdir, statx, dirsync, StatxMask,
    pipe, splice, tee, SpliceFlags,
};

// Timers.
pub use monterey_timer::{sleep, sleep_until, SleepFuture, timeout, Elapsed};

// AF_XDP raw sockets.
pub use monterey_xdp::{
    XdpConfig, XdpPollMode, XdpBindFlags, UmemConfig,
    XdpSocket, XdpProgram,
    XdpFrame, XdpTxFrame, XdpRxStream, XdpTx, RecvFuture,
    XdpDesc, Umem,
};

// ── Message types (cross-core) ────────────────────────────────────────────────

/// Message type discriminants encoded in the MSG_RING CQE `res` field.
#[repr(u32)]
pub enum MsgType {
    /// Wake a specific task on the receiving core.
    RemoteWake  = 1,
    /// Spawn a task on the receiving core (payload = `Box<SpawnPayload>` ptr).
    SpawnRemote = 2,
    /// Application-level 64-bit message.
    AppMessage  = 3,
    /// Graceful shutdown signal.
    Shutdown    = 4,
    /// Typed cross-core message (payload = `Box<TypedEnvelope>` ptr).
    TypedMessage = 5,
}

// ── Cross-core API ────────────────────────────────────────────────────────────

/// Send a 64-bit application message to a specific core.
///
/// The message is delivered via `IORING_OP_MSG_RING` and dispatched to the
/// handler registered with [`on_app_message`] on the target core.
///
/// # Examples
///
/// ```ignore
/// // Send a counter value to core 0
/// send_to_core(0, 42);
/// ```
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn send_to_core(core_id: usize, message: u64) {
    with_reactor_mut(|reactor| {
        RING_FD_TABLE.with(|t| {
            let table_guard = t.borrow();
            let table = table_guard.as_ref().expect("send_to_core: ring fd table not set");
            let target_fd = table.get(core_id);
            reactor.send_msg(target_fd, MsgType::AppMessage as u32, message);
        });
    });
}

/// Register a handler for application messages on the current core.
///
/// Called during core initialization. The handler receives 64-bit payloads
/// sent via [`send_to_core`].
///
/// # Examples
///
/// ```ignore
/// // In init_fn:
/// on_app_message(|msg| {
///     println!("core {} received: {msg}", current_core_id());
/// });
/// ```
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn on_app_message(handler: impl Fn(u64) + 'static) {
    CURRENT_EXECUTOR.with(|e| {
        let mut guard = e.borrow_mut();
        let executor = guard.as_mut().expect("on_app_message: not on a monterey core");
        executor.set_app_message_handler(Box::new(handler));
    });
}

/// Send a typed message to a specific core.
///
/// The message is heap-allocated, sent via `IORING_OP_MSG_RING`, and dispatched
/// to the handler registered with [`on_typed_message`] on the target core.
/// If no handler is registered, the message is dropped without leaking.
///
/// For multiple message types, use an enum as `T`.
///
/// # Examples
///
/// ```ignore
/// send_typed::<String>(1, "hello from core 0".into());
/// ```
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn send_typed<T: Send + 'static>(core_id: usize, message: T) {
    use monterey_executor::typed_msg::make_envelope;

    let envelope = make_envelope(message);
    let ptr = Box::into_raw(Box::new(envelope)) as u64;

    with_reactor_mut(|reactor| {
        RING_FD_TABLE.with(|t| {
            let table_guard = t.borrow();
            let table = table_guard.as_ref().expect("send_typed: ring fd table not set");
            let target_fd = table.get(core_id);
            reactor.send_msg(target_fd, MsgType::TypedMessage as u32, ptr);
        });
    });
}

/// Register a handler for typed cross-core messages on the current core.
///
/// Only one typed handler per core. For multiple message types, use an enum:
///
/// ```ignore
/// enum AppMsg {
///     Stats(Stats),
///     Config(Config),
/// }
/// on_typed_message::<AppMsg>(|msg| match msg {
///     AppMsg::Stats(s) => { /* ... */ }
///     AppMsg::Config(c) => { /* ... */ }
/// });
/// ```
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn on_typed_message<T: Send + 'static>(handler: impl Fn(T) + 'static) {
    CURRENT_EXECUTOR.with(|e| {
        let mut guard = e.borrow_mut();
        let executor = guard.as_mut().expect("on_typed_message: not on a monterey core");
        executor.set_typed_message_handler(Box::new(move |envelope| {
            // SAFETY: T matches the type used by the sender's `send_typed::<T>()`.
            // The caller is responsible for ensuring sender and receiver agree on T.
            let value: T = unsafe { envelope.into_inner() };
            handler(value);
        }));
    });
}

// ── Utility ───────────────────────────────────────────────────────────────────

/// Returns the current core's 0-based index within the runtime.
///
/// # Examples
///
/// ```ignore
/// let id = current_core_id();
/// println!("running on core {id}");
/// ```
pub fn current_core_id() -> usize {
    monterey_executor::CORE_ID.with(|id| id.get())
}

/// Returns the number of cores in the running runtime.
///
/// Returns 1 if called outside a runtime thread (e.g., during startup).
///
/// # Examples
///
/// ```ignore
/// for target in 0..core_count() {
///     send_to_core(target, 0xDEAD);
/// }
/// ```
pub fn core_count() -> usize {
    RING_FD_TABLE.with(|t| {
        t.borrow()
            .as_ref()
            .map(|tbl| tbl.len())
            .unwrap_or(1)
    })
}

// ── Runtime lifecycle ─────────────────────────────────────────────────────────

/// Configuration for the monterey runtime.
///
/// # Examples
///
/// ```ignore
/// use monterey::{Runtime, RuntimeConfig, spawn, current_core_id};
/// use std::sync::Arc;
///
/// let config = RuntimeConfig {
///     core_count: 4,
///     init_fn: Some(Arc::new(|| {
///         if current_core_id() == 0 {
///             spawn(async { /* accept connections */ });
///         }
///     })),
///     ..RuntimeConfig::default()
/// };
/// let (_handle, join) = Runtime::start(config)?;
/// join.join()?;
/// ```
pub struct RuntimeConfig {
    /// Number of core threads to start.
    ///
    /// Defaults to the number of available logical CPUs. Set to `1` for
    /// single-threaded workloads. Each core gets its own thread, io_uring
    /// instance, buffer pool, and scheduler pinned to a CPU.
    pub core_count: usize,

    /// io_uring configuration applied to each core's main ring.
    pub ring: RingConfig,

    /// Buffer pool configuration applied to each core.
    pub buffers: BufferConfig,

    /// Optional function run on each core thread after initialization.
    ///
    /// Called once per core after the reactor, buffer pool, and executor are
    /// all set up. Use [`monterey_executor::spawn`] inside to queue initial
    /// async tasks. Use [`current_core_id()`] to run different logic on
    /// different cores.
    pub init_fn: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        let core_count = thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        Self {
            core_count,
            ring: RingConfig::default(),
            buffers: BufferConfig::default(),
            init_fn: None,
        }
    }
}

/// A running monterey runtime.
///
/// Created by [`Runtime::start`].
pub struct Runtime;

impl Runtime {
    /// Start the runtime on `config.core_count` pinned OS threads.
    ///
    /// Each thread:
    /// 1. Pins itself to a logical CPU.
    /// 2. Binds memory policy to the local NUMA node.
    /// 3. Allocates and pre-faults fixed buffers on local memory.
    /// 4. Initializes its `io_uring` rings and registers buffers.
    /// 5. Resets the NUMA memory policy.
    /// 6. Publishes its ring fd and waits for all cores to do the same.
    /// 7. Enters the event loop.
    ///
    /// Returns a `RuntimeHandle` for external task spawning and a
    /// `RuntimeJoinHandle` to wait for all cores to exit.
    pub fn start(config: RuntimeConfig) -> io::Result<(RuntimeHandle, RuntimeJoinHandle)> {
        let core_count = config.core_count;
        let ring_fd_table = Arc::new(monterey_reactor::RingFdTable::new(core_count));
        let barrier = Arc::new(StdBarrier::new(core_count));

        let mut threads = Vec::with_capacity(core_count);

        for core_id in 0..core_count {
            let ring_fd_table = Arc::clone(&ring_fd_table);
            let barrier = Arc::clone(&barrier);
            let ring = config.ring.clone();
            let buffers = config.buffers.clone();

            // Convert the shared Arc<dyn Fn()> into a per-core Box<dyn FnOnce()>.
            let init_fn = config.init_fn.as_ref().map(|f| {
                let f = Arc::clone(f);
                Box::new(move || f()) as Box<dyn FnOnce() + Send>
            });

            let core_cfg = CoreConfig {
                core_id,
                physical_core: core_id,
                ring,
                buffers,
                scheduler: Box::new(|| Box::new(PriorityScheduler::default())),
                init_fn,
            };

            let thread = thread::Builder::new()
                .name(format!("monterey-core-{core_id}"))
                .spawn(move || {
                    core_main(core_cfg, ring_fd_table, barrier);
                })?;

            threads.push(thread);
        }

        let handle = RuntimeHandle { core_count };
        let join_handle = RuntimeJoinHandle { threads };
        Ok((handle, join_handle))
    }
}

/// A handle to the running runtime for managing core threads.
pub struct RuntimeHandle {
    /// Number of core threads started.
    pub core_count: usize,
}

/// Waits for all runtime core threads to exit.
pub struct RuntimeJoinHandle {
    threads: Vec<thread::JoinHandle<()>>,
}

impl RuntimeJoinHandle {
    /// Block until all core threads have exited.
    ///
    /// Returns an error if any core thread panicked.
    pub fn join(self) -> io::Result<()> {
        for t in self.threads {
            t.join().map_err(|_| {
                io::Error::other("monterey core thread panicked")
            })?;
        }
        Ok(())
    }
}
