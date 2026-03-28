#![cfg_attr(docsrs, feature(doc_cfg))]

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
//! ```
//! monterey::run(|| {
//!     monterey::spawn(async {
//!         println!("hello from monterey!");
//! #       monterey::request_shutdown();
//!     });
//! }).unwrap();
//! ```
//!
//! For multi-core:
//!
//! ```no_run
//! monterey::run_on(4, || {
//!     monterey::spawn(async {
//!         println!("core {} ready", monterey::current_core_id());
//!     });
//! }).unwrap();
//! ```
//!
//! For role-based multi-core setups, use [`Cluster::builder()`]:
//!
//! ```no_run
//! use monterey::{Cluster, spawn};
//!
//! Cluster::builder()
//!     .role("acceptor", 1, |ctx| { /* ... */ })
//!     .role("worker", 3, |_ctx| { /* ... */ })
//!     .run()
//!     .unwrap();
//! ```

mod blocking;
#[allow(deprecated)]
pub mod buffer_channel;

pub mod cluster;
pub mod cross_channel;
pub mod lease;
mod select;
pub mod spsc;

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier as StdBarrier};
use std::thread;

use monterey_executor::{
    core_main, CoreConfig, QueueScheduler, RuntimeShared, CURRENT_EXECUTOR,
};
use monterey_reactor::with_reactor_mut;

// ── Re-exports ────────────────────────────────────────────────────────────────

// Blocking / spawn_blocking.
pub use blocking::{spawn_blocking, BlockingJoinHandle};

// Buffer management (always available — core infrastructure).
pub use monterey_buffers::{
    try_acquire_buf, AcquireFuture, AlignedBuffer, BufferConfig, BufferPool, BufferRef,
    DetachedBuf, FixedBuf, FixedBufSlice, FixedBufferPool, FixedPoolTier, HugePages, OwnedBuf,
    PoolId, ProvidedBufRef, SharedWaitingPool, WaitingBufferPool, DEFAULT_POOL,
};
pub use monterey_reactor::{acquire_buf, acquire_from, current_provided_ring, waiting_pool};

// Cross-core channels (always available — core infrastructure).
#[allow(deprecated)]
pub use buffer_channel::{buffer_channel, BufferReceiver, BufferSender, RemoteBuf};
pub use cross_channel::{
    cross_channel, cross_channel_mpsc, CrossMpscSender, CrossReceiver, CrossSender,
};
pub use lease::{
    lease_channel, lease_channel_default, BufferLease, LeaseReceiver, LeaseSender, LocalLease,
};
pub use spsc::{spsc_channel, SpscReceiver, SpscSender};

// Reactor — configuration and low-level submission (always available).
pub use monterey_reactor::{
    submit_linked_chain, submit_sqe, write_fixed, ChainError, ChainFuture, FixedFd, IoPollConfig,
    IoStrategy, LinkedChain, NapiConfig, RingConfig, SqPollConfig,
};

// Executor — spawn API and task system (always available).
pub use monterey_executor::request_shutdown;
pub use monterey_executor::{
    join_all, spawn, spawn_on, spawn_on_queue, yield_if_needed, yield_now, JoinHandle,
    RemoteJoinHandle,
};

// Task queues (always available).
pub use monterey_executor::{
    IoPriority, QueueConfig, QueueId, TaskQueue, TaskQueueBuilder, DEFAULT_QUEUE, MAX_QUEUES,
};

// Select macro support (doc-hidden helper called by macro expansion).
#[doc(hidden)]
pub use select::__select_start;

// ── Feature-gated re-exports ─────────────────────────────────────────────────

// Filesystem.
#[cfg(feature = "fs")]
#[cfg_attr(docsrs, doc(cfg(feature = "fs")))]
pub use monterey_fs::{
    dirsync, fadvise, fallocate, fdatasync, fsync, ftruncate, mkdir, open, pipe, read, read_buf,
    read_buf_n, read_direct, read_into, readv, readv_direct, rename, rename_noreplace, rmdir,
    splice, statx, sync_file_range, tee, unlink, write, write_buf, write_buf_n, write_direct,
    write_provided, writev, writev_direct, IoChain, OpenFlags, SpliceFlags, StatxMask,
};

// Network I/O.
#[cfg(feature = "net")]
#[cfg_attr(docsrs, doc(cfg(feature = "net")))]
pub use monterey_net::{
    accept, accept_once, close, getsockopt, peek_from, recv, recv_bundle, recv_bundle_once,
    recv_from, recv_msg_multi, recv_once, recv_zc, send, send_bundle, send_fixed, send_to,
    send_to_zc, send_zc, send_zc_report, setsockopt, shutdown, tcp_connect, tcp_listen,
    tcp_listen_reuseport, udp_bind, udp_bind_reuseaddr, udp_bind_reuseport, udp_connect,
    unix_connect, unix_listen, AcceptStream, Datagram, LazySocketAddr, RecvBundleStream,
    RecvMsgStream, RecvStream, Shutdown, TcpListener, TcpStream, UdpSocket, UnixListener,
    UnixStream, ZcRxBuf, ZcRxConfig, ZcRxIfq, ZcRxStream, ZcSendResult,
};

// Local channels.
#[cfg(feature = "channel")]
#[cfg_attr(docsrs, doc(cfg(feature = "channel")))]
pub use monterey_channel::{
    bounded, oneshot, unbounded, OneshotReceiver, OneshotSender, Receiver, RecvError, SendError,
    Sender, TryRecvError, TrySendError, UnboundedReceiver, UnboundedSender,
};

// Sync primitives.
#[cfg(feature = "sync")]
#[cfg_attr(docsrs, doc(cfg(feature = "sync")))]
pub use monterey_sync::{
    Barrier, BarrierWaitResult, FutexCondvar, FutexMutex, FutexMutexGuard, Mutex, MutexGuard,
    Notify, ReadGuard, RwLock, Semaphore, SemaphorePermit, WriteGuard,
};

// Timers.
#[cfg(feature = "timer")]
#[cfg_attr(docsrs, doc(cfg(feature = "timer")))]
pub use monterey_timer::{sleep, sleep_until, timeout, Elapsed, SleepFuture};

// NVMe passthrough.
#[cfg(feature = "nvme")]
#[cfg_attr(docsrs, doc(cfg(feature = "nvme")))]
pub use monterey_nvme::{
    nvme_compare_and_write, nvme_flush, nvme_passthru, nvme_read, nvme_reservation_acquire,
    nvme_reservation_register, nvme_reservation_release, nvme_reservation_report, nvme_verify,
    nvme_write, nvme_write_fua, nvme_write_fua_stream, nvme_write_stream, nvme_write_zeroes,
    nvme_write_zeroes_dealloc, NvmeCommand, NvmeDevice, NvmeDeviceParams, NvmeError, NvmeResult,
};

// AF_XDP raw sockets.
#[cfg(feature = "xdp")]
#[cfg_attr(docsrs, doc(cfg(feature = "xdp")))]
pub use monterey_xdp::{
    RecvFuture, Umem, UmemConfig, XdpBindFlags, XdpConfig, XdpDesc, XdpFrame, XdpPollMode,
    XdpProgram, XdpRxStream, XdpSocket, XdpTx, XdpTxFrame,
};

// XDP userspace network stack (UDP/IPv4 over AF_XDP).
#[cfg(feature = "xdp-net")]
#[cfg_attr(docsrs, doc(cfg(feature = "xdp-net")))]
pub use monterey_xdp_net::{
    MacAddr, ReceivedDatagram, UdpPeer, XdpBuf, XdpNetConfig, XdpNetStack, XdpUdpSocket,
};

// Cluster API.
pub use cluster::{Cluster, ClusterBuilder, ClusterConfig, ClusterHandle, RoleConfig, RoleContext};

// ── Message types (cross-core) ────────────────────────────────────────────────

/// Message type discriminants encoded in the MSG_RING CQE `res` field.
#[repr(u32)]
pub enum MsgType {
    /// Wake a specific task on the receiving core.
    RemoteWake = 1,
    /// Spawn a task on the receiving core (payload = `Box<SpawnPayload>` ptr).
    SpawnRemote = 2,
    /// Application-level 64-bit message.
    AppMessage = 3,
    /// Graceful shutdown signal.
    Shutdown = 4,
    /// Typed cross-core message (payload = `Box<TypedEnvelope>` ptr).
    TypedMessage = 5,
    /// Cross-core channel message (payload = `Box<ChannelEnvelope>` ptr).
    ChannelMessage = 6,
    /// Cross-core channel close notification (payload = inbox ptr).
    ChannelClose = 7,
    /// Cross-core buffer transfer (payload = `Box<BufferEnvelope>` ptr).
    BufferTransfer = 8,
    /// Buffer return to origin pool (payload = packed pool_id + index).
    BufferReturn = 9,
    /// Buffer channel close notification (payload = Box<BufferCloseEnvelope> ptr).
    BufferChannelClose = 10,
}

// ── Cross-core API ────────────────────────────────────────────────────────────

/// Send a 64-bit application message to a specific core.
///
/// The message is delivered via `IORING_OP_MSG_RING` and dispatched to the
/// handler registered with [`on_app_message`] on the target core.
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn send_to_core(core_id: usize, message: u64) {
    with_reactor_mut(|reactor| {
        let shared_ptr = monterey_executor::current_shared();
        assert!(
            !shared_ptr.is_null(),
            "send_to_core: not on a monterey core thread"
        );
        let shared = unsafe { &*shared_ptr };
        let target_fd = shared.ring_fd_table.get(core_id);
        reactor.send_msg(target_fd, MsgType::AppMessage as u32, message);
    });
}

/// Register a handler for application messages on the current core.
///
/// Called during core initialization. The handler receives 64-bit payloads
/// sent via [`send_to_core`].
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn on_app_message(handler: impl Fn(u64) + 'static) {
    CURRENT_EXECUTOR.with(|e| {
        let mut guard = e.borrow_mut();
        let executor = guard
            .as_mut()
            .expect("on_app_message: not on a monterey core");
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
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn send_typed<T: Send + 'static>(core_id: usize, message: T) {
    use monterey_executor::typed_msg::make_envelope;

    let envelope = make_envelope(message);
    let ptr = Box::into_raw(Box::new(envelope)) as u64;

    with_reactor_mut(|reactor| {
        let shared_ptr = monterey_executor::current_shared();
        assert!(
            !shared_ptr.is_null(),
            "send_typed: not on a monterey core thread"
        );
        let shared = unsafe { &*shared_ptr };
        let target_fd = shared.ring_fd_table.get(core_id);
        reactor.send_msg(target_fd, MsgType::TypedMessage as u32, ptr);
    });
}

/// Register a handler for typed cross-core messages on the current core.
///
/// Only one typed handler per core. For multiple message types, use an enum.
///
/// # Panics
/// Panics if called outside a monterey runtime thread.
pub fn on_typed_message<T: Send + 'static>(handler: impl Fn(T) + 'static) {
    CURRENT_EXECUTOR.with(|e| {
        let mut guard = e.borrow_mut();
        let executor = guard
            .as_mut()
            .expect("on_typed_message: not on a monterey core");
        executor.set_typed_message_handler(Box::new(move |envelope| {
            // SAFETY: T matches the type used by the sender's `send_typed::<T>()`.
            let value: T = unsafe { envelope.into_inner() };
            handler(value);
        }));
    });
}

// ── Utility ───────────────────────────────────────────────────────────────────

/// Returns the current core's 0-based index within the runtime.
pub fn current_core_id() -> usize {
    monterey_executor::CORE_ID.with(|id| id.get())
}

/// Returns the number of cores in the running runtime.
///
/// Returns 1 if called outside a runtime thread (e.g., during startup).
pub fn core_count() -> usize {
    let ptr = monterey_executor::current_shared();
    if ptr.is_null() {
        1
    } else {
        unsafe { (*ptr).core_count }
    }
}

// ── Convenience entrypoints ───────────────────────────────────────────────────

/// Start a single-core runtime and run `init` on it.
///
/// This is the simplest way to start monterey. The init function is called
/// once after the core is fully initialized — use [`spawn`] inside to queue
/// async tasks.
///
/// Blocks until all cores exit.
///
/// ```
/// monterey::run(|| {
///     monterey::spawn(async {
///         println!("hello!");
/// #       monterey::request_shutdown();
///     });
/// }).unwrap();
/// ```
pub fn run(init: impl Fn() + Send + Sync + 'static) -> io::Result<()> {
    Cluster::builder().cores(1).init(init).run()
}

/// Start a multi-core runtime and run `init` on each core.
///
/// Each core calls `init` independently after initialization. Use
/// [`current_core_id()`] to run different logic on different cores.
///
/// Blocks until all cores exit.
///
/// ```no_run
/// monterey::run_on(4, || {
///     monterey::spawn(async {
///         println!("core {} ready", monterey::current_core_id());
///     });
/// }).unwrap();
/// ```
pub fn run_on(cores: usize, init: impl Fn() + Send + Sync + 'static) -> io::Result<()> {
    Cluster::builder().cores(cores).init(init).run()
}

// ── Runtime lifecycle ─────────────────────────────────────────────────────────

/// Low-level runtime configuration.
///
/// Most users should prefer [`run()`], [`run_on()`], or [`Cluster::builder()`]
/// for a simpler startup experience.
pub struct RuntimeConfig {
    /// Number of core threads to start.
    ///
    /// Defaults to the number of available logical CPUs.
    pub core_count: usize,

    /// io_uring configuration applied to each core's main ring.
    pub ring: RingConfig,

    /// Buffer pool configuration applied to each core.
    pub buffers: BufferConfig,

    /// Optional function run on each core thread after initialization.
    ///
    /// Called once per core after the reactor, buffer pool, and executor are
    /// all set up. Use [`spawn`] inside to queue initial async tasks.
    /// Use [`current_core_id()`] to run different logic on different cores.
    pub init_fn: Option<Arc<dyn Fn() + Send + Sync>>,

    /// Queue configurations to pre-create on each core.
    ///
    /// Index 0 is always the default queue. If empty, a single default queue
    /// with shares=100 and budget=128 is created automatically.
    pub queues: Vec<QueueConfig>,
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
            queues: Vec::new(),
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
    /// Returns a `RuntimeHandle` for external interaction and a
    /// `RuntimeJoinHandle` to wait for all cores to exit.
    pub fn start(config: RuntimeConfig) -> io::Result<(RuntimeHandle, RuntimeJoinHandle)> {
        let core_count = config.core_count;
        let shared = Arc::new(RuntimeShared::new(core_count, 0));
        let runtime_id = monterey_executor::register_runtime(shared.clone());
        let barrier = Arc::new(StdBarrier::new(core_count));
        // Abort flag: set if any thread fails to spawn. Threads check this
        // after the barrier and exit early, preventing a partial startup from
        // running an incomplete cluster.
        let abort = Arc::new(AtomicBool::new(false));
        // Shared shutdown flag so request_shutdown() works from within tasks.
        let shutdown_flag = Arc::new(AtomicBool::new(false));
        // Shutdown barrier: all cores wait here after dropping their executor
        // before proceeding to free buffers. Prevents orphaned leased buffers.
        let shutdown_barrier = Arc::new(StdBarrier::new(core_count));

        let queue_configs = Arc::new(config.queues);
        let mut threads = Vec::with_capacity(core_count);

        for core_id in 0..core_count {
            let thread_shared = Arc::clone(&shared);
            let thread_barrier = Arc::clone(&barrier);
            let thread_abort = Arc::clone(&abort);
            let ring = config.ring.clone();
            let buffers = config.buffers.clone();
            let queue_configs = Arc::clone(&queue_configs);

            // Wrap the user's init_fn to also spawn the eventfd reader task.
            let user_init = config.init_fn.as_ref().map(Arc::clone);
            let init_fn = {
                Box::new(move || {
                    // Eventfd wake is now handled by the event loop directly
                    // (no reader task needed).
                    // Run the user's init function, if any.
                    if let Some(f) = user_init {
                        f();
                    }
                }) as Box<dyn FnOnce() + Send>
            };

            let core_cfg = CoreConfig {
                core_id,
                physical_core: core_id,
                ring,
                buffers,
                scheduler: {
                    let qc = Arc::clone(&queue_configs);
                    Box::new(move || -> Box<dyn monterey_executor::Scheduler> {
                        if qc.is_empty() {
                            Box::new(QueueScheduler::new())
                        } else {
                            Box::new(QueueScheduler::with_queues(qc.to_vec()))
                        }
                    })
                },
                init_fn: Some(init_fn),
                shutdown_flag: Some(Arc::clone(&shutdown_flag)),
                shutdown_barrier: Some(Arc::clone(&shutdown_barrier)),
                shared: thread_shared,
            };

            match thread::Builder::new()
                .name(format!("monterey-core-{core_id}"))
                .spawn(move || {
                    core_main(core_cfg, thread_barrier, thread_abort);
                }) {
                Ok(thread) => threads.push(thread),
                Err(e) => {
                    // Signal already-spawned threads to abort after the barrier.
                    abort.store(true, Ordering::Release);
                    // Unblock threads waiting at the barrier by completing it
                    // from the main thread.
                    for _ in threads.len()..core_count {
                        barrier.wait();
                    }
                    // Join all already-spawned threads (they will see the abort
                    // flag after the barrier and exit).
                    for t in threads {
                        let _ = t.join();
                    }
                    return Err(e);
                }
            }
        }

        let handle = RuntimeHandle { core_count };
        let join_handle = RuntimeJoinHandle {
            threads,
            runtime_id,
        };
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
    pub(crate) threads: Vec<thread::JoinHandle<()>>,
    pub(crate) runtime_id: u8,
}

impl RuntimeJoinHandle {
    /// Block until all core threads have exited.
    ///
    /// Returns an error if any core thread panicked.
    pub fn join(self) -> io::Result<()> {
        for t in self.threads {
            t.join()
                .map_err(|_| io::Error::other("monterey core thread panicked"))?;
        }
        monterey_executor::deregister_runtime(self.runtime_id);
        blocking::shutdown_pool();
        Ok(())
    }
}
