//! io_uring ring setup, configuration, and the core `Reactor` type.

use std::io;
use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use io_uring::{cqueue, squeue, types};

/// Stamp the ioprio field on an SQE if it's currently zero.
///
/// The io-uring crate doesn't expose a post-build ioprio setter on `Entry`,
/// so we reach into the raw `io_uring_sqe` struct. The ioprio field is at
/// byte offset 6 (u16) in the kernel ABI and is stable across kernel versions.
#[inline]
fn stamp_ioprio(sqe: &mut squeue::Entry, ioprio: u16) {
    // SAFETY: Entry is repr(transparent) over io_uring_sqe. The ioprio field
    // is at offset 6. We only write if the current value is 0 (not already set
    // by the opcode builder, e.g., send_zc report usage flag).
    unsafe {
        let ptr = sqe as *mut squeue::Entry as *mut u8;
        let ioprio_ptr = ptr.add(6) as *mut u16;
        if *ioprio_ptr == 0 {
            *ioprio_ptr = ioprio;
        }
    }
}

/// The main ring type — uses 128-byte SQEs for URING_CMD (NVMe passthrough)
/// and 32-byte CQEs so that multishot/ZC RX completions can carry `big_cqe`.
type MainRing = io_uring::IoUring<squeue::Entry128, cqueue::Entry32>;
/// The IOPOLL ring type — 128-byte SQEs for URING_CMD (NVMe passthrough),
/// 32-byte CQEs required by the NVMe driver to carry completion status.
type IoPollRing = io_uring::IoUring<squeue::Entry128, cqueue::Entry32>;

use monterey_buffers::BufferPool;

use crate::cqe::{
    decode_user_data, encode_user_data, CompletionSlab, OpType, RawCqe, SlotId, TimespecIdx,
    TimespecPool,
};
use crate::registered::{FixedFd, FixedFileTable};

/// Batch size for staged CQE collection.
/// Stack-allocated; must be ≥ ring CQ size for a full drain in one pass.
const CQE_BATCH: usize = 256;

// ── Ring configuration ────────────────────────────────────────────────────────

/// Controls the latency-vs-throughput tradeoff in the event loop's submit step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum IoStrategy {
    /// Flush deferred task_work every turn via `submit_and_wait(0)`.
    /// Ensures CQEs from deferred kernel work (send_zc notifications,
    /// timer completions) are available immediately. ~1 extra syscall
    /// arg per turn when SQEs are pending.
    LowLatency,
    /// Use plain `submit()` — deferred task_work only flushed when
    /// the event loop blocks in `submit_and_wait(1)`. Lower syscall
    /// overhead when throughput matters more than tail latency.
    #[default]
    Throughput,
}

/// Configuration for one core's io_uring rings.
#[derive(Clone, Debug)]
pub struct RingConfig {
    /// SQ/CQ ring size for the main ring (power of 2). Default: 1024.
    pub ring_size: u32,

    /// SQPOLL configuration. Default: `None` (disabled).
    ///
    /// SQPOLL dedicates a kernel thread per ring, eliminating `io_uring_enter()`
    /// syscalls at the cost of one full CPU core. Only enable when sustaining
    /// >500K IOPS per core and you have cores to spare.
    pub sqpoll: Option<SqPollConfig>,

    /// IOPOLL ring configuration for O_DIRECT file I/O.
    /// When enabled, O_DIRECT reads/writes are routed to a dedicated ring with
    /// kernel-polled completions, eliminating interrupt overhead.
    /// Default: `Some(IoPollConfig::default())`.
    pub iopoll: Option<IoPollConfig>,

    /// Mid-turn SQE flush threshold. Default: 64.
    ///
    /// SQEs are always flushed at end-of-turn. This threshold triggers
    /// additional mid-turn flushes for pipeline-heavy workloads.
    /// Set to `usize::MAX` to disable, `1` for per-SQE flushing.
    pub submit_threshold: usize,

    /// Maximum number of fixed file slots. Default: 1024.
    pub max_fixed_files: usize,

    /// I/O strategy controlling the submit step. Default: `Throughput`.
    pub io_strategy: IoStrategy,

    /// NAPI busy-poll configuration. Default: `None` (disabled).
    ///
    /// When enabled, the kernel busy-polls the NIC's NAPI context before
    /// falling back to interrupts, reducing network receive latency by
    /// 30-40%. Only effective on NICs that support NAPI.
    pub napi: Option<NapiConfig>,

    /// Minimum wait time in microseconds before returning from submit_and_wait.
    /// Enables completion batching: the kernel waits this long for multiple
    /// completions before returning with just one. Default: `None` (disabled).
    pub min_wait_usec: Option<u32>,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            ring_size: 1024,
            sqpoll: None,
            iopoll: Some(IoPollConfig::default()),
            submit_threshold: 64,
            max_fixed_files: 1024,
            io_strategy: IoStrategy::default(),
            napi: None,
            min_wait_usec: None,
        }
    }
}

/// SQPOLL kernel thread configuration.
#[derive(Clone, Debug)]
pub struct SqPollConfig {
    /// Kernel thread idle timeout in milliseconds before it sleeps.
    pub idle_ms: u32,
    /// Optional CPU affinity for the kernel SQ poll thread.
    pub cpu_affinity: Option<u32>,
}

/// IOPOLL ring configuration.
#[derive(Clone, Debug)]
pub struct IoPollConfig {
    /// SQ/CQ ring size for the IOPOLL ring (power of 2). Default: 256.
    pub ring_size: u32,
}

impl Default for IoPollConfig {
    fn default() -> Self {
        Self { ring_size: 256 }
    }
}

/// NAPI busy-poll configuration for network receive latency reduction.
#[derive(Clone, Debug)]
pub struct NapiConfig {
    /// Busy-poll timeout in microseconds. Typical: 50-100µs.
    pub busy_poll_to: u32,
    /// Prefer busy polling over interrupt-driven receive.
    pub prefer_busy_poll: bool,
}

// ── Cross-core ring fd table ───────────────────────────────────────────────────

/// Shared table of main ring fds, one per core.
/// Populated during runtime bootstrap before the event loops begin.
pub struct RingFdTable {
    fds: Vec<AtomicI32>,
}

impl RingFdTable {
    pub fn new(core_count: usize) -> Self {
        Self {
            fds: (0..core_count).map(|_| AtomicI32::new(-1)).collect(),
        }
    }

    /// Called by each core during init, before entering the event loop.
    pub fn publish(&self, core_id: usize, ring_fd: RawFd) {
        self.fds[core_id].store(ring_fd, Ordering::Release);
    }

    /// Called after all cores have published. Returns the fd for a peer core.
    pub fn get(&self, core_id: usize) -> RawFd {
        self.fds[core_id].load(Ordering::Acquire)
    }

    /// Returns the number of cores in the table.
    pub fn len(&self) -> usize {
        self.fds.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fds.is_empty()
    }
}

// ── Reactor ───────────────────────────────────────────────────────────────────

/// Per-core io_uring reactor.
///
/// Owns the main ring (and optionally the IOPOLL ring), the fixed file table,
/// the completion slab, and submission batching state.
///
/// `Reactor` is `!Send` — it lives entirely on one core thread.
pub struct Reactor {
    /// Main ring — handles NVMe passthrough, network, timers, MSG_RING.
    ring: MainRing,

    /// Optional IOPOLL ring — dedicated to O_DIRECT file I/O.
    iopoll_ring: Option<IoPollRing>,

    /// Fixed file table — registered fds referenced by index in SQEs.
    fixed_files: FixedFileTable,

    /// Pending SQE count for the main ring (mid-turn flush tracking).
    pending_sqes: usize,

    /// Pending SQE count for the IOPOLL ring.
    pending_iopoll_sqes: usize,

    /// Mid-turn flush trigger threshold.
    submit_threshold: usize,

    /// Pre-allocated slab for completion slots (single-shot and multi-shot).
    slab: CompletionSlab,

    /// Current core ID.
    core_id: usize,

    /// Approximate count of in-flight IOPOLL operations.
    iopoll_inflight: usize,

    /// Whether SQPOLL mode is active (kernel thread polls SQ ring).
    sqpoll: bool,

    /// Pre-allocated pool of `Timespec` values for timer SQEs.
    timespec_pool: TimespecPool,

    /// I/O strategy for the event loop's submit step.
    io_strategy: IoStrategy,

    /// Min wait timeout for completion batching (microseconds).
    min_wait_usec: Option<u32>,

    /// I/O priority for the currently-executing task's queue.
    /// Set by the executor before each task poll. Read by `push_sqe()` to
    /// stamp SQEs with the active queue's ioprio. Stored here (not TLS)
    /// because push_sqe() already has `&mut self`.
    pub(crate) current_io_priority: u16,

    /// Set by `dispatch_cqe` when an eventfd wake read completes.
    /// The event loop checks this, drains the wake queue, and re-submits the read.
    pub eventfd_wake_pending: bool,
}

impl Reactor {
    /// Create and initialize the reactor for the given core.
    pub fn new(core_id: usize, config: &RingConfig) -> io::Result<Self> {
        // Build the main ring with all unconditional flags.
        let main_ring = Self::build_main_ring(config)?;

        // Register NAPI busy-poll if configured (best-effort).
        if let Some(ref napi) = config.napi {
            if let Err(e) = register_napi(main_ring_fd(&main_ring), napi) {
                tracing::warn!("NAPI registration failed (non-fatal): {e}");
            }
        }

        // Pre-register a sparse fixed file table so that subsequent
        // register_files() calls can use register_files_update() without
        // needing to unregister first (which would fail with EBUSY if any
        // SQEs reference existing fixed fds).
        main_ring
            .submitter()
            .register_files_sparse(config.max_fixed_files as u32)?;

        // Optionally build the IOPOLL ring.
        let iopoll_ring = config
            .iopoll
            .as_ref()
            .map(Self::build_iopoll_ring)
            .transpose()?;

        // Pre-register a sparse file table on the IOPOLL ring too, so that
        // fixed fds are usable on both rings with the same indices.
        if let Some(ref ring) = iopoll_ring {
            ring.submitter()
                .register_files_sparse(config.max_fixed_files as u32)?;
        }

        // Slab capacity: main ring + IOPOLL ring sizes, with headroom.
        let iopoll_size = config.iopoll.as_ref().map_or(0, |c| c.ring_size as usize);
        let slab_capacity = (config.ring_size as usize + iopoll_size) * 2;

        Ok(Self {
            ring: main_ring,
            iopoll_ring,
            fixed_files: FixedFileTable::new(config.max_fixed_files),
            pending_sqes: 0,
            pending_iopoll_sqes: 0,
            submit_threshold: config.submit_threshold,
            slab: CompletionSlab::new(slab_capacity),
            core_id,
            iopoll_inflight: 0,
            sqpoll: config.sqpoll.is_some(),
            timespec_pool: TimespecPool::new(1024),
            io_strategy: config.io_strategy,
            min_wait_usec: config.min_wait_usec,
            current_io_priority: 0,
            eventfd_wake_pending: false,
        })
    }

    fn build_main_ring(config: &RingConfig) -> io::Result<MainRing> {
        // Use IoUring::<Entry128, Entry32> to enable 128-byte SQEs (for URING_CMD)
        // and 32-byte CQEs (for ZC RX big_cqe). IORING_SETUP_SQE128 and
        // IORING_SETUP_CQE32 are set automatically by the type parameters.
        let mut builder = MainRing::builder();
        builder.setup_single_issuer(); // Compatible with both modes.

        // SUBMIT_ALL: if one SQE in a batch fails, continue processing the
        // rest rather than silently dropping them (which would hang tasks).
        builder.setup_submit_all();

        if let Some(ref sq) = config.sqpoll {
            // SQPOLL: kernel thread polls the SQ ring. Incompatible with both
            // DEFER_TASKRUN and COOP_TASKRUN.
            builder.setup_sqpoll(sq.idle_ms);
            if let Some(cpu) = sq.cpu_affinity {
                builder.setup_sqpoll_cpu(cpu);
            }
        } else {
            // Default: DEFER_TASKRUN for explicit completion control.
            builder.setup_defer_taskrun();
        }

        builder.build(config.ring_size)
    }

    fn build_iopoll_ring(config: &IoPollConfig) -> io::Result<IoPollRing> {
        IoPollRing::builder()
            .setup_iopoll() // IORING_SETUP_IOPOLL — kernel polls for completions
            .setup_single_issuer()
            .setup_submit_all()
            .build(config.ring_size)
    }

    /// Return the raw fd of the main ring (for cross-core MSG_RING).
    pub fn ring_fd(&self) -> RawFd {
        // AsRawFd is implemented for IoUring<S, C> in the io-uring crate.
        use std::os::unix::io::AsRawFd as _;
        self.ring.as_raw_fd()
    }

    /// Register file descriptors with the main ring only.
    ///
    /// Use for fds that never touch the IOPOLL ring: network sockets,
    /// pipes, timers, etc.
    pub fn register_files(&mut self, fds: &[RawFd]) -> io::Result<Vec<FixedFd>> {
        let mut result = Vec::with_capacity(fds.len());
        for &fd in fds {
            let fixed = self
                .fixed_files
                .insert(fd)
                .ok_or_else(|| io::Error::other("fixed file table full"))?;
            self.ring
                .submitter()
                .register_files_update(fixed.index(), &[fd])?;
            result.push(fixed);
        }
        Ok(result)
    }

    /// Register file descriptors with both the main ring and the IOPOLL ring.
    ///
    /// Use for fds whose I/O routes to the IOPOLL ring: O_DIRECT file fds
    /// (read/write) and NVMe character devices (URING_CMD).  These fds also
    /// need the main ring for non-pollable ops (fsync, close, admin cmds).
    pub fn register_files_all(&mut self, fds: &[RawFd]) -> io::Result<Vec<FixedFd>> {
        let mut result = Vec::with_capacity(fds.len());
        for &fd in fds {
            let fixed = self
                .fixed_files
                .insert(fd)
                .ok_or_else(|| io::Error::other("fixed file table full"))?;
            self.ring
                .submitter()
                .register_files_update(fixed.index(), &[fd])?;
            if let Some(ref iopoll) = self.iopoll_ring {
                iopoll
                    .submitter()
                    .register_files_update(fixed.index(), &[fd])?;
            }
            result.push(fixed);
        }
        Ok(result)
    }

    /// Register a buffer pool with the ring.
    /// After this call, buffers in the pool can be referenced by index in SQEs.
    pub fn register_buffers(&mut self, pool: &dyn BufferPool) -> io::Result<()> {
        let iovecs = pool.as_iovecs();
        self.register_buffers_raw(&iovecs)
    }

    /// Register a pre-built iovec array with both rings.
    ///
    /// Used by the tiered buffer system to register a combined array
    /// containing both provided-ring (small) and fixed-pool (large) buffers
    /// in a single `IORING_REGISTER_BUFFERS` call.
    ///
    /// For the IOPOLL ring, attempts `IORING_REGISTER_CLONE_BUFFERS` first
    /// (O(1) vs O(buffer_size)), falling back to a full register if the
    /// kernel doesn't support it.
    ///
    /// # Safety (caller contract)
    ///
    /// The memory backing each iovec must remain valid until
    /// `unregister_buffers()` is called or the ring is destroyed.
    pub fn register_buffers_raw(&mut self, iovecs: &[libc::iovec]) -> io::Result<()> {
        // SAFETY: iovecs are valid for the lifetime of the pools (caller contract).
        unsafe {
            self.ring.submitter().register_buffers(iovecs)?;
        }
        // Mirror to IOPOLL ring so ReadFixed/WriteFixed work on both rings.
        if let Some(ref iopoll) = self.iopoll_ring {
            // Try clone_buffers first (Linux 6.12+, O(1) init).
            if clone_buffers(self.ring_fd(), iopoll_ring_fd(iopoll)).is_err() {
                // Fallback: full register.
                // SAFETY: same iovecs — valid for the lifetime of the pools.
                unsafe {
                    iopoll.submitter().register_buffers(iovecs)?;
                }
            }
        }
        Ok(())
    }

    /// Register a sparse buffer table with room for clone targets.
    ///
    /// Registers `total_slots` as a sparse table (empty slots valid for
    /// `CLONE_BUFFERS`), then populates the first `iovecs.len()` entries
    /// with the provided real buffers. Slots `iovecs.len()..total_slots`
    /// remain empty and can be used as `CLONE_BUFFERS` destinations.
    ///
    /// For the IOPOLL ring, clones the entire table from the main ring.
    ///
    /// # Safety (caller contract)
    ///
    /// The memory backing each iovec must remain valid until
    /// `unregister_buffers()` is called or the ring is destroyed.
    pub fn register_buffers_sparse(
        &mut self,
        iovecs: &[libc::iovec],
        total_slots: u32,
    ) -> io::Result<()> {
        // Step 1: Register a sparse table with total_slots empty entries.
        self.ring.submitter().register_buffers_sparse(total_slots)?;

        // Step 2: Populate the real buffer entries (provided ring + fixed pools).
        if !iovecs.is_empty() {
            unsafe {
                self.ring
                    .submitter()
                    .register_buffers_update(0, iovecs, None)?;
            }
        }

        // Mirror to IOPOLL ring.
        if let Some(ref iopoll) = self.iopoll_ring {
            if clone_buffers(self.ring_fd(), iopoll_ring_fd(iopoll)).is_err() {
                // Fallback: sparse + update on IOPOLL ring too.
                iopoll.submitter().register_buffers_sparse(total_slots)?;
                if !iovecs.is_empty() {
                    unsafe {
                        iopoll
                            .submitter()
                            .register_buffers_update(0, iovecs, None)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Unregister fixed buffers from both rings.
    pub fn unregister_buffers(&self) -> io::Result<()> {
        self.ring.submitter().unregister_buffers()?;
        if let Some(ref iopoll) = self.iopoll_ring {
            iopoll.submitter().unregister_buffers()?;
        }
        Ok(())
    }

    // ── Provided buffer ring registration ─────────────────────────────────────

    /// Register a provided buffer ring with the main ring.
    ///
    /// When `incremental` is true, the kernel uses `IOU_PBUF_RING_INC` mode:
    /// buffers are partially consumed and reused across successive receives.
    ///
    /// # Safety
    ///
    /// The ring memory at `ring_addr` must remain valid until `unregister_buf_ring`
    /// is called or the ring is destroyed.
    pub fn register_buf_ring(
        &self,
        ring_addr: u64,
        entries: u16,
        bgid: u16,
        incremental: bool,
    ) -> io::Result<()> {
        const IOU_PBUF_RING_INC: u16 = 2;
        let flags = if incremental { IOU_PBUF_RING_INC } else { 0 };
        unsafe {
            self.ring
                .submitter()
                .register_buf_ring_with_flags(ring_addr, entries, bgid, flags)?;
        }
        Ok(())
    }

    /// Unregister a provided buffer ring.
    pub fn unregister_buf_ring(&self, bgid: u16) -> io::Result<()> {
        self.ring.submitter().unregister_buf_ring(bgid)
    }

    // ── Completion slot management ────────────────────────────────────────────

    /// Allocate a slab slot and return `(user_data, SlotId)`.
    ///
    /// The `user_data` encodes the slot index and generation for dispatch.
    pub fn alloc_completion(&self, op: OpType) -> (u64, SlotId) {
        let slot_id = self.slab.alloc();
        let ud = encode_user_data(op, slot_id);
        (ud, slot_id)
    }

    /// Shared reference to the completion slab (for polling from futures).
    pub fn slab(&self) -> &CompletionSlab {
        &self.slab
    }

    /// Allocate a slab slot for a multi-shot operation and return `(user_data, SlotId)`.
    ///
    /// Multi-shot slots queue CQEs internally and are polled via `slab().poll_multi()`.
    pub fn alloc_multi_completion(&self, op: OpType) -> (u64, SlotId) {
        let slot_id = self.slab.alloc_multi();
        let ud = encode_user_data(op, slot_id);
        (ud, slot_id)
    }

    // ── SQE submission ────────────────────────────────────────────────────────

    /// Push an SQE into the main ring's submission queue and conditionally flush.
    ///
    /// Converts the 64-byte `Entry` to a 128-byte `Entry128` (the ring's native
    /// SQE size). The extra 64 bytes are zeroed automatically.
    ///
    /// If the current task has an I/O priority set (via its queue), and the SQE
    /// doesn't already have an ioprio value, the queue's ioprio is stamped.
    ///
    /// If the SQ ring is full, flushes pending SQEs first and retries.
    /// This handles SQPOLL backpressure where the kernel thread hasn't yet
    /// consumed previous submissions.
    pub fn push_sqe(&mut self, mut sqe: squeue::Entry) {
        if self.current_io_priority != 0 {
            stamp_ioprio(&mut sqe, self.current_io_priority);
        }
        let sqe128 = squeue::Entry128::from(sqe);
        self.push_sqe128(sqe128);
    }

    /// Push a 128-byte SQE (for URING_CMD / NVMe passthrough).
    ///
    /// If the SQ ring is full, flushes pending SQEs first and retries.
    pub fn push_sqe128(&mut self, sqe: squeue::Entry128) {
        // SAFETY: the SQE is fully initialized; we own the ring exclusively.
        let pushed = unsafe { self.ring.submission().push(&sqe).is_ok() };

        if !pushed {
            // SQ ring full — flush to the kernel and retry.
            self.flush_sq();
            unsafe {
                self.ring
                    .submission()
                    .push(&sqe)
                    .expect("SQ still full after flush — ring_size too small");
            }
        }

        self.pending_sqes += 1;

        if self.pending_sqes >= self.submit_threshold {
            self.submit().expect("mid-turn submit failed");
        }
    }

    /// Push an SQE into the IOPOLL ring (for O_DIRECT file I/O).
    ///
    /// If the IOPOLL SQ ring is full, flushes it first.
    pub fn push_sqe_iopoll(&mut self, mut sqe: squeue::Entry) {
        if self.current_io_priority != 0 {
            stamp_ioprio(&mut sqe, self.current_io_priority);
        }
        let sqe128 = squeue::Entry128::from(sqe);
        if let Some(ref mut iopoll) = self.iopoll_ring {
            let pushed = unsafe { iopoll.submission().push(&sqe128).is_ok() };
            if !pushed {
                let _ = iopoll.submit();
                self.pending_iopoll_sqes = 0;
                unsafe {
                    iopoll
                        .submission()
                        .push(&sqe128)
                        .expect("IOPOLL SQ still full after flush");
                }
            }
            self.pending_iopoll_sqes += 1;
            self.iopoll_inflight += 1;
        } else {
            // Fallback: send to main ring.
            self.push_sqe128(sqe128);
        }
    }

    /// Push a 128-byte SQE into the IOPOLL ring (for NVMe passthrough I/O).
    /// Falls back to the main ring if IOPOLL is not configured.
    ///
    /// If the IOPOLL SQ ring is full, flushes it first.
    pub fn push_sqe128_iopoll(&mut self, sqe: squeue::Entry128) {
        if let Some(ref mut iopoll) = self.iopoll_ring {
            let pushed = unsafe { iopoll.submission().push(&sqe).is_ok() };
            if !pushed {
                let _ = iopoll.submit();
                self.pending_iopoll_sqes = 0;
                unsafe {
                    iopoll
                        .submission()
                        .push(&sqe)
                        .expect("IOPOLL SQ still full after flush");
                }
            }
            self.pending_iopoll_sqes += 1;
            self.iopoll_inflight += 1;
        } else {
            self.push_sqe128(sqe);
        }
    }

    /// Flush the SQ ring to make room for more SQEs.
    ///
    /// With SQPOLL, this wakes the kernel thread to consume pending SQEs.
    /// With DEFER_TASKRUN, this submits pending SQEs synchronously.
    /// Called automatically by `push_sqe` when the ring is full.
    fn flush_sq(&mut self) {
        // Use submit_and_wait(0) which properly handles SQPOLL wakeup
        // via the io-uring crate's SQ_NEED_WAKEUP check.
        let _ = self.ring.submit();
        self.pending_sqes = 0;

        if self.sqpoll {
            // SQPOLL: the kthread needs time to process the SQEs.
            // Spin briefly, re-reading the SQ head each iteration,
            // until at least some capacity is freed.
            for _ in 0..1000 {
                if !self.ring.submission().is_full() {
                    return;
                }
                std::hint::spin_loop();
            }
        }
    }

    /// Flush all pending SQEs on the main ring.
    pub fn submit(&mut self) -> io::Result<usize> {
        if self.pending_sqes == 0 {
            return Ok(0);
        }
        let n = self.ring.submit()?;
        self.pending_sqes = 0;
        Ok(n)
    }

    /// Flush all pending SQEs on the IOPOLL ring.
    pub fn submit_iopoll(&mut self) -> io::Result<usize> {
        if let Some(ref mut iopoll) = self.iopoll_ring {
            if self.pending_iopoll_sqes == 0 {
                return Ok(0);
            }
            let n = iopoll.submit()?;
            self.pending_iopoll_sqes = 0;
            Ok(n)
        } else {
            Ok(0)
        }
    }

    /// Submit pending SQEs and flush deferred task_work without blocking.
    ///
    /// Calls `io_uring_enter(to_submit, 0, IORING_ENTER_GETEVENTS)`.
    /// With `IORING_SETUP_DEFER_TASKRUN`, the `GETEVENTS` flag forces
    /// the kernel to run pending task_work (which generates deferred CQEs
    /// like send_zc notifications). `min_complete=0` ensures we return
    /// immediately rather than blocking.
    ///
    /// Note: the io-uring crate's `submit_and_wait(0)` does NOT set
    /// `GETEVENTS` when `want==0`, so we call `enter()` directly.
    pub fn submit_and_flush(&mut self) -> io::Result<usize> {
        let to_submit = self.pending_sqes as u32;
        // SAFETY: parameters are correct — GETEVENTS with min_complete=0
        // is a non-blocking task_work flush.
        let n = unsafe {
            self.ring.submitter().enter::<libc::sigset_t>(
                to_submit,
                0,
                io_uring::EnterFlags::GETEVENTS.bits(),
                None,
            )?
        };
        self.pending_sqes = 0;
        Ok(n)
    }

    /// Submit and block until at least `min` completions arrive on the main ring.
    ///
    /// When `min_wait_usec` is configured, uses `submit_with_args` with
    /// the min-wait timeout for better completion batching.
    pub fn submit_and_wait(&mut self, min: usize) -> io::Result<usize> {
        if let Some(usec) = self.min_wait_usec {
            let args = types::SubmitArgs::new().min_wait_usec(usec);
            self.ring.submitter().submit_with_args(min, &args)
        } else {
            self.ring.submit_and_wait(min)
        }
    }

    /// Submit and block with a timeout.
    ///
    /// Submits a `IORING_OP_TIMEOUT` SQE that fires after `timeout`, then
    /// blocks until at least `min` completions arrive. The timeout CQE itself
    /// counts towards `min`, so the call returns no later than `timeout` even
    /// if no real I/O completes. Any stale timeout CQEs that arrive on
    /// subsequent polls are silently discarded (user_data = 0, no slot).
    pub fn submit_and_wait_timeout(&mut self, min: usize, timeout: Duration) -> io::Result<usize> {
        let ts = types::Timespec::new()
            .sec(timeout.as_secs())
            .nsec(timeout.subsec_nanos());

        // SAFETY: `ts` is live for the entire duration of this function,
        // which includes the io_uring_enter syscall inside submit_and_wait.
        // The kernel reads the Timespec value synchronously at submission.
        let timeout_sqe = io_uring::opcode::Timeout::new(&ts as *const types::Timespec)
            .build()
            .user_data(0); // Not tracked in the completion slab.

        self.push_sqe(timeout_sqe);
        self.ring.submit_and_wait(min)
    }

    /// Submit pending IOPOLL SQEs and block until at least `min` completions.
    ///
    /// Combines SQE submission and completion waiting into a single
    /// `io_uring_enter` syscall. Uses the kernel's IOPOLL mechanism:
    /// `IORING_ENTER_GETEVENTS` causes the kernel to spin-poll the device's
    /// completion queue, returning as soon as completions are ready
    /// (microseconds for NVMe, not milliseconds).
    pub fn submit_and_wait_iopoll(&mut self, min: usize) -> io::Result<usize> {
        if let Some(ref mut iopoll) = self.iopoll_ring {
            self.pending_iopoll_sqes = 0;
            iopoll.submit_and_wait(min)
        } else {
            Ok(0)
        }
    }

    /// True if there are SQEs queued but not yet submitted on the main ring.
    pub fn has_pending(&self) -> bool {
        self.pending_sqes > 0
    }

    /// True if there are SQEs queued on the IOPOLL ring.
    pub fn has_pending_iopoll(&self) -> bool {
        self.pending_iopoll_sqes > 0
    }

    /// True if there are in-flight operations on the IOPOLL ring.
    pub fn has_iopoll_inflight(&self) -> bool {
        self.iopoll_inflight > 0
    }

    /// Whether SQPOLL mode is active (kernel thread polls the SQ ring).
    pub fn is_sqpoll(&self) -> bool {
        self.sqpoll
    }

    /// The I/O strategy for this reactor's event loop submit step.
    pub fn io_strategy(&self) -> IoStrategy {
        self.io_strategy
    }

    /// Non-blocking peek at the CQ ring for available completions.
    ///
    /// Syncs the CQ tail from shared memory (an atomic load, no syscall)
    /// and returns true if any CQEs are waiting. Does not consume them —
    /// they remain in the ring for the next `poll_completions()` call.
    ///
    /// This is the SQPOLL fast-path: the kernel thread writes CQEs directly
    /// to the shared CQ ring, so we can detect them without `io_uring_enter()`.
    pub fn has_completions(&mut self) -> bool {
        // Use ManuallyDrop to avoid the CompletionQueue::Drop impl, which
        // writes CQ head with Release ordering even when we didn't consume
        // any entries. In a tight spin loop, that spurious write causes
        // cache-line bouncing with the kernel SQPOLL thread.
        let cq = std::mem::ManuallyDrop::new(self.ring.completion());
        // completion() already reads both head and tail with Acquire ordering.
        !cq.is_empty()
    }

    // ── Completion polling ────────────────────────────────────────────────────

    /// Poll for completions from both rings and dispatch to waiting tasks.
    /// Returns the total number of completions processed.
    ///
    /// Uses a staged-drain strategy to avoid borrow conflicts:
    /// collect raw CQE integers → drop ring borrow → dispatch via slab/map.
    ///
    /// `msg_fn(result, payload)` is called for each MSG_RING CQE (cross-core message).
    pub fn poll_completions<G>(&mut self, mut msg_fn: G) -> usize
    where
        G: FnMut(i32, u64),
    {
        let mut total = 0;

        // ── Phase 1: IOPOLL ring (latency-sensitive O_DIRECT / NVMe) ─────
        if self.iopoll_ring.is_some() {
            // Non-blocking poll: ask the kernel to check the block device queue.
            if let Some(ref mut iopoll) = self.iopoll_ring {
                let _ = iopoll.submit(); // 0 min_complete → non-blocking
                iopoll.completion().sync();
            }
            total += self.collect_and_dispatch_iopoll(&mut msg_fn);
        }

        // ── Phase 2: Main ring ──────────────────────────────────────────────
        self.ring.completion().sync();
        total += self.collect_and_dispatch_main(&mut msg_fn);

        total
    }

    fn collect_and_dispatch_main<G>(&mut self, msg_fn: &mut G) -> usize
    where
        G: FnMut(i32, u64),
    {
        let mut batch = [RawCqe::default(); CQE_BATCH];
        let mut total = 0;

        loop {
            let n = {
                let mut cq = self.ring.completion();
                let mut i = 0;
                for cqe in cq.by_ref().take(CQE_BATCH) {
                    batch[i] = RawCqe {
                        user_data: cqe.user_data(),
                        result: cqe.result(),
                        flags: cqe.flags(),
                        big_cqe: *cqe.big_cqe(),
                    };
                    i += 1;
                }
                i
            }; // cq borrow dropped here.

            if n == 0 {
                break;
            }

            for raw in &batch[..n] {
                self.dispatch_cqe(raw, msg_fn);
            }

            total += n;

            if n < CQE_BATCH {
                break;
            }
        }

        total
    }

    fn collect_and_dispatch_iopoll<G>(&mut self, msg_fn: &mut G) -> usize
    where
        G: FnMut(i32, u64),
    {
        let mut batch = [RawCqe::default(); CQE_BATCH];
        let mut total = 0;

        loop {
            let n = {
                let iopoll = match self.iopoll_ring.as_mut() {
                    Some(r) => r,
                    None => break,
                };
                let mut i = 0;
                for cqe in iopoll.completion().by_ref().take(CQE_BATCH) {
                    batch[i] = RawCqe {
                        user_data: cqe.user_data(),
                        result: cqe.result(),
                        flags: cqe.flags(),
                        big_cqe: *cqe.big_cqe(),
                    };
                    i += 1;
                }
                i
            }; // iopoll borrow dropped.

            if n == 0 {
                break;
            }

            for raw in &batch[..n] {
                self.dispatch_cqe(raw, msg_fn);
                if self.iopoll_inflight > 0 {
                    self.iopoll_inflight -= 1;
                }
            }

            total += n;

            if n < CQE_BATCH {
                break;
            }
        }

        total
    }

    fn dispatch_cqe<G>(&mut self, raw: &RawCqe, msg_fn: &mut G)
    where
        G: FnMut(i32, u64),
    {
        // MSG_RING CQEs are identified by IORING_CQE_F_MSG_RING (bit 24) in
        // the CQE flags field. When this bit is set, the user_data and result
        // fields carry the cross-core message payload and type respectively —
        // NOT our encoded token — so we must check the flag FIRST.
        const IORING_CQE_F_MSG_RING: u32 = 1 << 24;
        if raw.flags & IORING_CQE_F_MSG_RING != 0 {
            msg_fn(raw.result, raw.user_data);
            return;
        }

        // Fire-and-forget SQEs use user_data=0 — discard silently.
        if raw.user_data == 0 {
            return;
        }

        let (op, slot_id) = decode_user_data(raw.user_data);

        match op {
            OpType::MsgRing => {
                // Sender-side CQE confirming the MSG_RING SQE was processed.
                // No task to wake.
            }
            OpType::EventFdWake => {
                // Eventfd read completed — cross-core wake data is available.
                // The event loop will drain the wake queue and re-submit the read.
                self.eventfd_wake_pending = true;
            }
            OpType::Timeout | OpType::Io | OpType::FutexWait => {
                self.slab.store_cqe(slot_id, raw, cqueue::more(raw.flags));
            }
        }
    }

    // ── Timer operations ──────────────────────────────────────────────────────

    /// Submit an `IORING_OP_TIMEOUT` SQE with a pooled timespec.
    ///
    /// Allocates a `Timespec` from the internal pool (no heap allocation).
    /// Returns `(user_data, slot_id, timespec_idx)` — the caller must hold
    /// `timespec_idx` and release it via `release_timespec()` when the timer
    /// completes or is cancelled.
    pub fn submit_timeout(
        &mut self,
        ts: io_uring::types::Timespec,
        waker: &std::task::Waker,
    ) -> (u64, SlotId, TimespecIdx) {
        let (user_data, slot_id) = self.alloc_completion(OpType::Timeout);
        self.slab.register_waker(slot_id, waker);

        let (ts_idx, ts_ptr) = self.timespec_pool.alloc(ts);

        let sqe = io_uring::opcode::Timeout::new(ts_ptr)
            .flags(io_uring::types::TimeoutFlags::ABS)
            .build()
            .user_data(user_data);

        self.push_sqe(sqe);
        (user_data, slot_id, ts_idx)
    }

    /// Return a timespec slot to the pool.
    pub fn release_timespec(&mut self, idx: TimespecIdx) {
        self.timespec_pool.release(idx);
    }

    /// Write a new value into an existing timespec slot and return a stable pointer.
    pub fn update_timespec(
        &mut self,
        idx: TimespecIdx,
        ts: io_uring::types::Timespec,
    ) -> *const io_uring::types::Timespec {
        self.timespec_pool.update(idx, ts)
    }

    /// Submit `IORING_OP_ASYNC_CANCEL` targeting `user_data`.
    pub fn cancel_op(&mut self, user_data: u64) {
        let (_, slot_id) = decode_user_data(user_data);
        // Release the slab entry so dispatch_cqe() discards the
        // eventual -ECANCELED CQE (generation mismatch).
        // Works for both single-shot and multi-shot slots.
        self.slab.release(slot_id);

        let sqe = io_uring::opcode::AsyncCancel::new(user_data)
            .build()
            .user_data(0); // We don't care about the cancel CQE.

        self.push_sqe(sqe);
    }

    /// Update the deadline of an in-flight timer.
    ///
    /// # Safety
    ///
    /// `ts` must remain valid until the SQE is consumed by the kernel.
    pub fn update_timeout(&mut self, user_data: u64, ts: *const types::Timespec) -> io::Result<()> {
        let sqe = io_uring::opcode::TimeoutUpdate::new(user_data, ts)
            .flags(io_uring::types::TimeoutFlags::ABS)
            .build()
            .user_data(0);
        self.push_sqe(sqe);
        Ok(())
    }

    /// True if the IOPOLL ring is configured.
    pub fn has_iopoll(&self) -> bool {
        self.iopoll_ring.is_some()
    }

    pub fn core_id(&self) -> usize {
        self.core_id
    }

    /// Allocate a fixed slot for direct fd installation (main ring only).
    ///
    /// Returns `(FixedFd, DestinationSlot)` — the `FixedFd` for later use,
    /// and the `DestinationSlot` to pass to the SQE's `file_index()`.
    /// The kernel will install the resulting fd directly into this slot,
    /// bypassing the process fd table entirely.
    pub fn alloc_fixed_slot(&mut self) -> io::Result<(FixedFd, types::DestinationSlot)> {
        let fixed = self
            .fixed_files
            .alloc_slot()
            .ok_or_else(|| io::Error::other("fixed file table full"))?;
        let dest = types::DestinationSlot::try_from_slot_target(fixed.index())
            .map_err(|_| io::Error::other("slot index too large for DestinationSlot"))?;
        Ok((fixed, dest))
    }

    /// Mark a kernel-allocated fixed slot as occupied (for auto-allocated direct fds).
    ///
    /// Used when the kernel picks a slot via `IORING_FILE_INDEX_ALLOC`
    /// (multishot accept, pipe). Syncs our local tracking with the kernel's choice.
    pub fn mark_slot_occupied(&mut self, index: u32) {
        self.fixed_files.mark_occupied(index);
    }

    /// Look up the raw fd for a registered `FixedFd`.
    pub fn fixed_fd_raw(&self, fd: FixedFd) -> Option<RawFd> {
        self.fixed_files.get(fd)
    }

    /// Release a `FixedFd` slot from the local tracking table.
    ///
    /// Called after `IORING_OP_CLOSE` on a fixed fd completes — the kernel
    /// has already unregistered the fd from its internal table, so we just
    /// need to free the slot in our parallel bookkeeping.
    pub fn deregister_fixed_fd(&mut self, fd: FixedFd) {
        self.fixed_files.remove(fd);
    }

    /// Send a cross-core message to another core via `IORING_OP_MSG_RING`.
    ///
    /// `msg_type` is encoded as the target CQE `res` field.
    /// `payload` is encoded as the target CQE `user_data` field.
    pub fn send_msg(&mut self, target_ring_fd: RawFd, msg_type: u32, payload: u64) {
        // CQE_FLAG_MSG_RING (bit 24) lets the receiver distinguish MSG_RING
        // completions from I/O completions on the target core.
        const CQE_FLAG_MSG_RING: u32 = 1 << 24;
        let sqe = crate::sqe::msg_ring(target_ring_fd, msg_type as i32, payload, CQE_FLAG_MSG_RING)
            .user_data(encode_user_data(
                OpType::MsgRing,
                SlotId {
                    index: 0,
                    generation: 0,
                },
            ));
        self.push_sqe(sqe);
    }

    // ── Eventfd wake read ─────────────────────────────────────────────────────

    /// Submit an eventfd read SQE for cross-core wake detection.
    ///
    /// When another core writes to this core's eventfd (via the waker),
    /// the read completes → `eventfd_wake_pending` is set → the event loop
    /// drains the wake queue and calls this again to re-arm.
    ///
    /// The SQE uses `OpType::EventFdWake` so `dispatch_cqe` recognizes it.
    pub fn submit_eventfd_wake_read(&mut self, eventfd_fd: crate::FixedFd, buf: &mut [u8; 8]) {
        let ud = crate::cqe::encode_user_data(
            crate::cqe::OpType::EventFdWake,
            crate::cqe::SlotId {
                index: 0,
                generation: 0,
            },
        );
        let sqe = io_uring::opcode::Read::new(
            io_uring::types::Fixed(eventfd_fd.0 as u32),
            buf.as_mut_ptr(),
            8,
        )
        .build()
        .user_data(ud);
        self.push_sqe(sqe);
    }

    // ── Cross-core buffer sharing ────────────────────────────────────────────

    /// Clone a single buffer entry from a remote ring into a local slot.
    ///
    /// Uses `IORING_REGISTER_CLONE_BUFFERS` with `nr=1`. O(1) — the kernel
    /// shares the internal buffer descriptor, no page re-pinning needed.
    ///
    /// `src_ring_fd`: the remote core's ring fd (from `RING_FD_TABLE`)
    /// `src_index`: buffer index on the remote ring
    /// `dst_index`: local slot to clone into (from the remote slot bitmap)
    pub fn clone_buffer_slot(
        &self,
        src_ring_fd: RawFd,
        src_index: u32,
        dst_index: u32,
    ) -> io::Result<()> {
        clone_buffers_range(src_ring_fd, self.ring_fd(), src_index, dst_index, 1)
    }

    /// Register a remote buffer's pointer into a sparse slot on this ring.
    ///
    /// This makes the buffer usable for `WRITE_FIXED` on this ring without
    /// needing `CLONE_BUFFERS`. The kernel pins the pages at the given address.
    ///
    /// Call `clear_buffer_slot()` to release the slot when done.
    pub fn register_remote_buffer(&self, index: u32, ptr: *mut u8, len: usize) -> io::Result<()> {
        let iov = libc::iovec {
            iov_base: ptr as *mut libc::c_void,
            iov_len: len,
        };
        unsafe {
            self.ring
                .submitter()
                .register_buffers_update(index, &[iov], None)
        }
    }

    /// Clear a buffer slot, making it available for future use.
    ///
    /// Writes a null iovec via `IORING_REGISTER_BUFFERS_UPDATE` to release
    /// the kernel's reference to the buffer at this slot.
    pub fn clear_buffer_slot(&self, index: u32) -> io::Result<()> {
        let null_iov = libc::iovec {
            iov_base: std::ptr::null_mut(),
            iov_len: 0,
        };
        unsafe {
            self.ring
                .submitter()
                .register_buffers_update(index, &[null_iov], None)
        }
    }

    // ── IFQ registration ────────────────────────────────────────────────────

    /// Register a ZC RX interface queue on the main ring.
    pub fn register_ifq(&self, ifq_reg: &io_uring::types::io_uring_zcrx_ifq_reg) -> io::Result<()> {
        self.ring.submitter().register_ifq(ifq_reg)
    }
}

// ── Ring fd helpers ───────────────────────────────────────────────────────────

/// Get the raw fd of the main ring (before it's stored in Reactor).
fn main_ring_fd(ring: &MainRing) -> RawFd {
    use std::os::unix::io::AsRawFd as _;
    ring.as_raw_fd()
}

/// Get the raw fd of an IOPOLL ring.
fn iopoll_ring_fd(ring: &IoPollRing) -> RawFd {
    use std::os::unix::io::AsRawFd as _;
    ring.as_raw_fd()
}

/// Register NAPI busy-poll on a ring via `IORING_REGISTER_NAPI`.
fn register_napi(ring_fd: RawFd, config: &NapiConfig) -> io::Result<()> {
    const IORING_REGISTER_NAPI: libc::c_uint = 27;
    const IO_URING_NAPI_REGISTER_OP: u8 = 0;

    #[repr(C)]
    struct NapiArg {
        busy_poll_to: u32,
        prefer_busy_poll: u8,
        opcode: u8,
        pad: [u8; 2],
        op_param: u32,
        resv: u32,
    }

    let mut arg = NapiArg {
        busy_poll_to: config.busy_poll_to,
        prefer_busy_poll: config.prefer_busy_poll as u8,
        opcode: IO_URING_NAPI_REGISTER_OP,
        pad: [0; 2],
        op_param: 0,
        resv: 0,
    };
    let ret = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            ring_fd,
            IORING_REGISTER_NAPI,
            &mut arg as *mut _,
            1u32,
        )
    };
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Clone buffer registrations from one ring to another via
/// `IORING_REGISTER_CLONE_BUFFERS`. O(1) vs O(buffer_size).
///
/// When `nr=0`, clones the entire table. When `nr>0`, clones `nr` entries
/// starting at `src_off` into `dst_off`.
///
/// Falls back gracefully: returns `Err` if the kernel doesn't support it.
fn clone_buffers_range(
    src_ring_fd: RawFd,
    dst_ring_fd: RawFd,
    src_off: u32,
    dst_off: u32,
    nr: u32,
) -> io::Result<()> {
    const IORING_REGISTER_CLONE_BUFFERS: libc::c_uint = 30;

    #[repr(C)]
    struct CloneBuffersArg {
        src_fd: u32,
        flags: u32,
        src_off: u32,
        dst_off: u32,
        nr: u32,
        pad: [u32; 3],
    }

    let mut arg = CloneBuffersArg {
        src_fd: src_ring_fd as u32,
        flags: 0,
        src_off,
        dst_off,
        nr,
        pad: [0; 3],
    };
    let ret = unsafe {
        libc::syscall(
            libc::SYS_io_uring_register,
            dst_ring_fd,
            IORING_REGISTER_CLONE_BUFFERS,
            &mut arg as *mut _,
            0u32,
        )
    };
    if ret < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

/// Clone entire buffer table (nr=0). Used at startup for IOPOLL ring.
fn clone_buffers(src_ring_fd: RawFd, dst_ring_fd: RawFd) -> io::Result<()> {
    clone_buffers_range(src_ring_fd, dst_ring_fd, 0, 0, 0)
}

// ── Timespec conversion ────────────────────────────────────────────────────────

/// Convert a `std::time::Instant` to an absolute `CLOCK_MONOTONIC` timespec
/// in the format expected by io_uring's `IORING_OP_TIMEOUT`.
pub fn instant_to_timespec(deadline: std::time::Instant) -> types::Timespec {
    let now_instant = std::time::Instant::now();
    let mut raw_ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: CLOCK_MONOTONIC is always valid; clock_gettime writes into raw_ts.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut raw_ts) };
    debug_assert!(rc == 0, "clock_gettime(CLOCK_MONOTONIC) failed: {rc}");

    let remaining = deadline.saturating_duration_since(now_instant);
    let total_ns = (raw_ts.tv_sec as u64) * 1_000_000_000
        + (raw_ts.tv_nsec as u64)
        + remaining.as_nanos() as u64;

    types::Timespec::new()
        .sec(total_ns / 1_000_000_000)
        .nsec((total_ns % 1_000_000_000) as u32)
}
