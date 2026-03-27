//! Zero-copy cross-core buffer transfer using SPSC ring buffers and
//! `IORING_REGISTER_CLONE_BUFFERS`.
//!
//! Built on top of [`spsc_channel`](crate::spsc) for ~6ns messaging overhead
//! instead of ~850ns with MSG_RING.
//!
//! Transfer flow:
//! 1. Core A detaches the buffer from its pool (`FixedBuf::detach()`)
//! 2. Sends metadata via the forward SPSC ring to core B (~6ns)
//! 3. Core B clones the buffer entry into its local ring (`clone_buffer_slot`)
//! 4. Core B gets a `RemoteBuf` with `as_slice()` and optional WRITE_FIXED support
//! 5. On drop, `RemoteBuf` sends return info via the return SPSC ring back to core A
//! 6. Core A releases the buffer back to its origin pool

use std::cell::RefCell;
use std::rc::Rc;

use monterey_buffers::{BufferPool, FixedBuf, PoolId};
use monterey_reactor::RING_FD_TABLE;

use crate::spsc::{self, SpscReceiver, SpscSender};

// ── SlotBitmap ───────────────────────────────────────────────────────────────

#[deprecated(since = "0.2.0", note = "use `lease_channel` instead — slot management is automatic")]
/// Const-generic bitmap tracking free/used remote buffer slots.
///
/// `N` u64s = `N * 64` slots. Default: `SlotBitmap<16>` = 1024 slots.
/// Bit = 1 means free, 0 means occupied.
pub struct SlotBitmap<const N: usize> {
    bits: [u64; N],
    base_index: u16,
}

impl<const N: usize> SlotBitmap<N> {
    /// Total number of slots this bitmap can track.
    pub const CAPACITY: usize = N * 64;

    /// Create a new bitmap with all slots free.
    pub fn new(base_index: u16) -> Self {
        Self {
            bits: [u64::MAX; N],
            base_index,
        }
    }

    /// Allocate a free slot. Returns `None` if all slots are occupied.
    pub fn alloc(&mut self) -> Option<u16> {
        for (word_idx, word) in self.bits.iter_mut().enumerate() {
            if *word != 0 {
                let bit = word.trailing_zeros() as usize;
                *word &= !(1u64 << bit);
                return Some(self.base_index + (word_idx * 64 + bit) as u16);
            }
        }
        None
    }

    /// Release a slot back to the free set.
    pub fn free(&mut self, index: u16) {
        let local = (index - self.base_index) as usize;
        let word_idx = local / 64;
        let bit = local % 64;
        debug_assert!(word_idx < N, "slot index out of bitmap range");
        self.bits[word_idx] |= 1u64 << bit;
    }

    /// Number of currently free slots.
    pub fn available(&self) -> usize {
        self.bits.iter().map(|w| w.count_ones() as usize).sum()
    }
}

// ── Wire types for the SPSC rings ────────────────────────────────────────────

/// Metadata sent through the forward SPSC ring (sender → receiver).
struct BufferMeta {
    ptr: *mut u8,
    len: usize,
    capacity: usize,
    origin_index: u16,
    origin_core: usize,
    origin_pool_id: u8,
}

// SAFETY: BufferMeta contains a raw pointer to kernel-pinned memory.
// The pointer is valid for the lifetime of the buffer registration on
// the origin core's ring. Ownership is transferred atomically via the
// SPSC ring.
unsafe impl Send for BufferMeta {}

/// Metadata sent through the return SPSC ring (receiver → sender).
#[derive(Clone, Copy)]
struct ReturnMeta {
    pool_id: u8,
    index: u16,
}

// SAFETY: ReturnMeta is plain data (pool_id + index). No pointers.
unsafe impl Send for ReturnMeta {}

// ── RemoteBuf ────────────────────────────────────────────────────────────────

#[deprecated(since = "0.2.0", note = "use `LocalLease` instead")]
/// A buffer received from another core. Supports read access via `as_slice()`.
/// If `IORING_REGISTER_CLONE_BUFFERS` succeeded, also supports io_uring
/// WRITE_FIXED via `fixed_index()`.
///
/// When dropped, the buffer is automatically returned to the origin core's pool
/// via the return SPSC ring.
///
/// `!Send` — must not be forwarded to a third core.
pub struct RemoteBuf {
    ptr: *const u8,
    len: usize,
    capacity: usize,
    local_index: u16,
    cloned: bool,
    origin_pool_id: u8,
    origin_index: u16,
    /// Shared handle to the return ring sender on this core.
    return_tx: Rc<RefCell<SpscSender<ReturnMeta>>>,
}

impl RemoteBuf {
    /// View the valid data.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// Number of valid data bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if the buffer contains no valid data.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Total buffer capacity.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The buffer index usable with this core's io_uring for WRITE_FIXED.
    pub fn fixed_index(&self) -> u16 {
        self.local_index
    }

    /// Raw pointer to the buffer data.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }
}

impl Drop for RemoteBuf {
    fn drop(&mut self) {
        // Release cloned slot back to bitmap.
        if self.cloned {
            monterey_reactor::free_remote_slot(self.local_index);
        }

        // Send return metadata through the SPSC ring.
        let meta = ReturnMeta {
            pool_id: self.origin_pool_id,
            index: self.origin_index,
        };
        let _ = self.return_tx.borrow_mut().try_send(meta);
    }
}

impl AsRef<[u8]> for RemoteBuf {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

// ── Channel API ──────────────────────────────────────────────────────────────

/// Default capacity for the forward and return SPSC rings.
const DEFAULT_RING_CAPACITY: usize = 1024;

#[deprecated(since = "0.2.0", note = "use `lease_channel` instead")]
/// Create a buffer channel for zero-copy cross-core buffer transfer.
///
/// Creates two SPSC rings internally:
/// - **Forward ring**: sends `BufferMeta` from sender core → receiver core
/// - **Return ring**: sends `ReturnMeta` from receiver core → sender core
///
/// The sender must be moved to another core via `spawn_on`. The receiver
/// stays on the current core. The sender must call `start_return_drainer()`
/// after moving to its core to start draining returned buffers.
pub fn buffer_channel() -> (BufferSender, BufferReceiver) {
    let (fwd_tx, fwd_rx) = spsc::spsc_channel::<BufferMeta>(DEFAULT_RING_CAPACITY);
    let (ret_tx, ret_rx) = spsc::spsc_channel::<ReturnMeta>(DEFAULT_RING_CAPACITY);

    let return_tx = Rc::new(RefCell::new(ret_tx));

    let sender = BufferSender {
        fwd_tx,
        ret_rx,
    };

    let receiver = BufferReceiver {
        fwd_rx,
        return_tx,
    };

    (sender, receiver)
}

#[deprecated(since = "0.2.0", note = "use `LeaseSender` instead")]
/// Sender half of a buffer channel. `Send` — move to the producer core.
pub struct BufferSender {
    fwd_tx: SpscSender<BufferMeta>,
    /// Receiver for the return ring — drains returned buffer metadata
    /// and releases buffers back to the local pool.
    ret_rx: SpscReceiver<ReturnMeta>,
}

// SAFETY: SpscSender is Send. SpscReceiver is !Send, but we're wrapping it
// in a struct that will be moved to a single core and used only there.
// The SpscReceiver's !Send is inherited from PhantomData<*const ()>.
// We guarantee single-threaded use on the sender core.
unsafe impl Send for BufferSender {}

impl BufferSender {
    /// Detach a `FixedBuf` from its local pool and send to the receiver core.
    ///
    /// The buffer is consumed. Zero data copies — only metadata traverses
    /// the SPSC ring (~6ns). When the receiver drops the `RemoteBuf`, the
    /// buffer is returned to this core's pool via the return ring.
    pub fn send(&mut self, buf: FixedBuf, pool_id: PoolId) {
        let core_id = monterey_executor::CORE_ID.with(|id| id.get());
        let detached = buf.detach();

        let meta = BufferMeta {
            ptr: detached.ptr,
            len: detached.len,
            capacity: detached.capacity,
            origin_index: detached.index,
            origin_core: core_id,
            origin_pool_id: pool_id.0,
        };

        if let Err(spsc::TrySendError::Full(_) | spsc::TrySendError::Closed(_)) =
            self.fwd_tx.try_send(meta)
        {
            // Ring full or receiver dropped — release buffer back to local pool.
            let pool = monterey_reactor::waiting_pool(pool_id);
            pool.borrow_mut().release(detached.index);
        }
    }

    /// Drain any returned buffers and release them back to the local pool.
    ///
    /// Call this periodically (e.g., in your event loop or after sends) to
    /// reclaim buffers that the receiver has finished with.
    pub fn drain_returns(&mut self) {
        while let Ok(ret) = self.ret_rx.try_recv() {
            let pool = monterey_reactor::waiting_pool(PoolId(ret.pool_id));
            pool.borrow_mut().release(ret.index);
        }
    }
}

#[deprecated(since = "0.2.0", note = "use `LeaseReceiver` instead")]
/// Receiver half of a buffer channel. `!Send` — stays on one core.
pub struct BufferReceiver {
    fwd_rx: SpscReceiver<BufferMeta>,
    return_tx: Rc<RefCell<SpscSender<ReturnMeta>>>,
}

impl BufferReceiver {
    /// Receive a buffer, suspending if none available.
    ///
    /// Returns `None` when the sender has been dropped and the forward ring
    /// is fully drained.
    pub async fn recv(&mut self) -> Option<RemoteBuf> {
        let meta = self.fwd_rx.recv().await?;
        Some(self.make_remote_buf(meta))
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<RemoteBuf, spsc::TryRecvError> {
        let meta = self.fwd_rx.try_recv()?;
        Ok(self.make_remote_buf(meta))
    }

    fn make_remote_buf(&self, meta: BufferMeta) -> RemoteBuf {
        // Try to clone the buffer slot from the origin ring.
        let (local_index, cloned) = if let Some(slot) = monterey_reactor::alloc_remote_slot() {
            let clone_result = monterey_reactor::with_reactor(|reactor| {
                RING_FD_TABLE.with(|t| {
                    let table_guard = t.borrow();
                    let table = table_guard.as_ref().expect("buffer_channel: ring fd table");
                    let src_ring_fd = table.get(meta.origin_core);
                    reactor.clone_buffer_slot(
                        src_ring_fd,
                        meta.origin_index as u32,
                        slot as u32,
                    )
                })
            });
            if clone_result.is_ok() {
                (slot, true)
            } else {
                monterey_reactor::free_remote_slot(slot);
                (meta.origin_index, false)
            }
        } else {
            (meta.origin_index, false)
        };

        RemoteBuf {
            ptr: meta.ptr,
            len: meta.len,
            capacity: meta.capacity,
            local_index,
            cloned,
            origin_pool_id: meta.origin_pool_id,
            origin_index: meta.origin_index,
            return_tx: self.return_tx.clone(),
        }
    }
}
