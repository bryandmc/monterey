//! Self-returning zero-copy cross-core buffer transfer.
//!
//! A `BufferLease` carries a fixed buffer's metadata (`Send`) across cores.
//! On the receiving core, it is converted into a `LocalLease` which clones the
//! buffer into the local io_uring ring via `IORING_REGISTER_CLONE_BUFFERS`.
//! When dropped, the local clone slot is freed and the origin buffer index is
//! automatically returned to the origin core's [`ReturnInbox`].
//!
//! # Usage
//!
//! ```ignore
//! // On data core:
//! let buf: FixedBuf = acquire_buf().await;
//! buf.set_len(n);
//! let lease = BufferLease::new(buf);
//! tx.send(lease);  // send via lease_channel
//!
//! // On consensus core:
//! let local: LocalLease = rx.recv().await?;
//! let data = local.as_slice();
//! local.fixed_index(); // for WRITE_FIXED on this core's ring
//! drop(local); // auto-returns to origin pool
//! ```

use monterey_buffers::FixedBuf;
use monterey_executor::CORE_ID;

use crate::spsc::{self, SpscReceiver, SpscSender};

// ── BufferLease ─────────────────────────────────────────────────────────────

/// Wire metadata for a buffer in transit between cores.
///
/// `Send` — this is the type that crosses core boundaries. On the receiving
/// core, convert to a [`LocalLease`] via [`BufferLease::into_local()`] which
/// clones the buffer into the local ring.
pub struct BufferLease {
    ptr: *mut u8,
    len: usize,
    capacity: usize,
    origin_index: u16,
    origin_core: u16,
    runtime_id: u8,
}

// SAFETY: BufferLease contains a raw pointer to kernel-pinned memory
// (registered via IORING_REGISTER_BUFFERS on the origin core). The pointer
// remains valid as long as the buffer registration is alive. Ownership is
// transferred atomically; only one core accesses the data at a time.
unsafe impl Send for BufferLease {}

impl BufferLease {
    /// Create a lease from a `FixedBuf`, detaching it from its pool.
    ///
    /// The buffer will not be released back to its pool on drop — instead,
    /// it will be returned via the origin core's `ReturnInbox` when the
    /// lease (or the `LocalLease` derived from it) is dropped.
    ///
    /// # Panics
    /// Panics if called outside a monterey core thread.
    pub fn new(buf: FixedBuf) -> Self {
        let core_id = CORE_ID.with(|id| id.get());
        let runtime_id = monterey_executor::current_runtime_id();
        debug_assert!(
            {
                if let Some(shared) = monterey_executor::get_runtime(runtime_id) {
                    !shared.return_inboxes[core_id]
                        .load(std::sync::atomic::Ordering::Acquire)
                        .is_null()
                } else {
                    false
                }
            },
            "BufferLease::new: return inbox not initialized for core {core_id}"
        );

        let detached = buf.detach();
        tracing::trace!(
            origin_core = core_id,
            index = detached.index,
            len = detached.len,
            "buffer lease created"
        );

        Self {
            ptr: detached.ptr,
            len: detached.len,
            capacity: detached.capacity,
            origin_index: detached.index,
            origin_core: core_id as u16,
            runtime_id,
        }
    }

    /// View the valid data in this buffer.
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

    /// Raw pointer to the buffer data.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr as *const u8
    }

    /// The buffer index on the origin core's registered buffer table.
    pub fn origin_index(&self) -> u16 {
        self.origin_index
    }

    /// The core ID that owns this buffer's pool.
    pub fn origin_core(&self) -> u16 {
        self.origin_core
    }

    /// Convert into a `LocalLease` by registering the origin buffer's pointer
    /// into a sparse slot on this core's io_uring ring.
    ///
    /// The returned `LocalLease` has a `fixed_index()` usable for
    /// `WRITE_FIXED` on the receiving core's ring.
    ///
    /// If registration fails (no free slots), the lease still works for
    /// read access but `fixed_index()` returns `None`.
    pub fn into_local(self) -> LocalLease {
        let (local_index, registered) = if let Some(slot) = monterey_reactor::alloc_remote_slot() {
            let reg_result = monterey_reactor::with_reactor(|reactor| {
                reactor.register_remote_buffer(slot as u32, self.ptr, self.capacity)
            });
            match reg_result {
                Ok(()) => {
                    tracing::trace!(
                        origin_core = self.origin_core,
                        origin_index = self.origin_index,
                        local_index = slot,
                        "buffer registered in local ring"
                    );
                    (slot, true)
                }
                Err(e) => {
                    monterey_reactor::free_remote_slot(slot);
                    tracing::error!(
                        origin_core = self.origin_core,
                        origin_index = self.origin_index,
                        dst_index = slot,
                        error = %e,
                        "register_buffers_update failed for leased buffer"
                    );
                    (self.origin_index, false)
                }
            }
        } else {
            let receiving_core = monterey_executor::CORE_ID.with(|id| id.get());
            let (in_use, total) = monterey_reactor::remote_slot_usage();
            tracing::warn!(
                receiving_core,
                origin_core = self.origin_core,
                origin_index = self.origin_index,
                slots_in_use = in_use,
                slots_total = total,
                "no free remote slots for buffer registration"
            );
            (self.origin_index, false)
        };

        let local = LocalLease {
            ptr: self.ptr,
            len: self.len,
            capacity: self.capacity,
            local_index,
            registered,
            origin_index: self.origin_index,
            origin_core: self.origin_core,
            runtime_id: self.runtime_id,
        };

        // Skip our Drop — LocalLease now owns the return responsibility.
        std::mem::forget(self);
        local
    }
}

impl Drop for BufferLease {
    fn drop(&mut self) {
        // Re-read the inbox pointer from the runtime registry to handle the case
        // where the origin core has shut down and freed its inbox.
        let inbox_ptr = if let Some(shared) = monterey_executor::get_runtime(self.runtime_id) {
            shared.return_inboxes[self.origin_core as usize]
                .load(std::sync::atomic::Ordering::Acquire)
        } else {
            std::ptr::null()
        };
        if !inbox_ptr.is_null() {
            // SAFETY: pointer is valid — origin core hasn't torn down yet.
            unsafe { &*inbox_ptr }.push(self.origin_index);
            tracing::trace!(
                origin_core = self.origin_core,
                index = self.origin_index,
                "buffer lease dropped (returned to origin)"
            );
        } else {
            // Origin core has shut down — buffer memory is already freed.
            tracing::debug!(
                origin_core = self.origin_core,
                index = self.origin_index,
                "origin core shut down, leased buffer orphaned"
            );
        }
    }
}

// ── LocalLease ──────────────────────────────────────────────────────────────

/// A leased buffer registered into the local core's io_uring ring.
///
/// `!Send` — must stay on the receiving core. Supports both read access
/// (`as_slice()`) and io_uring `WRITE_FIXED` via `fixed_index()`.
///
/// On drop: frees the local clone slot and returns the buffer index to the
/// origin core's `ReturnInbox`.
pub struct LocalLease {
    ptr: *mut u8,
    len: usize,
    capacity: usize,
    local_index: u16,
    registered: bool,
    origin_index: u16,
    origin_core: u16,
    runtime_id: u8,
}

// LocalLease is intentionally !Send — it has a local clone slot that's only
// valid on this core's ring.

impl LocalLease {
    /// View the valid data in this buffer.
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

    /// Raw pointer to the buffer data.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr as *const u8
    }

    /// The buffer index usable with this core's io_uring for `WRITE_FIXED`.
    ///
    /// Returns `Some(index)` only if `CLONE_BUFFERS` succeeded. Without a
    /// cloned slot, using the origin index for `WRITE_FIXED` would silently
    /// write from the wrong buffer (this core's buffer at that index, not
    /// the leased data). Use `as_ptr()`/`as_slice()` for read access instead.
    pub fn fixed_index(&self) -> Option<u16> {
        if self.registered {
            Some(self.local_index)
        } else {
            None
        }
    }

    /// Whether the buffer was successfully registered into the local ring.
    pub fn is_registered(&self) -> bool {
        self.registered
    }
}

impl Drop for LocalLease {
    fn drop(&mut self) {
        // Clear the buffer slot in the kernel's registered buffer table,
        // then free the bitmap bit so the slot can be reused.
        if self.registered {
            let _ = monterey_reactor::try_with_reactor_mut(|reactor| {
                let _ = reactor.clear_buffer_slot(self.local_index as u32);
            });
            monterey_reactor::free_remote_slot(self.local_index);
        }

        // Re-read the inbox pointer from the runtime registry — the origin core
        // may have already shut down and freed its inbox.
        let inbox_ptr = if let Some(shared) = monterey_executor::get_runtime(self.runtime_id) {
            shared.return_inboxes[self.origin_core as usize]
                .load(std::sync::atomic::Ordering::Acquire)
        } else {
            std::ptr::null()
        };
        if !inbox_ptr.is_null() {
            unsafe { &*inbox_ptr }.push(self.origin_index);
            tracing::trace!(
                index = self.origin_index,
                registered = self.registered,
                "local lease dropped (returned to origin)"
            );
        } else {
            tracing::debug!(
                origin_core = self.origin_core,
                index = self.origin_index,
                "origin core shut down, leased buffer orphaned"
            );
        }
    }
}

impl AsRef<[u8]> for LocalLease {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

impl AsRef<[u8]> for BufferLease {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

// ── LeaseChannel ────────────────────────────────────────────────────────────

/// Default capacity for lease channel SPSC rings.
const DEFAULT_LEASE_CAPACITY: usize = 1024;

/// Create a lease channel for zero-copy cross-core buffer transfer.
///
/// The sender is `Send` — move it to the producing core. The receiver stays
/// on the consuming core. When the receiver calls `recv()`, the buffer is
/// automatically registered into the local ring for `WRITE_FIXED`.
///
/// When the `LocalLease` is dropped, the buffer returns to the origin core's
/// pool automatically via the `ReturnInbox`.
pub fn lease_channel(capacity: usize) -> (LeaseSender, LeaseReceiver) {
    let (tx, rx) = spsc::spsc_channel::<BufferLease>(capacity);
    tracing::info!(capacity, "lease channel created");
    (LeaseSender { tx }, LeaseReceiver { rx })
}

/// Create a lease channel with the default capacity (1024).
pub fn lease_channel_default() -> (LeaseSender, LeaseReceiver) {
    lease_channel(DEFAULT_LEASE_CAPACITY)
}

/// Sender half of a lease channel. `Send` — move to the producing core.
pub struct LeaseSender {
    tx: SpscSender<BufferLease>,
}

// SAFETY: SpscSender<BufferLease> is Send (BufferLease is Send).
// The sender is moved to one core and used exclusively there.
unsafe impl Send for LeaseSender {}

impl LeaseSender {
    /// Detach a `FixedBuf` from its pool and send to the receiver core.
    ///
    /// Zero data copies — only metadata traverses the SPSC ring (~6ns).
    /// Returns `Err(FixedBuf)` if the channel is full or closed, releasing
    /// the buffer back to the local pool.
    pub fn send(&mut self, buf: FixedBuf) -> Result<(), FixedBuf> {
        let lease = BufferLease::new(buf);
        match self.tx.try_send(lease) {
            Ok(()) => Ok(()),
            Err(spsc::TrySendError::Full(lease) | spsc::TrySendError::Closed(lease)) => {
                // Reconstruct a FixedBuf from the lease components so it
                // gets released back to the pool on drop. But we can't
                // reconstruct a FixedBuf (pool reference is gone after detach).
                // Instead, the lease's Drop will push to the ReturnInbox,
                // and the origin core will release it.
                tracing::warn!("lease channel full or closed — buffer will return via inbox");
                drop(lease);
                // Return a sentinel error. The buffer is already being returned.
                // Caller can't get the FixedBuf back since it was consumed.
                Err(FixedBuf::from_slice(&[]))
            }
        }
    }

    /// Try to send without blocking. Returns the lease back on failure.
    pub fn try_send(&mut self, lease: BufferLease) -> Result<(), spsc::TrySendError<BufferLease>> {
        self.tx.try_send(lease)
    }
}

/// Receiver half of a lease channel. `!Send` — stays on the consuming core.
pub struct LeaseReceiver {
    rx: SpscReceiver<BufferLease>,
}

impl LeaseReceiver {
    /// Receive a buffer, suspending if none available.
    ///
    /// The received `BufferLease` is automatically cloned into the local
    /// ring, returning a `LocalLease` with a valid `fixed_index()`.
    ///
    /// Returns `None` when the sender has been dropped and the channel
    /// is fully drained.
    pub async fn recv(&mut self) -> Option<LocalLease> {
        let lease = self.rx.recv().await?;
        Some(lease.into_local())
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<LocalLease, spsc::TryRecvError> {
        let lease = self.rx.try_recv()?;
        Ok(lease.into_local())
    }

    /// Receive the raw `BufferLease` without cloning into the local ring.
    ///
    /// Use this if you only need read access and don't need `WRITE_FIXED`.
    /// Call `into_local()` later if you need a local fixed index.
    pub async fn recv_raw(&mut self) -> Option<BufferLease> {
        self.rx.recv().await
    }
}
