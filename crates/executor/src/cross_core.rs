//! Wire-format types for cross-core channel dispatch.
//!
//! These types are used by `handle_msg_ring_cqe` to dispatch channel messages
//! without requiring a registry or handlers. The envelope carries monomorphized
//! function pointers for direct, type-safe dispatch.

/// Wire format for a cross-core channel message.
///
/// Heap-allocated on the sender core, reconstructed on the receiver core.
pub struct ChannelEnvelope {
    /// Raw pointer to the receiver's Inbox<T>.
    pub inbox: *const (),
    /// Heap-allocated Box<T> as raw pointer.
    pub data: *mut u8,
    /// Monomorphized push: casts inbox, reconstructs Box<T>, pushes to VecDeque.
    pub push_fn: unsafe fn(*const (), *mut u8),
    /// Monomorphized drop: frees the data if inbox is dead.
    pub drop_fn: unsafe fn(*mut u8),
}

// SAFETY: ChannelEnvelope is only reconstructed on the target core.
unsafe impl Send for ChannelEnvelope {}

/// Wire format for a channel close notification.
pub struct CloseEnvelope {
    /// Raw pointer to the receiver's Inbox<T>.
    pub inbox: *const (),
    /// Monomorphized close: sets closed=true, wakes receiver.
    pub close_fn: unsafe fn(*const ()),
    /// Raw Rc pointer to drop (decrements refcount on receiver's core).
    pub rc_ptr: *const (),
    /// Monomorphized Rc drop.
    pub rc_drop_fn: unsafe fn(*const ()),
}

// SAFETY: CloseEnvelope is only reconstructed on the target core.
unsafe impl Send for CloseEnvelope {}

/// Wire format for a cross-core buffer transfer.
///
/// The `push_fn` handles cloning the buffer slot and pushing a RemoteBuf
/// into the inbox. All type-specific logic is in the monomorphized function.
pub struct BufferTransferEnvelope {
    /// Raw pointer to the receiver's BufferInbox.
    pub inbox: *const (),
    /// Monomorphized push: clones buffer slot, creates RemoteBuf, pushes.
    /// Takes ownership of the envelope data fields.
    pub push_fn: unsafe fn(*const (), BufferTransferEnvelope),
    /// Raw buffer pointer.
    pub ptr: *mut u8,
    pub len: usize,
    pub capacity: usize,
    pub origin_index: u16,
    pub origin_core: usize,
    pub origin_pool_id: u8,
}

unsafe impl Send for BufferTransferEnvelope {}

/// Wire format for a buffer channel close notification.
pub struct BufferCloseEnvelope {
    pub inbox: *const (),
    pub close_fn: unsafe fn(*const ()),
    pub rc_ptr: *const (),
    pub rc_drop_fn: unsafe fn(*const ()),
}

unsafe impl Send for BufferCloseEnvelope {}
