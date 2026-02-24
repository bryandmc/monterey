//! Type-erased envelope for cross-core typed messages.
//!
//! Messages are heap-allocated on the sender, transmitted as a raw pointer via
//! `IORING_OP_MSG_RING`, and reconstructed on the receiver. The handler closure
//! installed by `on_typed_message::<T>()` knows the concrete type and performs
//! the reconstruction — no `TypeId` or `Any` needed.

/// Type-erased envelope for a cross-core typed message.
///
/// Created by [`make_envelope`] on the sender core and transmitted as a raw
/// pointer via MSG_RING. The receiver either passes it to the registered
/// handler (which knows `T` and calls [`into_inner`](TypedEnvelope::into_inner))
/// or calls [`drop_data`](TypedEnvelope::drop_data) to free the memory.
pub struct TypedEnvelope {
    /// Drops the concrete `T` without invoking any handler.
    /// Used when no handler is registered to prevent memory leaks.
    drop_fn: unsafe fn(*mut u8),
    /// The heap-allocated message data (`Box::into_raw(Box::new(value)) as *mut u8`).
    pub(crate) data: *mut u8,
}

// SAFETY: The envelope is created on one thread and consumed on another.
// The contained `T` was required to be `Send + 'static` at construction time.
unsafe impl Send for TypedEnvelope {}

impl TypedEnvelope {
    /// Reconstruct the concrete `T` from the envelope, consuming it.
    ///
    /// # Safety
    ///
    /// `T` must be the same type that was passed to [`make_envelope`].
    /// Must only be called once per envelope.
    pub unsafe fn into_inner<T>(self) -> T {
        *Box::from_raw(self.data as *mut T)
    }

    /// Drop the contained message without dispatching.
    ///
    /// Called when no handler is registered to prevent memory leaks.
    ///
    /// # Safety
    ///
    /// Must only be called once per envelope.
    pub unsafe fn drop_data(self) {
        (self.drop_fn)(self.data);
    }
}

/// Monomorphized drop function for type `T`.
unsafe fn drop_fn<T>(data: *mut u8) {
    drop(Box::from_raw(data as *mut T));
}

/// Create a [`TypedEnvelope`] from a concrete message value.
///
/// The value is heap-allocated. The envelope captures a monomorphized drop
/// function for cleanup if no handler is registered on the receiver.
pub fn make_envelope<T: Send + 'static>(value: T) -> TypedEnvelope {
    let data = Box::into_raw(Box::new(value)) as *mut u8;
    TypedEnvelope {
        drop_fn: drop_fn::<T>,
        data,
    }
}
