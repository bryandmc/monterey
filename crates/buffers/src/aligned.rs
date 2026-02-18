//! Aligned memory allocation utilities for registered I/O buffers.

use std::alloc::{alloc, dealloc, Layout};

/// A heap-allocated buffer with a guaranteed alignment.
///
/// Used by `FixedBufferPool` to allocate buffers that are suitable for
/// kernel registration and direct I/O (O_DIRECT requires page-aligned buffers).
pub struct AlignedBuffer {
    pub(crate) ptr: *mut u8,
    pub(crate) len: usize,
    layout: Layout,
}

// SAFETY: AlignedBuffer owns its allocation and it is never accessed
// concurrently (it's used only on one core thread).
unsafe impl Send for AlignedBuffer {}
unsafe impl Sync for AlignedBuffer {}

impl AlignedBuffer {
    /// Allocate an aligned buffer of `size` bytes with `align` alignment.
    ///
    /// # Panics
    /// Panics if the allocation fails or if alignment is not a power of two.
    pub fn alloc(size: usize, align: usize) -> Self {
        let layout = Layout::from_size_align(size, align)
            .expect("invalid buffer layout");
        // SAFETY: layout is non-zero (size > 0 enforced by caller).
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self { ptr, len: size, layout }
    }

    /// Return the buffer as a raw pointer.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Return the buffer size in bytes.
    pub fn len(&self) -> usize {
        self.len
    }
}

impl Drop for AlignedBuffer {
    fn drop(&mut self) {
        // SAFETY: ptr was allocated with this layout.
        unsafe { dealloc(self.ptr, self.layout) };
    }
}
