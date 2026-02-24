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
        assert!(size > 0, "AlignedBuffer::alloc: size must be non-zero");
        let layout = Layout::from_size_align(size, align)
            .expect("invalid buffer layout");
        // SAFETY: layout has non-zero size (asserted above).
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aligned_alloc_basic() {
        let buf = AlignedBuffer::alloc(4096, 4096);
        assert!(!buf.as_ptr().is_null());
        assert_eq!(buf.len(), 4096);
    }

    #[test]
    fn aligned_alloc_alignment() {
        for align in [512, 1024, 4096] {
            let buf = AlignedBuffer::alloc(8192, align);
            assert_eq!(buf.as_ptr() as usize % align, 0);
        }
    }

    #[test]
    fn aligned_alloc_write_read() {
        let buf = AlignedBuffer::alloc(256, 64);
        let slice = unsafe { std::slice::from_raw_parts_mut(buf.ptr, buf.len) };
        for (i, byte) in slice.iter_mut().enumerate() {
            *byte = (i & 0xFF) as u8;
        }
        let slice = unsafe { std::slice::from_raw_parts(buf.ptr, buf.len) };
        for (i, &byte) in slice.iter().enumerate() {
            assert_eq!(byte, (i & 0xFF) as u8);
        }
    }
}
