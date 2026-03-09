//! UMEM — shared memory region for AF_XDP frame data.
//!
//! The UMEM is a contiguous mmap'd region divided into fixed-size frames.
//! Frames are allocated from a LIFO free stack and returned after use.

use std::cell::Cell;
use std::io;

use monterey_buffers::aligned::mmap_anonymous;

use crate::config::UmemConfig;

/// A UMEM shared memory region for AF_XDP.
///
/// Manages a contiguous allocation of `frame_count * frame_size` bytes,
/// divided into fixed-size frames. Frames are allocated from a LIFO free
/// stack and returned via `release_frame()`.
pub struct Umem {
    ptr: *mut u8,
    mmap_len: usize,
    frame_size: u32,
    frame_headroom: u32,
    frame_count: u32,
    /// LIFO free stack of frame indices.
    free_stack: Vec<u32>,
    /// Cached count to avoid Vec::len() on hot path.
    free_count: Cell<u32>,
}

// SAFETY: Umem is only accessed on one core thread (!Send in practice,
// but needed for the initial setup which happens on the core thread).
unsafe impl Send for Umem {}

impl Umem {
    /// Allocate a new UMEM region.
    ///
    /// The memory is allocated under the active NUMA policy (call from
    /// the core thread's `init_fn` for NUMA-local allocation).
    pub fn new(config: &UmemConfig) -> io::Result<Self> {
        assert!(
            config.frame_size.is_power_of_two() && config.frame_size >= 2048,
            "frame_size must be power-of-2 and >= 2048"
        );
        assert!(config.frame_count > 0, "frame_count must be > 0");
        assert!(
            config.frame_headroom < config.frame_size,
            "frame_headroom must be < frame_size"
        );

        let total_size = config.frame_count as usize * config.frame_size as usize;
        let (ptr, mmap_len) = mmap_anonymous(total_size, config.huge_pages)?;

        // Pre-populate the free stack with all frame indices (0..frame_count).
        let mut free_stack = Vec::with_capacity(config.frame_count as usize);
        for i in (0..config.frame_count).rev() {
            free_stack.push(i);
        }

        Ok(Self {
            ptr,
            mmap_len,
            frame_size: config.frame_size,
            frame_headroom: config.frame_headroom,
            frame_count: config.frame_count,
            free_stack,
            free_count: Cell::new(config.frame_count),
        })
    }

    /// Allocate a frame from the free stack.
    ///
    /// Returns `None` if all frames are in use.
    #[inline]
    pub fn alloc_frame(&mut self) -> Option<u32> {
        let idx = self.free_stack.pop()?;
        self.free_count.set(self.free_count.get() - 1);
        Some(idx)
    }

    /// Return a frame to the free stack.
    #[inline]
    pub fn release_frame(&mut self, idx: u32) {
        debug_assert!(idx < self.frame_count, "frame index out of range");
        self.free_stack.push(idx);
        self.free_count.set(self.free_count.get() + 1);
    }

    /// Compute the byte address (offset from UMEM base) for a frame index.
    #[inline]
    pub fn frame_addr(&self, idx: u32) -> u64 {
        idx as u64 * self.frame_size as u64
    }

    /// Return a raw pointer to the data area of a frame (past headroom).
    #[inline]
    pub fn frame_data_ptr(&self, idx: u32) -> *mut u8 {
        unsafe {
            self.ptr
                .add(idx as usize * self.frame_size as usize + self.frame_headroom as usize)
        }
    }

    /// Return a raw pointer to the start of a frame (before headroom).
    #[inline]
    pub fn frame_ptr(&self, idx: u32) -> *mut u8 {
        unsafe { self.ptr.add(idx as usize * self.frame_size as usize) }
    }

    /// Base pointer of the UMEM region.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Total size of the UMEM region in bytes.
    pub fn len(&self) -> usize {
        self.frame_count as usize * self.frame_size as usize
    }

    /// Returns true if the UMEM region has zero size.
    pub fn is_empty(&self) -> bool {
        self.frame_count == 0
    }

    /// Frame size in bytes.
    pub fn frame_size(&self) -> u32 {
        self.frame_size
    }

    /// Frame headroom in bytes.
    pub fn frame_headroom(&self) -> u32 {
        self.frame_headroom
    }

    /// Total number of frames.
    pub fn frame_count(&self) -> u32 {
        self.frame_count
    }

    /// Number of currently free frames.
    pub fn free_count(&self) -> u32 {
        self.free_count.get()
    }
}

impl Drop for Umem {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.ptr as *mut libc::c_void, self.mmap_len);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use monterey_buffers::HugePages;

    fn default_config() -> UmemConfig {
        UmemConfig {
            frame_count: 16,
            frame_size: 4096,
            frame_headroom: 0,
            huge_pages: HugePages::Never,
        }
    }

    #[test]
    fn alloc_and_release() {
        let mut umem = Umem::new(&default_config()).unwrap();
        assert_eq!(umem.free_count(), 16);

        let idx = umem.alloc_frame().unwrap();
        assert_eq!(umem.free_count(), 15);

        umem.release_frame(idx);
        assert_eq!(umem.free_count(), 16);
    }

    #[test]
    fn exhaust_frames() {
        let mut umem = Umem::new(&default_config()).unwrap();
        let mut frames = Vec::new();
        for _ in 0..16 {
            frames.push(umem.alloc_frame().unwrap());
        }
        assert!(umem.alloc_frame().is_none());
        assert_eq!(umem.free_count(), 0);

        for idx in frames {
            umem.release_frame(idx);
        }
        assert_eq!(umem.free_count(), 16);
    }

    #[test]
    fn frame_addr_calculation() {
        let umem = Umem::new(&default_config()).unwrap();
        assert_eq!(umem.frame_addr(0), 0);
        assert_eq!(umem.frame_addr(1), 4096);
        assert_eq!(umem.frame_addr(15), 15 * 4096);
    }

    #[test]
    fn frame_ptr_with_headroom() {
        let config = UmemConfig {
            frame_count: 4,
            frame_size: 4096,
            frame_headroom: 256,
            huge_pages: HugePages::Never,
        };
        let umem = Umem::new(&config).unwrap();
        let base = umem.as_ptr() as usize;
        let data_ptr = umem.frame_data_ptr(2) as usize;
        assert_eq!(data_ptr - base, 2 * 4096 + 256);
    }

    #[test]
    fn write_read_frame() {
        let mut umem = Umem::new(&default_config()).unwrap();
        let idx = umem.alloc_frame().unwrap();
        let ptr = umem.frame_data_ptr(idx);
        unsafe {
            ptr.write(0xAB);
            assert_eq!(ptr.read(), 0xAB);
        }
        umem.release_frame(idx);
    }

    #[test]
    #[should_panic(expected = "frame_size must be power-of-2")]
    fn invalid_frame_size() {
        let config = UmemConfig {
            frame_count: 4,
            frame_size: 3000,
            frame_headroom: 0,
            huge_pages: HugePages::Never,
        };
        let _ = Umem::new(&config);
    }
}
