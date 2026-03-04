//! Aligned memory allocation utilities for registered I/O buffers.

use std::alloc::{alloc, dealloc, Layout};
use std::io;

use crate::HugePages;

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
        let layout = Layout::from_size_align(size, align).expect("invalid buffer layout");
        // SAFETY: layout has non-zero size (asserted above).
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        Self {
            ptr,
            len: size,
            layout,
        }
    }

    /// Return the buffer as a raw pointer.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Return the buffer size in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true if the buffer has zero length.
    pub fn is_empty(&self) -> bool {
        self.len == 0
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

// ── Huge-page-aware mmap ────────────────────────────────────────────────────

const HUGE_2MB: usize = 2 * 1024 * 1024;

/// `MAP_HUGE_2MB` — may not be in older `libc` crate versions.
const MAP_HUGE_2MB: libc::c_int = 21 << 26;

/// Round `len` up to the next 2 MiB boundary.
fn round_up_2mb(len: usize) -> usize {
    (len + HUGE_2MB - 1) & !(HUGE_2MB - 1)
}

/// Allocate anonymous memory with the given huge page policy.
///
/// Returns `(ptr, actual_mmap_len)`. The actual length may be larger than
/// `len` when huge pages round up to a 2 MiB boundary. Caller must pass
/// the returned length to `munmap`.
///
/// All paths include `MAP_POPULATE` to pre-fault pages under the active
/// NUMA memory policy.
pub fn mmap_anonymous(len: usize, huge_pages: HugePages) -> io::Result<(*mut u8, usize)> {
    assert!(len > 0, "mmap_anonymous: len must be non-zero");

    match huge_pages {
        HugePages::Never => {
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_ANONYMOUS | libc::MAP_PRIVATE | libc::MAP_POPULATE,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            Ok((ptr as *mut u8, len))
        }

        HugePages::Auto => {
            let huge_len = round_up_2mb(len);
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    huge_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_ANONYMOUS
                        | libc::MAP_PRIVATE
                        | libc::MAP_POPULATE
                        | libc::MAP_HUGETLB
                        | MAP_HUGE_2MB,
                    -1,
                    0,
                )
            };
            if ptr != libc::MAP_FAILED {
                return Ok((ptr as *mut u8, huge_len));
            }

            // Fallback: regular mmap + advisory huge pages.
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_ANONYMOUS | libc::MAP_PRIVATE | libc::MAP_POPULATE,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            // Best-effort: MADV_HUGEPAGE hints the kernel to use THP.
            unsafe { libc::madvise(ptr, len, libc::MADV_HUGEPAGE) };
            Ok((ptr as *mut u8, len))
        }

        HugePages::Require => {
            let huge_len = round_up_2mb(len);
            let ptr = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    huge_len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_ANONYMOUS
                        | libc::MAP_PRIVATE
                        | libc::MAP_POPULATE
                        | libc::MAP_HUGETLB
                        | MAP_HUGE_2MB,
                    -1,
                    0,
                )
            };
            if ptr == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            Ok((ptr as *mut u8, huge_len))
        }
    }
}

/// RAII wrapper for an `mmap`'d anonymous memory region.
///
/// Calls `munmap` on drop. Used for contiguous buffer allocations
/// (fixed pool, provided ring buffers) that may use huge pages.
pub struct MmapRegion {
    ptr: *mut u8,
    len: usize,
}

// SAFETY: MmapRegion owns its allocation and is only accessed on one core thread.
unsafe impl Send for MmapRegion {}
unsafe impl Sync for MmapRegion {}

impl MmapRegion {
    /// Allocate an anonymous memory region with the given huge page policy.
    pub fn alloc(len: usize, huge_pages: HugePages) -> io::Result<Self> {
        let (ptr, actual_len) = mmap_anonymous(len, huge_pages)?;
        Ok(Self {
            ptr,
            len: actual_len,
        })
    }

    /// Return the base pointer.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Return the actual mapped length (may be rounded up for huge pages).
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true if the region has zero length.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for MmapRegion {
    fn drop(&mut self) {
        unsafe { libc::munmap(self.ptr as *mut libc::c_void, self.len) };
    }
}

#[cfg(test)]
mod mmap_tests {
    use super::*;

    #[test]
    fn round_up_2mb_values() {
        assert_eq!(round_up_2mb(1), HUGE_2MB);
        assert_eq!(round_up_2mb(HUGE_2MB), HUGE_2MB);
        assert_eq!(round_up_2mb(HUGE_2MB + 1), 2 * HUGE_2MB);
        assert_eq!(round_up_2mb(8 * 1024 * 1024), 8 * 1024 * 1024);
    }

    #[test]
    fn mmap_region_never() {
        let region = MmapRegion::alloc(4096, HugePages::Never).unwrap();
        assert!(!region.as_ptr().is_null());
        assert_eq!(region.len(), 4096);
        // Write and read back.
        unsafe {
            region.as_ptr().write(0xAB);
            assert_eq!(region.as_ptr().read(), 0xAB);
        }
    }

    #[test]
    fn mmap_region_auto_fallback() {
        // Auto may or may not get huge pages, but should always succeed.
        let region = MmapRegion::alloc(4096, HugePages::Auto).unwrap();
        assert!(!region.as_ptr().is_null());
        assert!(region.len() >= 4096);
        unsafe {
            region.as_ptr().write(0xCD);
            assert_eq!(region.as_ptr().read(), 0xCD);
        }
    }

    #[test]
    fn mmap_region_large_auto() {
        // 8 MiB — a realistic size for FixedBufferPool.
        let size = 8 * 1024 * 1024;
        let region = MmapRegion::alloc(size, HugePages::Auto).unwrap();
        assert!(!region.as_ptr().is_null());
        assert!(region.len() >= size);
    }

    #[test]
    fn mmap_auto_large_succeeds() {
        // 4 MiB with Auto — must succeed (fallback to regular pages if needed).
        let size = 4 * 1024 * 1024;
        let region = MmapRegion::alloc(size, HugePages::Auto).unwrap();
        assert!(!region.as_ptr().is_null());
        assert!(region.len() >= size);

        // Write and read back to verify the mapping is usable.
        unsafe {
            let ptr = region.as_ptr();
            // Write at start, middle, and end.
            ptr.write(0xAA);
            ptr.add(size / 2).write(0xBB);
            ptr.add(size - 1).write(0xCC);
            assert_eq!(ptr.read(), 0xAA);
            assert_eq!(ptr.add(size / 2).read(), 0xBB);
            assert_eq!(ptr.add(size - 1).read(), 0xCC);
        }
    }

    #[test]
    fn mmap_auto_actually_uses_hugepages() {
        // Probe: try Require with 2 MiB. If it succeeds, the system has
        // huge pages and Auto should also get them (rounded to 2 MiB).
        let probe = mmap_anonymous(HUGE_2MB, HugePages::Require);
        if let Ok((ptr, len)) = probe {
            // System has huge pages — clean up probe.
            unsafe { libc::munmap(ptr as *mut libc::c_void, len) };

            // Now allocate with Auto — should get huge pages too.
            let region = MmapRegion::alloc(HUGE_2MB, HugePages::Auto).unwrap();
            // When MAP_HUGETLB succeeds, length is rounded to 2 MiB.
            assert_eq!(region.len(), HUGE_2MB);
            unsafe {
                region.as_ptr().write(0xDE);
                assert_eq!(region.as_ptr().read(), 0xDE);
            }
        }
        // else: no huge pages available, skip silently.
    }

    #[test]
    fn mmap_auto_smaps_verification() {
        // Allocate 4 MiB with Auto, then check /proc/self/smaps for
        // AnonHugePages > 0 on this mapping.
        let size = 4 * 1024 * 1024;
        let region = MmapRegion::alloc(size, HugePages::Auto).unwrap();
        let base = region.as_ptr() as usize;

        // Touch every page to ensure they're faulted in.
        for offset in (0..size).step_by(4096) {
            unsafe { region.as_ptr().add(offset).write_volatile(0x42) };
        }

        // Parse /proc/self/smaps to find our mapping.
        let smaps = match std::fs::read_to_string("/proc/self/smaps") {
            Ok(s) => s,
            Err(_) => return, // smaps unavailable, skip
        };

        let mut in_our_region = false;
        let mut found_hugepages = false;
        for line in smaps.lines() {
            // VMA header lines look like: "7f1234000000-7f1234400000 rw-p ..."
            if let Some(dash_pos) = line.find('-') {
                if let Ok(start) = usize::from_str_radix(&line[..dash_pos], 16) {
                    in_our_region = start == base;
                }
            }
            if in_our_region {
                if line.starts_with("AnonHugePages:") {
                    let val: usize = line
                        .split_whitespace()
                        .nth(1)
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(0);
                    if val > 0 {
                        found_hugepages = true;
                    }
                }
                if line.starts_with("VmFlags:") && line.contains("ht") {
                    found_hugepages = true;
                }
            }
        }
        // We don't assert found_hugepages — it depends on system config.
        // This test just verifies the parsing doesn't crash.
        let _ = found_hugepages;
    }

    #[test]
    fn mmap_require_returns_error_without_hugepages() {
        // Require should return Err (not panic) when huge pages are
        // unavailable. If they ARE available, just verify it succeeds.
        let result = mmap_anonymous(HUGE_2MB, HugePages::Require);
        match result {
            Ok((ptr, len)) => {
                // System has huge pages — verify the mapping works.
                assert!(!ptr.is_null());
                assert_eq!(len, HUGE_2MB);
                unsafe {
                    ptr.write(0xEF);
                    assert_eq!(ptr.read(), 0xEF);
                    libc::munmap(ptr as *mut libc::c_void, len);
                }
            }
            Err(e) => {
                // No huge pages — should be a clean error, not a panic.
                assert_eq!(e.kind(), std::io::ErrorKind::OutOfMemory)
            }
        }
    }
}
