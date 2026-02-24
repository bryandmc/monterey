//! Provided buffer ring (`IORING_REGISTER_PBUF_RING`).
//!
//! Used for network recv and any I/O where the kernel selects the buffer
//! at completion time (multishot recv, variable-length reads).

use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering};

use io_uring::types::BufRingEntry;

/// Configuration for a provided buffer ring.
#[derive(Clone, Debug)]
pub struct ProvidedRingConfig {
    /// Ring size (must be a power of 2). Default: 256.
    pub entries: u16,
    /// Size per buffer in bytes. Default: 4096.
    pub buf_size: usize,
    /// Buffer group identifier used in SQEs. Default: 0.
    pub group_id: u16,
}

impl Default for ProvidedRingConfig {
    fn default() -> Self {
        Self {
            entries: 256,
            buf_size: 4096,
            group_id: 0,
        }
    }
}

/// A registered provided buffer ring.
///
/// The kernel selects a buffer from this ring at I/O completion time,
/// eliminating the need to pre-assign buffers before submitting SQEs.
/// Primarily used for multishot recv operations.
pub struct ProvidedBufRing {
    config: ProvidedRingConfig,
    /// mmap'd ring entries (array of `BufRingEntry`).
    ring_ptr: *mut BufRingEntry,
    ring_mmap_len: usize,
    /// mmap'd contiguous buffer data.
    buf_base: *mut u8,
    buf_mmap_len: usize,
    /// Pointer to the ring tail (located at `&ring_ptr[0].resv`).
    /// The kernel reads this atomically.
    tail: *const AtomicU16,
    _marker: PhantomData<*mut ()>, // !Send
}

impl ProvidedBufRing {
    /// Allocate ring and buffer memory for a provided buffer ring.
    ///
    /// This does NOT register with the kernel — call `Reactor::register_buf_ring()`
    /// after construction, then `fill_initial()`.
    pub fn new(config: ProvidedRingConfig) -> std::io::Result<Self> {
        let entries = config.entries as usize;
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize };

        // Ring entries: entries * size_of::<BufRingEntry>(), page-aligned.
        let ring_size = entries * std::mem::size_of::<BufRingEntry>();
        let ring_mmap_len = (ring_size + page_size - 1) & !(page_size - 1);

        let ring_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                ring_mmap_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_ANONYMOUS | libc::MAP_PRIVATE | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if ring_ptr == libc::MAP_FAILED {
            return Err(std::io::Error::last_os_error());
        }
        let ring_ptr = ring_ptr as *mut BufRingEntry;

        // Buffer data: entries * buf_size, page-aligned.
        let buf_mmap_len_raw = entries * config.buf_size;
        let buf_mmap_len = (buf_mmap_len_raw + page_size - 1) & !(page_size - 1);

        let buf_base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                buf_mmap_len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_ANONYMOUS | libc::MAP_PRIVATE | libc::MAP_POPULATE,
                -1,
                0,
            )
        };
        if buf_base == libc::MAP_FAILED {
            unsafe { libc::munmap(ring_ptr as *mut libc::c_void, ring_mmap_len); }
            return Err(std::io::Error::last_os_error());
        }
        let buf_base = buf_base as *mut u8;

        // The tail is stored in the `resv` field of ring_ptr[0].
        // SAFETY: ring_ptr is valid, properly aligned, and we own the memory.
        let tail = unsafe { BufRingEntry::tail(ring_ptr) } as *const AtomicU16;

        Ok(Self {
            config,
            ring_ptr,
            ring_mmap_len,
            buf_base,
            buf_mmap_len,
            tail,
            _marker: PhantomData,
        })
    }

    /// Populate all ring entries and advance the tail to make them available.
    ///
    /// Must be called after kernel registration (`register_buf_ring`).
    pub fn fill_initial(&self) {
        let entries = self.config.entries as usize;
        for i in 0..entries {
            let entry = unsafe { &mut *self.ring_ptr.add(i) };
            entry.set_addr(self.buf_base as u64 + (i * self.config.buf_size) as u64);
            entry.set_len(self.config.buf_size as u32);
            entry.set_bid(i as u16);
        }
        // Make all entries visible to the kernel.
        let tail = unsafe { &*self.tail };
        tail.store(entries as u16, Ordering::Release);
    }

    /// The base address of the ring for kernel registration.
    pub fn ring_addr(&self) -> u64 {
        self.ring_ptr as u64
    }

    /// The number of entries in the ring.
    pub fn entries(&self) -> u16 {
        self.config.entries
    }

    /// The group ID for use in SQEs.
    pub fn group_id(&self) -> u16 {
        self.config.group_id
    }

    /// The configured buffer size.
    pub fn buf_size(&self) -> usize {
        self.config.buf_size
    }

    /// Get the pointer to a specific buffer by its buffer ID.
    pub fn buf_ptr(&self, buf_id: u16) -> *const u8 {
        debug_assert!(
            buf_id < self.config.entries,
            "buf_id {buf_id} out of range (entries: {})",
            self.config.entries,
        );
        // SAFETY: buf_id is validated by the debug_assert above; in release
        // builds the kernel guarantees buf_id < entries for provided-buffer CQEs.
        unsafe { self.buf_base.add(buf_id as usize * self.config.buf_size) }
    }

    /// Return a buffer to the ring for reuse by the kernel.
    pub fn recycle(&self, buf_id: u16) {
        let entries = self.config.entries as u16;
        let tail = unsafe { &*self.tail };

        // Load current tail.
        let cur_tail = tail.load(Ordering::Acquire);
        let ring_idx = (cur_tail % entries) as usize;

        // Write the entry at tail % entries.
        let entry = unsafe { &mut *self.ring_ptr.add(ring_idx) };
        entry.set_addr(self.buf_base as u64 + (buf_id as usize * self.config.buf_size) as u64);
        entry.set_len(self.config.buf_size as u32);
        entry.set_bid(buf_id);

        // Advance tail.
        tail.store(cur_tail.wrapping_add(1), Ordering::Release);
    }
}

impl Drop for ProvidedBufRing {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.buf_base as *mut libc::c_void, self.buf_mmap_len);
            libc::munmap(self.ring_ptr as *mut libc::c_void, self.ring_mmap_len);
        }
    }
}

/// A reference to data received from a provided buffer ring.
///
/// The buffer is automatically returned to the ring when dropped.
pub struct ProvidedBufRef {
    ring: Rc<ProvidedBufRing>,
    ptr: *const u8,
    len: usize,
    buf_id: u16,
}

impl ProvidedBufRef {
    /// Create a buffer reference from a CQE completion.
    ///
    /// Looks up the real buffer pointer from the ring using `buf_id`.
    pub fn from_cqe(ring: Rc<ProvidedBufRing>, len: usize, buf_id: u16) -> Self {
        let ptr = ring.buf_ptr(buf_id);
        Self { ring, ptr, len, buf_id }
    }

    /// View the received data.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: pointer and length come from the kernel's completion,
        // and the buffer memory is valid for the lifetime of the ring.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn buf_id(&self) -> u16 {
        self.buf_id
    }
}

impl Drop for ProvidedBufRef {
    fn drop(&mut self) {
        self.ring.recycle(self.buf_id);
    }
}

impl AsRef<[u8]> for ProvidedBufRef {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provided_ring_config_default() {
        let config = ProvidedRingConfig::default();
        assert_eq!(config.entries, 256);
        assert_eq!(config.buf_size, 4096);
        assert_eq!(config.group_id, 0);
    }

    #[test]
    fn provided_buf_ring_new_and_fill() {
        let config = ProvidedRingConfig {
            entries: 16,
            buf_size: 4096,
            group_id: 3,
        };
        let ring = ProvidedBufRing::new(config).unwrap();
        assert_eq!(ring.group_id(), 3);
        assert_eq!(ring.buf_size(), 4096);
        assert_eq!(ring.entries(), 16);

        ring.fill_initial();

        // Verify buffer pointers are at expected offsets.
        for i in 0..16u16 {
            let ptr = ring.buf_ptr(i);
            let expected = unsafe { ring.buf_base.add(i as usize * 4096) };
            assert_eq!(ptr, expected as *const u8);
        }
    }

    #[test]
    fn provided_buf_ref_from_cqe_and_drop_recycles() {
        let config = ProvidedRingConfig {
            entries: 4,
            buf_size: 128,
            group_id: 0,
        };
        let ring = Rc::new(ProvidedBufRing::new(config).unwrap());
        ring.fill_initial();

        // Read current tail before creating a ref.
        let tail = unsafe { &*(ring.tail) };
        let tail_before = tail.load(Ordering::Acquire);

        {
            let bref = ProvidedBufRef::from_cqe(ring.clone(), 64, 2);
            assert_eq!(bref.len(), 64);
            assert_eq!(bref.buf_id(), 2);
            assert!(!bref.is_empty());
            // Drop will recycle.
        }

        let tail_after = tail.load(Ordering::Acquire);
        assert_eq!(tail_after, tail_before.wrapping_add(1));
    }
}
