//! Provided buffer ring (`IORING_REGISTER_PBUF_RING`).
//!
//! Used for network recv and any I/O where the kernel selects the buffer
//! at completion time (multishot recv, variable-length reads).

use std::cell::Cell;
use std::marker::PhantomData;
use std::mem::ManuallyDrop;
use std::rc::Rc;
use std::sync::atomic::{AtomicU16, Ordering};

use io_uring::types::BufRingEntry;

use crate::aligned::mmap_anonymous;
use crate::HugePages;

/// A registered provided buffer ring.
///
/// The kernel selects a buffer from this ring at I/O completion time,
/// eliminating the need to pre-assign buffers before submitting SQEs.
/// Primarily used for multishot recv operations.
pub struct ProvidedBufRing {
    entries: u16,
    buf_size: usize,
    group_id: u16,
    /// mmap'd ring entries (array of `BufRingEntry`).
    ring_ptr: *mut BufRingEntry,
    ring_mmap_len: usize,
    /// mmap'd contiguous buffer data.
    buf_base: *mut u8,
    buf_mmap_len: usize,
    /// Pointer to the ring tail (located at `&ring_ptr[0].resv`).
    /// The kernel reads this atomically.
    tail: *const AtomicU16,
    /// Per-buffer consumed offset for incremental mode (`IOU_PBUF_RING_INC`).
    ///
    /// When the kernel reuses a buffer incrementally, successive receives
    /// write at advancing offsets within the same buffer. This array tracks
    /// the cumulative consumed bytes per buffer so `from_cqe_inc()` can
    /// compute the correct data pointer. Reset to 0 on `recycle()`.
    inc_offsets: Vec<Cell<usize>>,
    _marker: PhantomData<*mut ()>, // !Send
}

impl ProvidedBufRing {
    /// Allocate ring and buffer memory for a provided buffer ring.
    ///
    /// This does NOT register with the kernel — call `Reactor::register_buf_ring()`
    /// after construction, then `fill_initial()`.
    pub fn new(
        entries: u16,
        buf_size: usize,
        group_id: u16,
        huge_pages: HugePages,
    ) -> std::io::Result<Self> {
        let entry_count = entries as usize;
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) as usize };

        // Ring entries: entries * size_of::<BufRingEntry>(), page-aligned.
        // Too small (~8 KiB) for huge pages — always use regular mmap.
        let ring_size = entry_count * std::mem::size_of::<BufRingEntry>();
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

        // Buffer data: entries * buf_size. Uses huge-page-aware allocator.
        let buf_mmap_len_raw = entry_count * buf_size;
        let buf_mmap_len_min = (buf_mmap_len_raw + page_size - 1) & !(page_size - 1);

        let (buf_base, buf_mmap_len) = match mmap_anonymous(buf_mmap_len_min, huge_pages) {
            Ok(result) => result,
            Err(e) => {
                unsafe {
                    libc::munmap(ring_ptr as *mut libc::c_void, ring_mmap_len);
                }
                return Err(e);
            }
        };
        // The tail is stored in the `resv` field of ring_ptr[0].
        // SAFETY: ring_ptr is valid, properly aligned, and we own the memory.
        let tail = unsafe { BufRingEntry::tail(ring_ptr) } as *const AtomicU16;

        let inc_offsets = (0..entry_count).map(|_| Cell::new(0)).collect();

        Ok(Self {
            entries,
            buf_size,
            group_id,
            ring_ptr,
            ring_mmap_len,
            buf_base,
            buf_mmap_len,
            tail,
            inc_offsets,
            _marker: PhantomData,
        })
    }

    /// Populate all ring entries and advance the tail to make them available.
    ///
    /// Must be called after kernel registration (`register_buf_ring`).
    pub fn fill_initial(&self) {
        let count = self.entries as usize;
        for i in 0..count {
            let entry = unsafe { &mut *self.ring_ptr.add(i) };
            entry.set_addr(self.buf_base as u64 + (i * self.buf_size) as u64);
            entry.set_len(self.buf_size as u32);
            entry.set_bid(i as u16);
        }
        // Make all entries visible to the kernel.
        let tail = unsafe { &*self.tail };
        tail.store(count as u16, Ordering::Release);
    }

    /// The base address of the ring for kernel registration.
    pub fn ring_addr(&self) -> u64 {
        self.ring_ptr as u64
    }

    /// The number of entries in the ring.
    pub fn entries(&self) -> u16 {
        self.entries
    }

    /// The group ID for use in SQEs.
    pub fn group_id(&self) -> u16 {
        self.group_id
    }

    /// The configured buffer size.
    pub fn buf_size(&self) -> usize {
        self.buf_size
    }

    /// Get the pointer to a specific buffer by its buffer ID.
    pub fn buf_ptr(&self, buf_id: u16) -> *const u8 {
        debug_assert!(
            buf_id < self.entries,
            "buf_id {buf_id} out of range (entries: {})",
            self.entries,
        );
        // SAFETY: buf_id is validated by the debug_assert above; in release
        // builds the kernel guarantees buf_id < entries for provided-buffer CQEs.
        unsafe { self.buf_base.add(buf_id as usize * self.buf_size) }
    }

    /// Consume `len` bytes from the incremental offset for `buf_id`.
    ///
    /// Returns the byte offset within the buffer where this receive's data
    /// starts. Advances the tracked offset by `len` for the next receive.
    ///
    /// Used by [`ProvidedBufRef::from_cqe_inc()`] to compute the correct
    /// pointer when `IOU_PBUF_RING_INC` is active and the kernel reuses
    /// the same buffer across successive receives.
    pub fn consume_inc(&self, buf_id: u16, len: usize) -> usize {
        let cell = &self.inc_offsets[buf_id as usize];
        let offset = cell.get();
        cell.set(offset + len);
        offset
    }

    /// Return a buffer to the ring for reuse by the kernel.
    pub fn recycle(&self, buf_id: u16) {
        // Reset incremental offset (no-op when not using INC mode).
        self.inc_offsets[buf_id as usize].set(0);

        let entries = self.entries;
        let tail = unsafe { &*self.tail };

        // Load current tail.
        let cur_tail = tail.load(Ordering::Acquire);
        let ring_idx = (cur_tail % entries) as usize;

        // Write the entry at tail % entries.
        let entry = unsafe { &mut *self.ring_ptr.add(ring_idx) };
        entry.set_addr(self.buf_base as u64 + (buf_id as usize * self.buf_size) as u64);
        entry.set_len(self.buf_size as u32);
        entry.set_bid(buf_id);

        // Advance tail.
        tail.store(cur_tail.wrapping_add(1), Ordering::Release);
    }

    /// Build iovec entries for this ring's buffers (for combined `IORING_REGISTER_BUFFERS`).
    ///
    /// Returns one iovec per buffer, suitable for inclusion in the combined
    /// fixed-buffer registration alongside the large-tier iovecs.
    pub fn as_iovecs(&self) -> Vec<libc::iovec> {
        (0..self.entries as usize)
            .map(|i| libc::iovec {
                iov_base: unsafe { self.buf_base.add(i * self.buf_size) } as *mut _,
                iov_len: self.buf_size,
            })
            .collect()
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
/// The buffer is automatically returned to the ring when dropped, unless
/// `buf_more` is set (incremental mode: kernel still holds the buffer).
pub struct ProvidedBufRef {
    ring: Rc<ProvidedBufRing>,
    ptr: *const u8,
    len: usize,
    buf_id: u16,
    /// When true (`IORING_CQE_F_BUF_MORE`), the kernel still has space in
    /// this buffer and will reuse it for the next receive. Do NOT recycle.
    buf_more: bool,
}

impl ProvidedBufRef {
    /// Create a buffer reference from a CQE completion.
    ///
    /// Looks up the real buffer pointer from the ring using `buf_id`.
    pub fn from_cqe(ring: Rc<ProvidedBufRing>, len: usize, buf_id: u16) -> Self {
        let ptr = ring.buf_ptr(buf_id);
        Self {
            ring,
            ptr,
            len,
            buf_id,
            buf_more: false,
        }
    }

    /// Create a buffer reference with the `BUF_MORE` flag from a CQE.
    ///
    /// When `buf_more` is true, the buffer is NOT recycled on drop — the
    /// kernel still holds it for incremental consumption.
    ///
    /// Tracks the cumulative offset within the buffer so successive receives
    /// into the same buffer (`IOU_PBUF_RING_INC`) return the correct slice.
    pub fn from_cqe_inc(
        ring: Rc<ProvidedBufRing>,
        len: usize,
        buf_id: u16,
        buf_more: bool,
    ) -> Self {
        let offset = ring.consume_inc(buf_id, len);
        // SAFETY: buf_ptr(buf_id) is valid; offset + len <= buf_size is
        // guaranteed by the kernel's incremental buffer accounting.
        let ptr = unsafe { ring.buf_ptr(buf_id).add(offset) };
        Self {
            ring,
            ptr,
            len,
            buf_id,
            buf_more,
        }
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

    /// Fixed buffer index for `WriteFixed`/`ReadFixed`.
    ///
    /// Equals `buf_id` because the provided ring's buffers occupy indexes
    /// `0..ring_count` in the combined `IORING_REGISTER_BUFFERS` table.
    pub fn fixed_index(&self) -> u16 {
        self.buf_id
    }

    /// Raw pointer to the buffer data (for constructing SQEs).
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    /// Detach from the provided ring without recycling.
    ///
    /// The caller is responsible for using the buffer (e.g., in `WriteFixed`)
    /// and then dropping the `DetachedBuf` to recycle it back to the ring.
    pub fn detach(self) -> DetachedBuf {
        let buf = ManuallyDrop::new(self);
        DetachedBuf {
            // SAFETY: We move ownership out of ManuallyDrop, which prevents
            // ProvidedBufRef::drop from running (which would recycle the buffer).
            ring: unsafe { std::ptr::read(&buf.ring) },
            ptr: buf.ptr,
            len: buf.len,
            buf_id: buf.buf_id,
            buf_more: buf.buf_more,
        }
    }
}

impl Drop for ProvidedBufRef {
    fn drop(&mut self) {
        // With IOU_PBUF_RING_INC, buf_more means the kernel still holds this
        // buffer for incremental reuse — do not recycle it.
        if !self.buf_more {
            self.ring.recycle(self.buf_id);
        }
    }
}

impl AsRef<[u8]> for ProvidedBufRef {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// A provided-ring buffer detached from automatic recycling.
///
/// Created by [`ProvidedBufRef::detach()`]. Holds a buffer that was received
/// from the kernel (e.g., via multishot recv) without recycling it on drop of
/// the original `ProvidedBufRef`. Instead, the buffer is recycled when this
/// `DetachedBuf` is dropped — typically after a `WriteFixed` SQE completes.
///
/// This enables zero-copy recv→write: receive into a provided ring buffer,
/// detach it, write it to a file via `WriteFixed` using `fixed_index()`,
/// then drop to recycle.
pub struct DetachedBuf {
    ring: Rc<ProvidedBufRing>,
    ptr: *const u8,
    len: usize,
    buf_id: u16,
    buf_more: bool,
}

impl DetachedBuf {
    /// Fixed buffer index for `WriteFixed`/`ReadFixed`.
    ///
    /// Equals `buf_id` because the provided ring's buffers occupy indexes
    /// `0..ring_count` in the combined `IORING_REGISTER_BUFFERS` table.
    pub fn fixed_index(&self) -> u16 {
        self.buf_id
    }

    /// Raw pointer to the buffer data (for constructing SQEs).
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    /// View the buffer data.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: ptr and len come from the kernel's CQE completion,
        // and the buffer memory is valid for the lifetime of the ring.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for DetachedBuf {
    fn drop(&mut self) {
        if !self.buf_more {
            self.ring.recycle(self.buf_id);
        }
    }
}

impl AsRef<[u8]> for DetachedBuf {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provided_buf_ring_new_and_fill() {
        let ring = ProvidedBufRing::new(16, 4096, 3, HugePages::Never).unwrap();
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
        let ring = Rc::new(ProvidedBufRing::new(4, 128, 0, HugePages::Never).unwrap());
        ring.fill_initial();

        // Read current tail before creating a ref.
        let tail = unsafe { &*(ring.tail) };
        let tail_before = tail.load(Ordering::Acquire);

        {
            let bref = ProvidedBufRef::from_cqe(ring.clone(), 64, 2);
            assert_eq!(bref.len(), 64);
            assert_eq!(bref.buf_id(), 2);
            assert_eq!(bref.fixed_index(), 2);
            assert!(!bref.is_empty());
            // Drop will recycle.
        }

        let tail_after = tail.load(Ordering::Acquire);
        assert_eq!(tail_after, tail_before.wrapping_add(1));
    }

    #[test]
    fn provided_buf_ring_as_iovecs() {
        let ring = ProvidedBufRing::new(4, 128, 0, HugePages::Never).unwrap();
        let iovecs = ring.as_iovecs();
        assert_eq!(iovecs.len(), 4);
        for (i, iov) in iovecs.iter().enumerate() {
            let expected = unsafe { ring.buf_base.add(i * 128) };
            assert_eq!(iov.iov_base as *const u8, expected);
            assert_eq!(iov.iov_len, 128);
        }
    }

    #[test]
    fn detach_prevents_recycle_until_drop() {
        let ring = Rc::new(ProvidedBufRing::new(4, 128, 0, HugePages::Never).unwrap());
        ring.fill_initial();

        let tail = unsafe { &*(ring.tail) };
        let tail_before = tail.load(Ordering::Acquire);

        let bref = ProvidedBufRef::from_cqe(ring.clone(), 64, 1);
        let detached = bref.detach();

        // ProvidedBufRef was consumed without recycling.
        let tail_after_detach = tail.load(Ordering::Acquire);
        assert_eq!(tail_after_detach, tail_before, "detach should not recycle");

        assert_eq!(detached.len(), 64);
        assert_eq!(detached.fixed_index(), 1);
        assert_eq!(detached.as_slice().len(), 64);
        assert!(!detached.is_empty());

        // Drop the DetachedBuf — now it should recycle.
        drop(detached);
        let tail_after_drop = tail.load(Ordering::Acquire);
        assert_eq!(tail_after_drop, tail_before.wrapping_add(1));
    }
}
