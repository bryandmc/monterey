//! Core buffer pool trait and handle types.
//!
//! The `BufferPool` trait abstracts over different allocation strategies.
//! `FixedBuf` is the unified buffer handle with mutable ownership and a
//! tracked valid-data length. It auto-releases on drop.
//!
//! No `dyn BufferPool` — `FixedBuf` stores the concrete `SharedWaitingPool`
//! type directly, eliminating vtable dispatch on every acquire/release.

use crate::waiting::SharedWaitingPool;

/// Allocator for kernel-registered I/O buffers.
///
/// Implementations are `!Send` — they live on one core thread and are
/// shared via `Rc<RefCell<>>`. All methods take `&mut self` because
/// acquire and release mutate the free list.
pub trait BufferPool {
    /// Try to acquire an exclusively-owned buffer.
    /// Returns raw components `(index, ptr, capacity)` on success.
    /// Returns `None` if the pool is exhausted.
    fn try_acquire_raw(&mut self) -> Option<(u16, *mut u8, usize)>;

    /// Release a buffer back to the pool. Called by `FixedBuf::drop()`.
    fn release(&mut self, index: u16);

    /// The size in bytes of each buffer.
    fn buf_size(&self) -> usize;

    /// Number of buffers currently available.
    fn available(&self) -> usize;

    /// Total buffer count (available + in-use).
    fn capacity(&self) -> usize;

    /// `iovec` array for `IORING_REGISTER_BUFFERS`. Called once at setup.
    fn as_iovecs(&self) -> Vec<libc::iovec>;
}

/// Try to acquire a `FixedBuf` from a shared waiting pool (non-blocking).
///
/// Returns `None` if the pool is exhausted. The returned `FixedBuf` holds a
/// reference to `pool` and releases back to it on drop.
pub fn try_acquire_buf(pool: &SharedWaitingPool) -> Option<FixedBuf> {
    try_acquire_buf_with_id(pool, 0)
}

/// Acquire a buffer, tagging it with a pool_id for diagnostics.
pub fn try_acquire_buf_with_id(pool: &SharedWaitingPool, pool_id: u8) -> Option<FixedBuf> {
    let (index, ptr, capacity) = pool.borrow_mut().try_acquire_raw()?;
    LIVE_BUFS.with(|c| c.borrow_mut()[pool_id as usize] += 1);
    Some(FixedBuf {
        pool: Some(pool.clone()),
        index,
        ptr,
        capacity,
        len: 0,
        pool_id,
    })
}

/// Unified buffer handle for kernel-registered I/O buffers.
///
/// Combines the old `OwnedBuf` (mutable, pre-I/O) and `BufferRef` (immutable,
/// post-I/O) into a single type. Use `set_len()` after a read to mark the
/// number of valid bytes, then `as_slice()` to access them.
///
/// Returns the buffer to the pool on drop. Uses the concrete
/// `SharedWaitingPool` type — no `dyn` dispatch.
pub struct FixedBuf {
    /// The pool this buffer belongs to. `None` only for `from_slice()` test buffers.
    pub(crate) pool: Option<SharedWaitingPool>,
    pub(crate) index: u16,
    pub(crate) ptr: *mut u8,
    pub(crate) capacity: usize,
    pub(crate) len: usize,
    /// Which pool tier this buffer belongs to (for diagnostics).
    pub(crate) pool_id: u8,
}

thread_local! {
    /// Per-pool live FixedBuf counter. Index = pool_id.
    /// Incremented on acquire, decremented on drop.
    static LIVE_BUFS: std::cell::RefCell<[u32; 16]> = const { std::cell::RefCell::new([0; 16]) };
}

/// Get the number of live (not-yet-dropped) FixedBufs for a pool.
pub fn live_buf_count(pool_id: u8) -> u32 {
    LIVE_BUFS.with(|c| c.borrow()[pool_id as usize])
}

// SAFETY: FixedBuf is !Send by virtue of SharedWaitingPool (Rc<>) being !Send.
// This is correct — FixedBufs must stay on their originating core thread.

impl FixedBuf {
    /// Construct from raw components and a shared pool reference.
    pub fn new(pool: SharedWaitingPool, index: u16, ptr: *mut u8, capacity: usize) -> Self {
        Self {
            pool: Some(pool),
            index,
            ptr,
            capacity,
            len: 0,
            pool_id: 0,
        }
    }

    /// Create a temporary FixedBuf from a slice (does not register with any pool).
    /// Used in tests and simple examples.
    pub fn from_slice(data: &[u8]) -> Self {
        let boxed = data.to_vec().into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;
        FixedBuf {
            pool: None,
            index: 0,
            ptr,
            capacity: len,
            len,
            pool_id: 0,
        }
    }

    /// The index of this buffer in the registered buffer table.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// Raw pointer to the buffer's memory (const).
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr as *const u8
    }

    /// Raw mutable pointer to the buffer's memory.
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }

    /// Buffer capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The number of valid data bytes in this buffer.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if the buffer contains no valid data.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Set the number of valid data bytes.
    ///
    /// Call this after a read completes (with the CQE result) to mark how
    /// many bytes are valid before accessing them via `as_slice()`.
    ///
    /// # Panics
    /// Panics if `n > capacity`.
    pub fn set_len(&mut self, n: usize) {
        assert!(
            n <= self.capacity,
            "set_len({n}) exceeds buffer capacity ({})",
            self.capacity
        );
        self.len = n;
    }

    /// View the valid data in this buffer (`[0..len]`).
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: ptr is valid for at least `len` bytes and we have ownership.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// Mutable view of the buffer's full capacity (`[0..capacity]`).
    ///
    /// Use this to fill the buffer before a write I/O operation.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: we have exclusive ownership.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.capacity) }
    }

    /// Backward-compatible conversion: sets `len` and returns self.
    ///
    /// Replaces the old `OwnedBuf::into_ref(len) -> BufferRef` pattern.
    /// Now that `FixedBuf` is unified, this just marks the valid data length.
    pub fn into_ref(mut self, len: usize) -> FixedBuf {
        self.set_len(len);
        self
    }

    /// Detach this buffer from its pool for cross-core transfer.
    ///
    /// The buffer will NOT be released back to its pool on drop.
    /// Returns the raw components. The caller is responsible for eventually
    /// returning the buffer to its origin pool (e.g., via MSG_RING).
    pub fn detach(self) -> DetachedFixedBuf {
        let d = DetachedFixedBuf {
            ptr: self.ptr,
            capacity: self.capacity,
            len: self.len,
            index: self.index,
        };
        // Skip Drop — don't release to pool, don't free memory.
        std::mem::forget(self);
        d
    }
}

/// Raw components of a detached buffer, suitable for cross-core transfer.
///
/// Created by [`FixedBuf::detach()`]. The buffer memory remains registered
/// on the origin core's io_uring ring. The caller must arrange for the buffer
/// to be returned to its origin pool when done.
pub struct DetachedFixedBuf {
    pub ptr: *mut u8,
    pub capacity: usize,
    pub len: usize,
    pub index: u16,
}

// SAFETY: DetachedFixedBuf is just raw components (pointer + metadata).
// The caller ensures the memory is valid and coordinates return to the
// origin pool. The pointer refers to kernel-pinned memory (registered
// via IORING_REGISTER_BUFFERS on the origin core).
unsafe impl Send for DetachedFixedBuf {}

impl Drop for FixedBuf {
    fn drop(&mut self) {
        if let Some(ref pool) = self.pool {
            LIVE_BUFS.with(|c| {
                let mut arr = c.borrow_mut();
                arr[self.pool_id as usize] = arr[self.pool_id as usize].saturating_sub(1);
            });
            pool.borrow_mut().release(self.index);
        } else {
            // from_slice test path: free the heap allocation.
            unsafe {
                let _ = Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.ptr, self.capacity));
            }
        }
    }
}

impl AsRef<[u8]> for FixedBuf {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// Backward-compatible type alias.
pub type OwnedBuf = FixedBuf;

/// Backward-compatible type alias.
pub type BufferRef = FixedBuf;

/// A borrowed slice of a fixed buffer, used as write source data.
/// Does not own the buffer — the underlying `FixedBuf` does.
pub struct FixedBufSlice {
    pub(crate) ptr: *const u8,
    pub(crate) len: usize,
    pub(crate) index: u16,
}

impl FixedBufSlice {
    /// Create a slice from a FixedBuf with a specific length.
    pub fn from_owned(buf: &FixedBuf, len: usize) -> Self {
        assert!(len <= buf.capacity, "slice length exceeds buffer capacity");
        Self {
            ptr: buf.ptr as *const u8,
            len,
            index: buf.index,
        }
    }

    /// Create a slice from a `DetachedBuf` (provided-ring buffer).
    ///
    /// The returned slice borrows the `DetachedBuf` — the caller must ensure
    /// the `DetachedBuf` outlives any SQE that references this slice.
    pub fn from_detached(buf: &crate::provided::DetachedBuf) -> Self {
        Self {
            ptr: buf.as_ptr(),
            len: buf.len(),
            index: buf.fixed_index(),
        }
    }

    /// View the data.
    pub fn as_slice(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn index(&self) -> u16 {
        self.index
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_buf_from_slice() {
        let data = b"hello, monterey!";
        let buf = FixedBuf::from_slice(data);
        assert_eq!(buf.as_slice(), data);
        assert_eq!(buf.len(), data.len());
        assert_eq!(buf.capacity(), data.len());
    }

    #[test]
    fn fixed_buf_into_ref() {
        let data = b"test data";
        let buf = FixedBuf::from_slice(data);
        let bref = buf.into_ref(5);
        assert_eq!(bref.len(), 5);
        assert_eq!(bref.as_slice(), &data[..5]);
    }

    #[test]
    fn fixed_buf_as_slice() {
        let data = b"0123456789";
        let buf = FixedBuf::from_slice(data);
        let bref = buf.into_ref(10);
        assert_eq!(bref.as_slice(), data.as_slice());
        assert_eq!(bref.len(), 10);
        assert!(!bref.is_empty());
    }

    #[test]
    fn fixed_buf_empty() {
        let buf = FixedBuf::from_slice(b"x");
        let bref = buf.into_ref(0);
        assert!(bref.is_empty());
        assert_eq!(bref.len(), 0);
    }

    #[test]
    fn fixed_buf_set_len() {
        let data = b"hello world";
        let mut buf = FixedBuf::from_slice(data);
        buf.set_len(5);
        assert_eq!(buf.len(), 5);
        assert_eq!(buf.as_slice(), b"hello");
        buf.set_len(11);
        assert_eq!(buf.as_slice(), data.as_slice());
    }

    #[test]
    #[should_panic(expected = "set_len")]
    fn fixed_buf_set_len_panics() {
        let mut buf = FixedBuf::from_slice(b"hi");
        buf.set_len(100);
    }

    #[test]
    fn fixed_buf_as_ref() {
        let data = b"as_ref test";
        let buf = FixedBuf::from_slice(data);
        let slice: &[u8] = buf.as_ref();
        assert_eq!(slice, data.as_slice());
    }

    #[test]
    fn fixed_buf_slice_from_owned() {
        let data = b"slice test data here";
        let buf = FixedBuf::from_slice(data);
        let slice = FixedBufSlice::from_owned(&buf, 10);
        assert_eq!(slice.len(), 10);
        assert_eq!(slice.as_slice(), &data[..10]);
        assert_eq!(slice.index(), buf.index());
        assert!(!slice.is_empty());
    }

    // Backward compat: OwnedBuf and BufferRef aliases work.
    #[test]
    fn type_aliases_work() {
        let data = b"alias test";
        let buf: OwnedBuf = OwnedBuf::from_slice(data);
        assert_eq!(buf.capacity(), data.len());
        let bref: BufferRef = buf.into_ref(5);
        assert_eq!(bref.len(), 5);
    }
}
