//! Core buffer pool trait and handle types.
//!
//! The `BufferPool` trait abstracts over different allocation strategies.
//! `OwnedBuf` is the mutable owned handle; `BufferRef` is the immutable
//! post-I/O handle. Both auto-release on drop.

use std::cell::RefCell;
use std::mem::ManuallyDrop;
use std::rc::Rc;

/// Get the current core's shared buffer pool (type-erased).
///
/// Clones the `Rc` from [`CURRENT_WAITING_POOL`](crate::waiting::CURRENT_WAITING_POOL)
/// and coerces it to `dyn BufferPool`. The coerced fat-pointer `Rc` shares
/// the same refcount, so `OwnedBuf::drop` dispatches through
/// `WaitingBufferPool::release` and wakes waiters.
///
/// # Panics
/// Panics if called outside a monterey core thread.
pub fn current_buf_pool() -> SharedBufferPool {
    crate::waiting::current_waiting_pool() as SharedBufferPool
}

/// Type-erased, ref-counted pool handle.
/// Used throughout the runtime to share a pool between the reactor and I/O handles.
pub type SharedBufferPool = Rc<RefCell<dyn BufferPool>>;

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

    /// Release a buffer back to the pool. Called by `OwnedBuf::drop()`.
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

/// Try to acquire an `OwnedBuf` from a shared pool.
///
/// The returned `OwnedBuf` holds a clone of `pool` and releases back to it on drop.
pub fn acquire_buf(pool: &SharedBufferPool) -> Option<OwnedBuf> {
    let (index, ptr, capacity) = pool.borrow_mut().try_acquire_raw()?;
    Some(OwnedBuf {
        pool: pool.clone(),
        index,
        ptr,
        capacity,
    })
}

/// Exclusively-owned, mutable handle to a registered buffer.
/// Used to fill data before a write, or as a read destination.
/// Returns the buffer to the pool on drop.
pub struct OwnedBuf {
    pub(crate) pool: SharedBufferPool,
    pub(crate) index: u16,
    pub(crate) ptr: *mut u8,
    pub(crate) capacity: usize,
}

// SAFETY: OwnedBuf is !Send by virtue of SharedBufferPool (Rc<>) being !Send.
// This is correct — OwnedBufs must stay on their originating core thread.

impl OwnedBuf {
    /// Construct from raw components and a shared pool reference.
    pub fn new(pool: SharedBufferPool, index: u16, ptr: *mut u8, capacity: usize) -> Self {
        Self { pool, index, ptr, capacity }
    }

    /// Create a temporary OwnedBuf from a slice (does not register with any pool).
    /// Used in tests and simple examples.
    pub fn from_slice(data: &[u8]) -> Self {
        // Leaks a boxed copy of data. Only for tests/examples.
        let boxed = data.to_vec().into_boxed_slice();
        let len = boxed.len();
        let ptr = Box::into_raw(boxed) as *mut u8;
        // Use a no-op pool.
        let pool: SharedBufferPool = Rc::new(RefCell::new(NopPool { ptr, len }));
        OwnedBuf { pool, index: 0, ptr, capacity: len }
    }

    /// The index of this buffer in the registered buffer table.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// Raw pointer to the buffer's memory.
    pub fn as_ptr(&self) -> *mut u8 {
        self.ptr
    }

    /// Buffer capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// Mutable view of the buffer's memory.
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: we have exclusive ownership.
        unsafe { std::slice::from_raw_parts_mut(self.ptr, self.capacity) }
    }

    /// Immutable view of the buffer's memory.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: we own the buffer and it is valid for `capacity` bytes.
        unsafe { std::slice::from_raw_parts(self.ptr, self.capacity) }
    }

    /// Convert to an immutable `BufferRef` after I/O completes.
    /// `len` is the number of valid bytes (from `cqe.result()`).
    /// Consumes `OwnedBuf` without releasing — the `BufferRef` holds the slot.
    pub fn into_ref(self, len: usize) -> BufferRef {
        let buf = ManuallyDrop::new(self);
        BufferRef {
            // SAFETY: Move the Rc out of ManuallyDrop instead of cloning.
            // The ManuallyDrop prevents OwnedBuf::drop (which would release
            // the buffer back to the pool). ptr::read moves ownership of
            // the Rc without incrementing the strong count.
            pool: unsafe { std::ptr::read(&buf.pool) },
            index: buf.index,
            ptr: buf.ptr as *const u8,
            len,
        }
    }
}

impl Drop for OwnedBuf {
    fn drop(&mut self) {
        self.pool.borrow_mut().release(self.index);
    }
}

/// Immutable, shared-readable handle to data in a registered buffer.
/// Releasing returns the buffer to the pool.
pub struct BufferRef {
    pub(crate) pool: SharedBufferPool,
    pub(crate) index: u16,
    pub(crate) ptr: *const u8,
    pub(crate) len: usize,
}

impl BufferRef {
    /// View the valid data in this buffer.
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: ptr is valid for `len` bytes and we have shared ownership.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }

    /// The number of valid bytes in this buffer.
    pub fn len(&self) -> usize {
        self.len
    }

    /// True if the buffer contains no valid data.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The index of this buffer in the registered buffer table.
    pub fn index(&self) -> u16 {
        self.index
    }

    /// Raw pointer to the start of the valid data.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }
}

impl Drop for BufferRef {
    fn drop(&mut self) {
        self.pool.borrow_mut().release(self.index);
    }
}

impl AsRef<[u8]> for BufferRef {
    fn as_ref(&self) -> &[u8] {
        self.as_slice()
    }
}

/// A borrowed slice of a fixed buffer, used as write source data.
/// Does not own the buffer — the underlying `OwnedBuf` or `BufferRef` does.
pub struct FixedBufSlice {
    pub(crate) ptr: *const u8,
    pub(crate) len: usize,
    pub(crate) index: u16,
}

impl FixedBufSlice {
    /// Create a slice from an OwnedBuf with a specific length.
    pub fn from_owned(buf: &OwnedBuf, len: usize) -> Self {
        assert!(len <= buf.capacity, "slice length exceeds buffer capacity");
        Self { ptr: buf.ptr, len, index: buf.index }
    }

    /// Create a slice from a `DetachedBuf` (provided-ring buffer).
    ///
    /// The returned slice borrows the `DetachedBuf` — the caller must ensure
    /// the `DetachedBuf` outlives any SQE that references this slice.
    pub fn from_detached(buf: &crate::provided::DetachedBuf) -> Self {
        Self { ptr: buf.as_ptr(), len: buf.len(), index: buf.fixed_index() }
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

// ── No-op pool for OwnedBuf::from_slice ──────────────────────────────────────

struct NopPool {
    ptr: *mut u8,
    len: usize,
}

impl BufferPool for NopPool {
    fn try_acquire_raw(&mut self) -> Option<(u16, *mut u8, usize)> {
        Some((0, self.ptr, self.len))
    }
    fn release(&mut self, _index: u16) {
        // Free the boxed allocation on release.
        unsafe {
            let _ = Box::from_raw(std::ptr::slice_from_raw_parts_mut(self.ptr, self.len));
        }
    }
    fn buf_size(&self) -> usize { self.len }
    fn available(&self) -> usize { 0 }
    fn capacity(&self) -> usize { 1 }
    fn as_iovecs(&self) -> Vec<libc::iovec> { vec![] }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn owned_buf_from_slice() {
        let data = b"hello, monterey!";
        let buf = OwnedBuf::from_slice(data);
        assert_eq!(buf.as_slice(), data);
        assert_eq!(buf.capacity(), data.len());
    }

    #[test]
    fn owned_buf_into_ref() {
        let data = b"test data";
        let buf = OwnedBuf::from_slice(data);
        let bref = buf.into_ref(5);
        assert_eq!(bref.len(), 5);
        assert_eq!(bref.as_slice(), &data[..5]);
    }

    #[test]
    fn buffer_ref_as_slice() {
        let data = b"0123456789";
        let buf = OwnedBuf::from_slice(data);
        let bref = buf.into_ref(10);
        assert_eq!(bref.as_slice(), data.as_slice());
        assert_eq!(bref.len(), 10);
        assert!(!bref.is_empty());
    }

    #[test]
    fn buffer_ref_empty() {
        let buf = OwnedBuf::from_slice(b"x");
        let bref = buf.into_ref(0);
        assert!(bref.is_empty());
        assert_eq!(bref.len(), 0);
    }

    #[test]
    fn fixed_buf_slice_from_owned() {
        let data = b"slice test data here";
        let buf = OwnedBuf::from_slice(data);
        let slice = FixedBufSlice::from_owned(&buf, 10);
        assert_eq!(slice.len(), 10);
        assert_eq!(slice.as_slice(), &data[..10]);
        assert_eq!(slice.index(), buf.index());
        assert!(!slice.is_empty());
    }
}
