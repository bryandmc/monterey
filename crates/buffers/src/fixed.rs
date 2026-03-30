//! Default fixed buffer pool implementation.
//!
//! A flat array of equal-sized, aligned buffers with a stack-based free list.
//! O(1) acquire and release. Buffers are assigned global indexes starting at
//! `index_offset` so they can coexist with the provided ring's buffer indexes
//! in a single `IORING_REGISTER_BUFFERS` table.

use std::cell::RefCell;
use std::rc::Rc;

use crate::aligned::{AlignedBuffer, MmapRegion};
use crate::pool::{try_acquire_buf, BufferPool, FixedBuf};
use crate::waiting::SharedWaitingPool;
use crate::HugePages;

/// Backing storage for the fixed buffer pool — either individual heap
/// allocations or a single contiguous mmap region (for huge pages).
enum FixedStorage {
    /// Individual aligned heap allocations (default, `HugePages::Never`).
    Heap(Vec<AlignedBuffer>),
    /// Contiguous mmap region (`HugePages::Auto` or `Require`).
    Mmap {
        region: MmapRegion,
        count: usize,
        buf_size: usize,
    },
}

impl FixedStorage {
    fn count(&self) -> usize {
        match self {
            FixedStorage::Heap(bufs) => bufs.len(),
            FixedStorage::Mmap { count, .. } => *count,
        }
    }

    fn buf_at(&self, local_index: usize) -> (*mut u8, usize) {
        match self {
            FixedStorage::Heap(bufs) => {
                let b = &bufs[local_index];
                (b.ptr, b.len)
            }
            FixedStorage::Mmap {
                region, buf_size, ..
            } => {
                let ptr = unsafe { region.as_ptr().add(local_index * buf_size) };
                (ptr, *buf_size)
            }
        }
    }
}

/// Default buffer pool: fixed-size, aligned, kernel-registered buffers.
pub struct FixedBufferPool {
    storage: FixedStorage,
    free_stack: Vec<u16>,
    buf_size: usize,
    /// Global index offset. Free stack stores indexes in `[offset..offset+count)`.
    index_offset: u16,
    /// Human-readable name for log messages.
    name: &'static str,
}

impl FixedBufferPool {
    /// Allocate a pool with explicit size parameters.
    pub fn new_shared_with_size(
        count: usize,
        buf_size: usize,
        alignment: usize,
        huge_pages: HugePages,
        index_offset: u16,
        name: &'static str,
    ) -> Rc<RefCell<Self>> {
        let storage = if huge_pages == HugePages::Never {
            let buffers: Vec<_> = (0..count)
                .map(|_| AlignedBuffer::alloc(buf_size, alignment))
                .collect();
            FixedStorage::Heap(buffers)
        } else {
            assert!(
                buf_size.is_multiple_of(alignment),
                "buf_size ({buf_size}) must be a multiple of alignment ({alignment}) for contiguous mmap",
            );
            let total = count * buf_size;
            let region = MmapRegion::alloc(total, huge_pages)
                .expect("fixed buffer pool mmap allocation failed");
            FixedStorage::Mmap {
                region,
                count,
                buf_size,
            }
        };

        let free_stack = (index_offset..index_offset + count as u16).rev().collect();
        Rc::new(RefCell::new(Self {
            storage,
            free_stack,
            buf_size,
            index_offset,
            name,
        }))
    }

    /// Convenience: acquire a `FixedBuf` from a shared waiting pool.
    pub fn acquire(pool: &SharedWaitingPool) -> Option<FixedBuf> {
        try_acquire_buf(pool)
    }

    /// Human-readable name for this pool.
    pub fn name(&self) -> &'static str {
        self.name
    }

    /// Check whether a buffer index belongs to this pool's range.
    pub fn owns_index(&self, index: u16) -> bool {
        index >= self.index_offset && (index - self.index_offset) < self.storage.count() as u16
    }
}

impl BufferPool for FixedBufferPool {
    fn try_acquire_raw(&mut self) -> Option<(u16, *mut u8, usize)> {
        let index = self.free_stack.pop()?;
        let local = (index - self.index_offset) as usize;
        let (ptr, len) = self.storage.buf_at(local);
        Some((index, ptr, len))
    }

    fn release(&mut self, index: u16) {
        let count = self.storage.count();
        assert!(
            index >= self.index_offset && (index - self.index_offset) < count as u16,
            "release index {index} out of range [{}, {})",
            self.index_offset,
            self.index_offset + count as u16,
        );
        self.free_stack.push(index);
    }

    fn buf_size(&self) -> usize {
        self.buf_size
    }

    fn available(&self) -> usize {
        self.free_stack.len()
    }

    fn capacity(&self) -> usize {
        self.storage.count()
    }

    fn as_iovecs(&self) -> Vec<libc::iovec> {
        let count = self.storage.count();
        (0..count)
            .map(|i| {
                let (ptr, len) = self.storage.buf_at(i);
                libc::iovec {
                    iov_base: ptr as *mut libc::c_void,
                    iov_len: len,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WaitingBufferPool;

    fn make_pool(count: usize, buf_size: usize, offset: u16) -> SharedWaitingPool {
        let inner = FixedBufferPool::new_shared_with_size(
            count,
            buf_size,
            4096,
            HugePages::Never,
            offset,
            "test",
        );
        WaitingBufferPool::new(inner)
    }

    #[test]
    fn pool_acquire_release() {
        let pool = make_pool(4, 4096, 0);
        let buf = FixedBufferPool::acquire(&pool).unwrap();
        let idx = buf.index();
        drop(buf);
        let buf2 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(buf2.index(), idx);
    }

    #[test]
    fn pool_exhaust() {
        let pool = make_pool(2, 4096, 0);
        let _b1 = FixedBufferPool::acquire(&pool).unwrap();
        let _b2 = FixedBufferPool::acquire(&pool).unwrap();
        assert!(FixedBufferPool::acquire(&pool).is_none());
    }

    #[test]
    fn pool_capacity_matches_config() {
        let pool = make_pool(16, 4096, 0);
        assert_eq!(pool.borrow().capacity(), 16);
    }

    #[test]
    fn pool_buf_size_matches_config() {
        let pool = make_pool(4, 8192, 0);
        assert_eq!(pool.borrow().buf_size(), 8192);
    }

    #[test]
    fn pool_available_tracks_correctly() {
        let pool = make_pool(4, 4096, 0);
        assert_eq!(pool.borrow().available(), 4);
        let _b = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(pool.borrow().available(), 3);
    }

    #[test]
    fn pool_index_offset() {
        let offset = 256u16;
        let pool = make_pool(4, 4096, offset);

        let b1 = FixedBufferPool::acquire(&pool).unwrap();
        let b2 = FixedBufferPool::acquire(&pool).unwrap();
        assert!(b1.index() >= offset && b1.index() < offset + 4);
        assert!(b2.index() >= offset && b2.index() < offset + 4);
        assert_ne!(b1.index(), b2.index());

        let idx = b2.index();
        drop(b2);
        let b3 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(b3.index(), idx);
    }

    #[test]
    fn pool_mmap_auto_acquire_release() {
        let inner =
            FixedBufferPool::new_shared_with_size(4, 4096, 4096, HugePages::Auto, 0, "test");
        let pool = WaitingBufferPool::new(inner);
        assert_eq!(pool.borrow().capacity(), 4);

        let mut buf = FixedBufferPool::acquire(&pool).unwrap();
        unsafe { buf.as_mut_ptr().write(0xAB) };
        let idx = buf.index();
        drop(buf);

        let buf2 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(buf2.index(), idx);
    }

    #[test]
    fn pool_mmap_iovecs_contiguous() {
        let inner =
            FixedBufferPool::new_shared_with_size(4, 8192, 4096, HugePages::Auto, 0, "test");
        let iovecs = inner.borrow().as_iovecs();
        assert_eq!(iovecs.len(), 4);

        for i in 1..4 {
            let prev_end = iovecs[i - 1].iov_base as usize + iovecs[i - 1].iov_len;
            assert_eq!(iovecs[i].iov_base as usize, prev_end);
        }
        for iov in &iovecs {
            assert_eq!(iov.iov_len, 8192);
        }
    }

    #[test]
    fn pool_auto_uses_mmap_storage() {
        let count = 64;
        let buf_size = 4096;
        let inner = FixedBufferPool::new_shared_with_size(
            count,
            buf_size,
            4096,
            HugePages::Auto,
            0,
            "test",
        );
        let pool = WaitingBufferPool::new(inner.clone());

        assert_eq!(pool.borrow().capacity(), count);
        assert_eq!(pool.borrow().available(), count);

        let mut buf = FixedBufferPool::acquire(&pool).unwrap();
        unsafe {
            buf.as_mut_ptr().write(0xCD);
            assert_eq!(buf.as_ptr().read(), 0xCD);
        }
        let idx = buf.index();
        drop(buf);
        let buf2 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(buf2.index(), idx);
        drop(buf2);

        let iovecs = inner.borrow().as_iovecs();
        assert_eq!(iovecs.len(), count);
        for i in 1..count {
            let prev_end = iovecs[i - 1].iov_base as usize + iovecs[i - 1].iov_len;
            assert_eq!(iovecs[i].iov_base as usize, prev_end);
        }
    }
}
