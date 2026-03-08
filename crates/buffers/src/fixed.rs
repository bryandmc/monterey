//! Default fixed buffer pool implementation.
//!
//! A flat array of equal-sized, aligned buffers with a stack-based free list.
//! O(1) acquire and release. Buffers are assigned global indexes starting at
//! `index_offset` so they can coexist with the provided ring's buffer indexes
//! in a single `IORING_REGISTER_BUFFERS` table.

use std::cell::RefCell;
use std::rc::Rc;

use crate::aligned::{AlignedBuffer, MmapRegion};
use crate::pool::{acquire_buf, BufferPool, FixedBuf, SharedBufferPool};
use crate::{BufferConfig, HugePages};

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
}

impl FixedBufferPool {
    /// Allocate a new pool and wrap it in a shared reference.
    ///
    /// `index_offset` is the starting global buffer index. In the tiered
    /// registration scheme this equals `ring_count` (the number of provided
    /// ring buffers that occupy indexes `0..ring_count`).
    pub fn new_shared(config: &BufferConfig, index_offset: u16) -> Rc<RefCell<Self>> {
        let storage = if config.huge_pages == HugePages::Never {
            let buffers: Vec<_> = (0..config.fixed_count)
                .map(|_| AlignedBuffer::alloc(config.fixed_buf_size, config.alignment))
                .collect();
            FixedStorage::Heap(buffers)
        } else {
            assert!(
                config.fixed_buf_size.is_multiple_of(config.alignment),
                "fixed_buf_size ({}) must be a multiple of alignment ({}) for contiguous mmap",
                config.fixed_buf_size,
                config.alignment,
            );
            let total = config.fixed_count * config.fixed_buf_size;
            let region = MmapRegion::alloc(total, config.huge_pages)
                .expect("fixed buffer pool mmap allocation failed");
            FixedStorage::Mmap {
                region,
                count: config.fixed_count,
                buf_size: config.fixed_buf_size,
            }
        };

        let free_stack = (index_offset..index_offset + config.fixed_count as u16)
            .rev()
            .collect();
        Rc::new(RefCell::new(Self {
            storage,
            free_stack,
            buf_size: config.fixed_buf_size,
            index_offset,
        }))
    }

    /// Convenience: acquire a `FixedBuf` from a shared `FixedBufferPool`.
    pub fn acquire(pool: &Rc<RefCell<Self>>) -> Option<FixedBuf> {
        let shared: SharedBufferPool = pool.clone();
        acquire_buf(&shared)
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
        debug_assert!(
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

    fn test_config(count: usize, buf_size: usize) -> BufferConfig {
        BufferConfig {
            fixed_count: count,
            fixed_buf_size: buf_size,
            alignment: 4096,
            ..BufferConfig::default()
        }
    }

    #[test]
    fn pool_acquire_release() {
        let config = test_config(4, 4096);
        let pool = FixedBufferPool::new_shared(&config, 0);
        let buf = FixedBufferPool::acquire(&pool).unwrap();
        let idx = buf.index();
        drop(buf);
        // After release, we can acquire again and should get a slot back.
        let buf2 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(buf2.index(), idx);
    }

    #[test]
    fn pool_exhaust() {
        let config = test_config(2, 4096);
        let pool = FixedBufferPool::new_shared(&config, 0);
        let _b1 = FixedBufferPool::acquire(&pool).unwrap();
        let _b2 = FixedBufferPool::acquire(&pool).unwrap();
        assert!(FixedBufferPool::acquire(&pool).is_none());
    }

    #[test]
    fn pool_capacity_matches_config() {
        let config = test_config(16, 4096);
        let pool = FixedBufferPool::new_shared(&config, 0);
        assert_eq!(pool.borrow().capacity(), 16);
    }

    #[test]
    fn pool_buf_size_matches_config() {
        let config = test_config(4, 8192);
        let pool = FixedBufferPool::new_shared(&config, 0);
        assert_eq!(pool.borrow().buf_size(), 8192);
    }

    #[test]
    fn pool_available_tracks_correctly() {
        let config = test_config(4, 4096);
        let pool = FixedBufferPool::new_shared(&config, 0);
        assert_eq!(pool.borrow().available(), 4);
        let _b = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(pool.borrow().available(), 3);
    }

    #[test]
    fn pool_index_offset() {
        let config = test_config(4, 4096);
        let offset = 256u16;
        let pool = FixedBufferPool::new_shared(&config, offset);

        // All acquired indexes should be in [offset..offset+count).
        let b1 = FixedBufferPool::acquire(&pool).unwrap();
        let b2 = FixedBufferPool::acquire(&pool).unwrap();
        assert!(b1.index() >= offset && b1.index() < offset + 4);
        assert!(b2.index() >= offset && b2.index() < offset + 4);
        assert_ne!(b1.index(), b2.index());

        // Release and re-acquire should return the same index.
        let idx = b2.index();
        drop(b2);
        let b3 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(b3.index(), idx);
    }

    #[test]
    fn pool_mmap_auto_acquire_release() {
        let config = BufferConfig {
            fixed_count: 4,
            fixed_buf_size: 4096,
            alignment: 4096,
            huge_pages: HugePages::Auto,
            ..BufferConfig::default()
        };
        let pool = FixedBufferPool::new_shared(&config, 0);
        assert_eq!(pool.borrow().capacity(), 4);

        let mut buf = FixedBufferPool::acquire(&pool).unwrap();
        // Write to the mmap-backed buffer.
        unsafe { buf.as_mut_ptr().write(0xAB) };
        let idx = buf.index();
        drop(buf);

        let buf2 = FixedBufferPool::acquire(&pool).unwrap();
        assert_eq!(buf2.index(), idx);
    }

    #[test]
    fn pool_mmap_iovecs_contiguous() {
        let config = BufferConfig {
            fixed_count: 4,
            fixed_buf_size: 8192,
            alignment: 4096,
            huge_pages: HugePages::Auto,
            ..BufferConfig::default()
        };
        let pool = FixedBufferPool::new_shared(&config, 0);
        let iovecs = pool.borrow().as_iovecs();
        assert_eq!(iovecs.len(), 4);

        // Buffers should be contiguous in memory.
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
        // Enough buffers for >2MB total, proving the Mmap storage path.
        let count = 64;
        let buf_size = 4096;
        let config = BufferConfig {
            fixed_count: count,
            fixed_buf_size: buf_size,
            alignment: 4096,
            huge_pages: HugePages::Auto,
            ..BufferConfig::default()
        };
        let pool = FixedBufferPool::new_shared(&config, 0);

        assert_eq!(pool.borrow().capacity(), count);
        assert_eq!(pool.borrow().available(), count);

        // Acquire and release a buffer.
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

        // Verify contiguous iovecs (proves Mmap storage, not Heap).
        let iovecs = pool.borrow().as_iovecs();
        assert_eq!(iovecs.len(), count);
        for i in 1..count {
            let prev_end = iovecs[i - 1].iov_base as usize + iovecs[i - 1].iov_len;
            assert_eq!(iovecs[i].iov_base as usize, prev_end);
        }
    }
}
