//! Default fixed buffer pool implementation.
//!
//! A flat array of equal-sized, aligned buffers with a stack-based free list.
//! O(1) acquire and release. Buffers are assigned global indexes starting at
//! `index_offset` so they can coexist with the provided ring's buffer indexes
//! in a single `IORING_REGISTER_BUFFERS` table.

use std::rc::Rc;
use std::cell::RefCell;

use crate::aligned::AlignedBuffer;
use crate::pool::{BufferPool, OwnedBuf, SharedBufferPool, acquire_buf};
use crate::BufferConfig;

/// Default buffer pool: fixed-size, aligned, kernel-registered buffers.
pub struct FixedBufferPool {
    buffers: Vec<AlignedBuffer>,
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
        let buffers: Vec<_> = (0..config.fixed_count)
            .map(|_| AlignedBuffer::alloc(config.fixed_buf_size, config.alignment))
            .collect();
        let free_stack = (index_offset..index_offset + config.fixed_count as u16)
            .rev()
            .collect();
        Rc::new(RefCell::new(Self {
            buffers,
            free_stack,
            buf_size: config.fixed_buf_size,
            index_offset,
        }))
    }

    /// Convenience: acquire an `OwnedBuf` from a shared `FixedBufferPool`.
    pub fn acquire(pool: &Rc<RefCell<Self>>) -> Option<OwnedBuf> {
        let shared: SharedBufferPool = pool.clone();
        acquire_buf(&shared)
    }
}

impl BufferPool for FixedBufferPool {
    fn try_acquire_raw(&mut self) -> Option<(u16, *mut u8, usize)> {
        let index = self.free_stack.pop()?;
        let local = (index - self.index_offset) as usize;
        let b = &self.buffers[local];
        Some((index, b.ptr, b.len))
    }

    fn release(&mut self, index: u16) {
        debug_assert!(
            index >= self.index_offset
                && (index - self.index_offset) < self.buffers.len() as u16,
            "release index {index} out of range [{}, {})",
            self.index_offset,
            self.index_offset + self.buffers.len() as u16,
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
        self.buffers.len()
    }

    fn as_iovecs(&self) -> Vec<libc::iovec> {
        self.buffers
            .iter()
            .map(|b| libc::iovec {
                iov_base: b.ptr as *mut libc::c_void,
                iov_len: b.len,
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
}
