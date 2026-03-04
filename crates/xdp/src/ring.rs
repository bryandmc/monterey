//! XDP ring wrappers — mmap'd producer/consumer rings shared with the kernel.
//!
//! Four rings are used by AF_XDP:
//! - **Fill ring**: app → kernel, empty frame addresses for Rx.
//! - **Rx ring**: kernel → app, received packet descriptors.
//! - **Tx ring**: app → kernel, frames to transmit.
//! - **Completion ring**: kernel → app, transmitted frame addresses returned.
//!
//! Each ring follows the same pattern: mmap'd shared memory with atomic
//! producer/consumer pointers and a descriptor array accessed via mask.

use std::cell::Cell;
use std::sync::atomic::{AtomicU32, Ordering};

/// Raw XDP descriptor — matches `struct xdp_desc` from the kernel.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpDesc {
    /// Byte offset into UMEM of the frame start.
    pub addr: u64,
    /// Packet length in bytes.
    pub len: u32,
    /// Options (currently unused, set to 0).
    pub options: u32,
}

/// Offsets within a ring's mmap'd region (from `getsockopt(XDP_MMAP_OFFSETS)`).
///
/// Matches `struct xdp_ring_offset` from `<linux/if_xdp.h>`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpRingOffset {
    pub producer: u64,
    pub consumer: u64,
    pub desc: u64,
    pub flags: u64,
}

/// All four ring offsets returned by `getsockopt(XDP_MMAP_OFFSETS)`.
///
/// Matches `struct xdp_mmap_offsets` from `<linux/if_xdp.h>`.
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct XdpMmapOffsets {
    pub rx: XdpRingOffset,
    pub tx: XdpRingOffset,
    pub fr: XdpRingOffset, // fill ring
    pub cr: XdpRingOffset, // completion ring
}

// ── Fill Ring ────────────────────────────────────────────────────────────────

/// Fill ring: app writes empty frame UMEM addresses for the kernel to fill
/// with received packets.
pub struct FillRing {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    descs: *mut u64,
    mask: u32,
    size: u32,
    /// Cached producer value to reduce atomic stores.
    cached_prod: Cell<u32>,
}

unsafe impl Send for FillRing {}

impl FillRing {
    /// Create a `FillRing` from mmap'd shared memory pointers.
    ///
    /// # Safety
    /// Pointers must be valid and point to the mmap'd fill ring region.
    pub unsafe fn new(
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        descs: *mut u64,
        size: u32,
    ) -> Self {
        debug_assert!(size.is_power_of_two());
        let prod = (*producer).load(Ordering::Relaxed);
        Self {
            producer,
            consumer,
            descs,
            mask: size - 1,
            size,
            cached_prod: Cell::new(prod),
        }
    }

    /// Submit one frame address to the fill ring.
    ///
    /// Returns `false` if the ring is full.
    #[inline]
    pub fn submit(&self, addr: u64) -> bool {
        self.submit_batch(&[addr]) == 1
    }

    /// Submit multiple frame addresses to the fill ring.
    ///
    /// Returns the number of addresses actually submitted (may be less than
    /// `addrs.len()` if the ring fills up).
    pub fn submit_batch(&self, addrs: &[u64]) -> usize {
        let prod = self.cached_prod.get();
        let cons = unsafe { &*self.consumer }.load(Ordering::Acquire);
        let free = self.size.wrapping_sub(prod.wrapping_sub(cons)) as usize;
        let count = addrs.len().min(free);

        for (i, &addr) in addrs[..count].iter().enumerate() {
            let idx = (prod.wrapping_add(i as u32) & self.mask) as usize;
            unsafe { *self.descs.add(idx) = addr };
        }

        let new_prod = prod.wrapping_add(count as u32);
        self.cached_prod.set(new_prod);
        // Release store: kernel reads descs after seeing updated producer.
        unsafe { &*self.producer }.store(new_prod, Ordering::Release);
        count
    }

    /// Number of entries the kernel hasn't consumed yet.
    pub fn pending(&self) -> u32 {
        let prod = self.cached_prod.get();
        let cons = unsafe { &*self.consumer }.load(Ordering::Acquire);
        prod.wrapping_sub(cons)
    }
}

// ── Completion Ring ──────────────────────────────────────────────────────────

/// Completion ring: kernel returns UMEM addresses of transmitted frames
/// so the app can recycle them.
pub struct CompletionRing {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    descs: *const u64,
    mask: u32,
    /// Cached consumer value to reduce atomic stores.
    cached_cons: Cell<u32>,
}

unsafe impl Send for CompletionRing {}

impl CompletionRing {
    /// Create a `CompletionRing` from mmap'd shared memory pointers.
    ///
    /// # Safety
    /// Pointers must be valid and point to the mmap'd completion ring region.
    pub unsafe fn new(
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        descs: *const u64,
        size: u32,
    ) -> Self {
        debug_assert!(size.is_power_of_two());
        let cons = (*consumer).load(Ordering::Relaxed);
        Self {
            producer,
            consumer,
            descs,
            mask: size - 1,
            cached_cons: Cell::new(cons),
        }
    }

    /// Drain completed frame addresses. Calls `f` with each UMEM address.
    ///
    /// Returns the number of completions consumed.
    pub fn drain<F: FnMut(u64)>(&self, mut f: F) -> u32 {
        let cons = self.cached_cons.get();
        let prod = unsafe { &*self.producer }.load(Ordering::Acquire);
        let count = prod.wrapping_sub(cons);

        for i in 0..count {
            let idx = (cons.wrapping_add(i) & self.mask) as usize;
            let addr = unsafe { *self.descs.add(idx) };
            f(addr);
        }

        if count > 0 {
            let new_cons = cons.wrapping_add(count);
            self.cached_cons.set(new_cons);
            unsafe { &*self.consumer }.store(new_cons, Ordering::Release);
        }
        count
    }
}

// ── Rx Ring ──────────────────────────────────────────────────────────────────

/// Rx ring: kernel writes received packet descriptors (addr + len) for
/// the app to consume.
pub struct RxRing {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    descs: *const XdpDesc,
    mask: u32,
    /// Cached consumer value to reduce atomic stores.
    cached_cons: Cell<u32>,
}

unsafe impl Send for RxRing {}

impl RxRing {
    /// Create an `RxRing` from mmap'd shared memory pointers.
    ///
    /// # Safety
    /// Pointers must be valid and point to the mmap'd Rx ring region.
    pub unsafe fn new(
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        descs: *const XdpDesc,
        size: u32,
    ) -> Self {
        debug_assert!(size.is_power_of_two());
        let cons = (*consumer).load(Ordering::Relaxed);
        Self {
            producer,
            consumer,
            descs,
            mask: size - 1,
            cached_cons: Cell::new(cons),
        }
    }

    /// Drain received packets. Calls `f` with each descriptor.
    ///
    /// Returns the number of packets consumed.
    pub fn drain<F: FnMut(XdpDesc)>(&self, mut f: F) -> u32 {
        let cons = self.cached_cons.get();
        let prod = unsafe { &*self.producer }.load(Ordering::Acquire);
        let count = prod.wrapping_sub(cons);

        for i in 0..count {
            let idx = (cons.wrapping_add(i) & self.mask) as usize;
            let desc = unsafe { *self.descs.add(idx) };
            f(desc);
        }

        if count > 0 {
            let new_cons = cons.wrapping_add(count);
            self.cached_cons.set(new_cons);
            unsafe { &*self.consumer }.store(new_cons, Ordering::Release);
        }
        count
    }

    /// Number of packets available to consume.
    pub fn available(&self) -> u32 {
        let cons = self.cached_cons.get();
        let prod = unsafe { &*self.producer }.load(Ordering::Acquire);
        prod.wrapping_sub(cons)
    }
}

// ── Tx Ring ──────────────────────────────────────────────────────────────────

/// Tx ring: app writes packet descriptors for the kernel to transmit.
pub struct TxRing {
    producer: *const AtomicU32,
    consumer: *const AtomicU32,
    descs: *mut XdpDesc,
    mask: u32,
    size: u32,
    /// Cached producer value to reduce atomic stores.
    cached_prod: Cell<u32>,
}

unsafe impl Send for TxRing {}

impl TxRing {
    /// Create a `TxRing` from mmap'd shared memory pointers.
    ///
    /// # Safety
    /// Pointers must be valid and point to the mmap'd Tx ring region.
    pub unsafe fn new(
        producer: *const AtomicU32,
        consumer: *const AtomicU32,
        descs: *mut XdpDesc,
        size: u32,
    ) -> Self {
        debug_assert!(size.is_power_of_two());
        let prod = (*producer).load(Ordering::Relaxed);
        Self {
            producer,
            consumer,
            descs,
            mask: size - 1,
            size,
            cached_prod: Cell::new(prod),
        }
    }

    /// Submit one packet for transmission.
    ///
    /// Returns `false` if the ring is full.
    #[inline]
    pub fn submit(&self, desc: XdpDesc) -> bool {
        let prod = self.cached_prod.get();
        let cons = unsafe { &*self.consumer }.load(Ordering::Acquire);
        if prod.wrapping_sub(cons) >= self.size {
            return false;
        }

        let idx = (prod & self.mask) as usize;
        unsafe { *self.descs.add(idx) = desc };

        let new_prod = prod.wrapping_add(1);
        self.cached_prod.set(new_prod);
        unsafe { &*self.producer }.store(new_prod, Ordering::Release);
        true
    }

    /// Number of free slots in the Tx ring.
    pub fn free_slots(&self) -> u32 {
        let prod = self.cached_prod.get();
        let cons = unsafe { &*self.consumer }.load(Ordering::Acquire);
        self.size.wrapping_sub(prod.wrapping_sub(cons))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicU32;

    // Helper to create a mock ring in regular memory for testing.
    struct MockFillRing {
        producer: AtomicU32,
        consumer: AtomicU32,
        descs: Vec<u64>,
    }

    impl MockFillRing {
        fn new(size: u32) -> Self {
            Self {
                producer: AtomicU32::new(0),
                consumer: AtomicU32::new(0),
                descs: vec![0u64; size as usize],
            }
        }

        fn as_fill_ring(&mut self) -> FillRing {
            unsafe {
                FillRing::new(
                    &self.producer as *const AtomicU32,
                    &self.consumer as *const AtomicU32,
                    self.descs.as_mut_ptr(),
                    self.descs.len() as u32,
                )
            }
        }
    }

    #[test]
    fn fill_ring_submit() {
        let mut mock = MockFillRing::new(4);
        let ring = mock.as_fill_ring();

        assert!(ring.submit(0x1000));
        assert!(ring.submit(0x2000));
        assert_eq!(ring.pending(), 2);
    }

    #[test]
    fn fill_ring_full() {
        let mut mock = MockFillRing::new(4);
        let ring = mock.as_fill_ring();

        for i in 0..4 {
            assert!(ring.submit(i * 0x1000));
        }
        // Ring is full.
        assert!(!ring.submit(0x9000));
        assert_eq!(ring.pending(), 4);
    }

    #[test]
    fn fill_ring_batch() {
        let mut mock = MockFillRing::new(8);
        let ring = mock.as_fill_ring();

        let addrs: Vec<u64> = (0..6).map(|i| i * 0x1000).collect();
        assert_eq!(ring.submit_batch(&addrs), 6);
        assert_eq!(ring.pending(), 6);

        // Only 2 slots left.
        let more: Vec<u64> = (0..4).map(|i| (i + 10) * 0x1000).collect();
        assert_eq!(ring.submit_batch(&more), 2);
        assert_eq!(ring.pending(), 8);
    }

    struct MockRxRing {
        producer: AtomicU32,
        consumer: AtomicU32,
        descs: Vec<XdpDesc>,
    }

    impl MockRxRing {
        fn new(size: u32) -> Self {
            Self {
                producer: AtomicU32::new(0),
                consumer: AtomicU32::new(0),
                descs: vec![XdpDesc::default(); size as usize],
            }
        }

        fn push(&mut self, desc: XdpDesc) {
            let prod = self.producer.load(Ordering::Relaxed);
            let mask = self.descs.len() as u32 - 1;
            self.descs[(prod & mask) as usize] = desc;
            self.producer.store(prod.wrapping_add(1), Ordering::Release);
        }

        fn as_rx_ring(&self) -> RxRing {
            unsafe {
                RxRing::new(
                    &self.producer as *const AtomicU32,
                    &self.consumer as *const AtomicU32,
                    self.descs.as_ptr(),
                    self.descs.len() as u32,
                )
            }
        }
    }

    #[test]
    fn rx_ring_drain() {
        let mut mock = MockRxRing::new(4);
        mock.push(XdpDesc {
            addr: 0x1000,
            len: 64,
            options: 0,
        });
        mock.push(XdpDesc {
            addr: 0x2000,
            len: 128,
            options: 0,
        });

        let ring = mock.as_rx_ring();
        assert_eq!(ring.available(), 2);

        let mut received = Vec::new();
        let count = ring.drain(|desc| received.push(desc));
        assert_eq!(count, 2);
        assert_eq!(received[0].addr, 0x1000);
        assert_eq!(received[1].len, 128);
        assert_eq!(ring.available(), 0);
    }

    struct MockTxRing {
        producer: AtomicU32,
        consumer: AtomicU32,
        descs: Vec<XdpDesc>,
    }

    impl MockTxRing {
        fn new(size: u32) -> Self {
            Self {
                producer: AtomicU32::new(0),
                consumer: AtomicU32::new(0),
                descs: vec![XdpDesc::default(); size as usize],
            }
        }

        fn as_tx_ring(&mut self) -> TxRing {
            unsafe {
                TxRing::new(
                    &self.producer as *const AtomicU32,
                    &self.consumer as *const AtomicU32,
                    self.descs.as_mut_ptr(),
                    self.descs.len() as u32,
                )
            }
        }
    }

    #[test]
    fn tx_ring_submit() {
        let mut mock = MockTxRing::new(4);
        let ring = mock.as_tx_ring();

        assert!(ring.submit(XdpDesc {
            addr: 0x1000,
            len: 64,
            options: 0
        }));
        assert_eq!(ring.free_slots(), 3);
    }

    #[test]
    fn tx_ring_full() {
        let mut mock = MockTxRing::new(2);
        let ring = mock.as_tx_ring();

        assert!(ring.submit(XdpDesc {
            addr: 0x1000,
            len: 64,
            options: 0
        }));
        assert!(ring.submit(XdpDesc {
            addr: 0x2000,
            len: 64,
            options: 0
        }));
        assert!(!ring.submit(XdpDesc {
            addr: 0x3000,
            len: 64,
            options: 0
        }));
        assert_eq!(ring.free_slots(), 0);
    }

    struct MockCompletionRing {
        producer: AtomicU32,
        consumer: AtomicU32,
        descs: Vec<u64>,
    }

    impl MockCompletionRing {
        fn new(size: u32) -> Self {
            Self {
                producer: AtomicU32::new(0),
                consumer: AtomicU32::new(0),
                descs: vec![0u64; size as usize],
            }
        }

        fn push(&mut self, addr: u64) {
            let prod = self.producer.load(Ordering::Relaxed);
            let mask = self.descs.len() as u32 - 1;
            self.descs[(prod & mask) as usize] = addr;
            self.producer.store(prod.wrapping_add(1), Ordering::Release);
        }

        fn as_completion_ring(&self) -> CompletionRing {
            unsafe {
                CompletionRing::new(
                    &self.producer as *const AtomicU32,
                    &self.consumer as *const AtomicU32,
                    self.descs.as_ptr(),
                    self.descs.len() as u32,
                )
            }
        }
    }

    #[test]
    fn completion_ring_drain() {
        let mut mock = MockCompletionRing::new(4);
        mock.push(0x1000);
        mock.push(0x2000);

        let ring = mock.as_completion_ring();
        let mut addrs = Vec::new();
        let count = ring.drain(|addr| addrs.push(addr));
        assert_eq!(count, 2);
        assert_eq!(addrs, vec![0x1000, 0x2000]);

        // Drain again — should be empty.
        let count = ring.drain(|_| {});
        assert_eq!(count, 0);
    }
}
