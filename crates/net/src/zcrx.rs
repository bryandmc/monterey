//! Zero-copy receive (`IORING_OP_RECV_ZC`).
//!
//! Requires hardware with header/data split support and dedicated Rx queues.
//! Available since Linux 6.15+.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use io_uring::types::{
    io_uring_region_desc, io_uring_zcrx_area_reg, io_uring_zcrx_ifq_reg, io_uring_zcrx_rqe,
    IORING_MEM_REGION_TYPE_USER, IORING_ZCRX_AREA_MASK,
};

use monterey_buffers::{aligned::mmap_anonymous, HugePages};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::MultiCompletion;

/// Configuration for zero-copy receive.
pub struct ZcRxConfig {
    /// Network interface name (e.g., "eth0").
    pub interface: String,

    /// Hardware Rx queue index to use for ZC Rx.
    /// Must be configured for header/data split and flow-steered.
    pub hw_rx_queue: u32,

    /// Size of the userspace receive area in bytes.
    /// Default: 16 MiB. Must be page-aligned.
    pub area_size: usize,

    /// Number of entries in the refill ring.
    /// Default: 4096.
    pub refill_ring_entries: u32,

    /// Huge page policy for the receive area. Default: `Auto`.
    pub huge_pages: HugePages,
}

impl Default for ZcRxConfig {
    fn default() -> Self {
        Self {
            interface: String::new(),
            hw_rx_queue: 0,
            area_size: 16 * 1024 * 1024,
            refill_ring_entries: 4096,
            huge_pages: HugePages::Auto,
        }
    }
}

/// A registered ZC Rx interface queue.
///
/// Created during core init, used for the lifetime of the connection(s).
/// Owns the receive area and refill ring mmap'd memory.
pub struct ZcRxIfq {
    area_ptr: *mut u8,
    area_size: usize,
    area_token: u64,
    refill_ring_ptr: *mut u8,
    refill_ring_size: usize,
    refill_head: *const AtomicU32,
    refill_tail: *const AtomicU32,
    refill_mask: u32,
    refill_rqes: *mut io_uring_zcrx_rqe,
    zcrx_id: u32,
}

// SAFETY: ZcRxIfq owns its memory regions and is bound to one core.
// The Send impl is needed for the runtime to move the IFQ to the core thread
// during initialization (before the event loop starts).
unsafe impl Send for ZcRxIfq {}

impl ZcRxIfq {
    /// Register a ZC Rx interface queue on the main ring.
    ///
    /// Registers the IFQ and mmaps the refill ring using the main ring's fd.
    /// The main ring already uses 32-byte CQEs, so ZC RX completions (which
    /// carry `big_cqe[0]`) are dispatched through the normal completion path.
    ///
    /// # Errors
    /// Returns an error if the hardware doesn't support header/data split,
    /// the interface doesn't exist, or ZC Rx is not available on this kernel.
    pub fn register(
        reactor: &mut monterey_reactor::Reactor,
        config: &ZcRxConfig,
    ) -> io::Result<Self> {
        // 1. Resolve interface name to index.
        let ifname = std::ffi::CString::new(config.interface.as_bytes())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "interface name contains null byte"))?;
        let if_idx = unsafe { libc::if_nametoindex(ifname.as_ptr()) };
        if if_idx == 0 {
            return Err(io::Error::last_os_error());
        }

        // 2. Allocate the receive area (page-aligned, anonymous).
        //    Uses mmap_anonymous which always includes MAP_POPULATE (fixes
        //    latent NUMA locality bug) and supports huge pages.
        let (area_ptr, area_mmap_len) = mmap_anonymous(config.area_size, config.huge_pages)?;
        // 3. Set up kernel registration structs.
        let mut area_reg = io_uring_zcrx_area_reg {
            addr: area_ptr as u64,
            len: config.area_size as u64,
            ..Default::default()
        };

        let mut region_desc = io_uring_region_desc {
            flags: IORING_MEM_REGION_TYPE_USER,
            ..Default::default()
        };

        let ifq_reg = io_uring_zcrx_ifq_reg {
            if_idx,
            if_rxq: config.hw_rx_queue,
            rq_entries: config.refill_ring_entries,
            area_ptr: &mut area_reg as *mut _ as u64,
            region_ptr: &mut region_desc as *mut _ as u64,
            ..Default::default()
        };

        // 4. Register IFQ on the main ring.
        // SAFETY: register_ifq passes the struct to the kernel via io_uring_register(2).
        // The kernel writes back to ifq_reg (offsets, zcrx_id), area_reg (rq_area_token),
        // and region_desc (mmap_offset, size) through the pointers in the structs.
        reactor.register_ifq(&ifq_reg).inspect_err(|_| {
            unsafe { libc::munmap(area_ptr as *mut libc::c_void, area_mmap_len); }
        })?;

        // Read kernel-filled output fields.
        // SAFETY: The kernel wrote these through raw pointers during register_ifq.
        // We use read_volatile to ensure the compiler doesn't elide these reads
        // (the structs were passed indirectly and the compiler may not realize
        // the syscall modified them).
        let zcrx_id = unsafe { std::ptr::read_volatile(&ifq_reg.zcrx_id) };
        let area_token = unsafe { std::ptr::read_volatile(&area_reg.rq_area_token) };
        let mmap_offset = unsafe { std::ptr::read_volatile(&region_desc.mmap_offset) };
        let mmap_size = unsafe { std::ptr::read_volatile(&region_desc.size) };
        let off_head = unsafe { std::ptr::read_volatile(&ifq_reg.offsets.head) };
        let off_tail = unsafe { std::ptr::read_volatile(&ifq_reg.offsets.tail) };
        let off_rqes = unsafe { std::ptr::read_volatile(&ifq_reg.offsets.rqes) };

        // 5. mmap the refill ring using the main ring's fd.
        let ring_fd = reactor.ring_fd();
        let refill_ring_size = mmap_size as usize;
        let refill_ring_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                refill_ring_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED | libc::MAP_POPULATE,
                ring_fd,
                mmap_offset as i64,
            )
        };
        if refill_ring_ptr == libc::MAP_FAILED {
            unsafe { libc::munmap(area_ptr as *mut libc::c_void, area_mmap_len); }
            return Err(io::Error::last_os_error());
        }
        let refill_ring_ptr = refill_ring_ptr as *mut u8;

        // 6. Extract refill ring pointers from mmap'd base + kernel-provided offsets.
        //    The kernel wrote these offsets during register_ifq; validate they
        //    fall within the mmap'd region (defends against kernel bugs / compat issues).
        debug_assert!(
            (off_head as usize) + std::mem::size_of::<AtomicU32>() <= refill_ring_size,
            "refill head offset {off_head} out of mmap bounds ({refill_ring_size})",
        );
        debug_assert!(
            (off_tail as usize) + std::mem::size_of::<AtomicU32>() <= refill_ring_size,
            "refill tail offset {off_tail} out of mmap bounds ({refill_ring_size})",
        );
        debug_assert!(
            (off_rqes as usize) < refill_ring_size,
            "refill rqes offset {off_rqes} out of mmap bounds ({refill_ring_size})",
        );
        // SAFETY: offsets come from the kernel's register_ifq output and point
        // within the mmap'd refill ring region.
        let refill_head = unsafe { refill_ring_ptr.add(off_head as usize) as *const AtomicU32 };
        let refill_tail = unsafe { refill_ring_ptr.add(off_tail as usize) as *const AtomicU32 };
        let refill_rqes = unsafe { refill_ring_ptr.add(off_rqes as usize) as *mut io_uring_zcrx_rqe };

        Ok(Self {
            area_ptr,
            area_size: area_mmap_len,
            area_token,
            refill_ring_ptr,
            refill_ring_size,
            refill_head,
            refill_tail,
            refill_mask: config.refill_ring_entries - 1,
            refill_rqes,
            zcrx_id,
        })
    }

    /// Return a consumed buffer to the kernel for reuse via the refill ring.
    pub(crate) fn refill(&self, area_offset: u64, len: usize) {
        // SAFETY: refill_head and refill_tail point into the mmap'd refill ring.
        let head = unsafe { &*self.refill_head }.load(Ordering::Acquire);
        let tail = unsafe { &*self.refill_tail }.load(Ordering::Relaxed);

        // Ring full — cannot refill until the kernel consumes entries.
        if tail.wrapping_sub(head) > self.refill_mask {
            return;
        }

        let index = (tail & self.refill_mask) as usize;
        // SAFETY: refill_rqes points to a valid ring mapped by the kernel.
        unsafe {
            let rqe = &mut *self.refill_rqes.add(index);
            rqe.off = area_offset | self.area_token;
            rqe.len = len as u32;
        }
        unsafe { &*self.refill_tail }.store(tail.wrapping_add(1), Ordering::Release);
    }

    /// Returns the ZC RX IFQ ID (for use in RecvZc SQEs).
    pub fn zcrx_id(&self) -> u32 {
        self.zcrx_id
    }
}

impl Drop for ZcRxIfq {
    fn drop(&mut self) {
        unsafe {
            if !self.refill_ring_ptr.is_null() {
                libc::munmap(
                    self.refill_ring_ptr as *mut libc::c_void,
                    self.refill_ring_size,
                );
            }
            if !self.area_ptr.is_null() {
                libc::munmap(self.area_ptr as *mut libc::c_void, self.area_size);
            }
        }
    }
}

/// A reference to data received via zero-copy.
///
/// The underlying buffer is in the ZC Rx area and must be returned
/// to the kernel via the refill ring when the application is done.
pub struct ZcRxBuf {
    ifq: *const ZcRxIfq,
    data: *const u8,
    len: usize,
    area_offset: u64,
}

impl ZcRxBuf {
    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: data is valid for `len` bytes, owned by the ZC Rx area.
        unsafe { std::slice::from_raw_parts(self.data, self.len) }
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for ZcRxBuf {
    fn drop(&mut self) {
        // Return buffer to kernel via refill ring.
        unsafe { (*self.ifq).refill(self.area_offset, self.len) };
    }
}

/// A stream of zero-copy receive buffers from a multishot ZC Rx operation.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on the main ring when dropped
/// (handled by `MultiCompletion`).
pub struct ZcRxStream {
    _fd: FixedFd,
    ifq: *const ZcRxIfq,
    multi: MultiCompletion,
}

impl ZcRxStream {
    /// Poll for the next zero-copy receive buffer.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ZcRxBuf>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(
                        io::Error::from_raw_os_error(-raw.result),
                    )));
                }

                // big_cqe[0] carries io_uring_zcrx_cqe.off:
                //   bits 63-48: area token (masked by IORING_ZCRX_AREA_MASK)
                //   bits 47-0:  area offset within the receive area
                let off = raw.big_cqe[0];
                let area_offset = off & !IORING_ZCRX_AREA_MASK;

                let ifq = unsafe { &*self.ifq };
                debug_assert!(
                    (area_offset as usize) + (raw.result as usize) <= ifq.area_size,
                    "ZC Rx area_offset {} + len {} exceeds area_size {}",
                    area_offset, raw.result, ifq.area_size,
                );
                // SAFETY: area_offset comes from the kernel CQE and points
                // within the mmap'd receive area.
                let data = unsafe { ifq.area_ptr.add(area_offset as usize) as *const u8 };

                Poll::Ready(Some(Ok(ZcRxBuf {
                    ifq: self.ifq,
                    data,
                    len: raw.result as usize,
                    area_offset,
                })))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Start a multishot zero-copy receive on a socket.
///
/// Submits an `IORING_OP_RECV_ZC` SQE (always multishot) to the main ring.
/// Returns a stream that yields `ZcRxBuf` per incoming data chunk.
/// The socket must be connected to a flow steered to the IFQ's Rx queue.
pub fn recv_zc(fd: FixedFd, ifq: &ZcRxIfq) -> ZcRxStream {
    let (user_data, slot_id) = CURRENT_REACTOR.with(|r| {
        let guard = r.borrow();
        let reactor = guard.as_ref().expect("recv_zc: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvZc::new(
            io_uring::types::Fixed(fd.index()),
            u32::MAX,
        )
        .ifq(ifq.zcrx_id())
        .build()
        .user_data(ud);

        drop(guard);
        r.borrow_mut().as_mut().unwrap().push_sqe(sqe);
        (ud, slot_id)
    });

    ZcRxStream {
        _fd: fd,
        ifq: ifq as *const ZcRxIfq,
        multi: MultiCompletion::new(slot_id, user_data),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::ManuallyDrop;
    use std::task::{RawWaker, RawWakerVTable, Waker};

    use io_uring::types::IORING_ZCRX_AREA_SHIFT;
    use monterey_reactor::{CompletionSlab, RawCqe, SlotId};

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    struct TestRing {
        head: AtomicU32,
        tail: AtomicU32,
        rqes: Vec<io_uring_zcrx_rqe>,
    }

    impl TestRing {
        fn new(entries: u32) -> Self {
            Self {
                head: AtomicU32::new(0),
                tail: AtomicU32::new(0),
                rqes: (0..entries)
                    .map(|_| io_uring_zcrx_rqe {
                        off: 0,
                        len: 0,
                        __pad: 0,
                    })
                    .collect(),
            }
        }
    }

    impl ZcRxIfq {
        /// Build a test IFQ backed by heap memory.
        ///
        /// The caller must wrap the result in `ManuallyDrop` to prevent
        /// `Drop` from calling `munmap` on heap-allocated memory.
        fn test_new(area: &mut Vec<u8>, ring: &mut TestRing, token: u64) -> Self {
            let entries = ring.rqes.len() as u32;
            Self {
                area_ptr: area.as_mut_ptr(),
                area_size: area.len(),
                area_token: token << IORING_ZCRX_AREA_SHIFT,
                refill_ring_ptr: std::ptr::null_mut(),
                refill_ring_size: 0,
                refill_head: &ring.head as *const AtomicU32,
                refill_tail: &ring.tail as *const AtomicU32,
                refill_mask: entries - 1,
                refill_rqes: ring.rqes.as_mut_ptr(),
                zcrx_id: 0,
            }
        }
    }

    /// Test helper: wraps a CompletionSlab with a multi-shot slot for ZcRxStream tests.
    struct TestMultiSlot {
        slab: CompletionSlab,
        slot_id: SlotId,
    }

    impl TestMultiSlot {
        fn new() -> Self {
            let slab = CompletionSlab::new(16);
            let slot_id = slab.alloc_multi();
            Self { slab, slot_id }
        }

        fn push(&self, cqe: RawCqe) {
            self.slab.store_cqe(self.slot_id, &cqe, true);
        }

        fn mark_done(&self) {
            // Push a sentinel CQE with more=false to signal completion.
            // We use a zero-result CQE; the stream will see it as a final item.
            // Actually, mark_done should set `done` without pushing a CQE.
            // We can do this by storing a CQE with more=false, but that adds
            // an extra CQE. Instead, let's directly access the slab.
            // The slab's done flag is set by store_cqe with more=false,
            // so we push a dummy and the test ignores it. But for a cleaner
            // approach, let's just set done via a no-data CQE with more=false.
            let dummy = RawCqe { user_data: 0, result: 0, flags: 0, big_cqe: [0, 0] };
            self.slab.store_cqe(self.slot_id, &dummy, false);
        }

        fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Option<RawCqe>> {
            self.slab.poll_multi(self.slot_id, cx)
        }
    }

    // ── Refill ring tests ───────────────────────────────────────────────────

    #[test]
    fn refill_populates_rqe() {
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(4);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 1));

        ifq.refill(128, 256);

        let expected_token = 1u64 << IORING_ZCRX_AREA_SHIFT;
        assert_eq!(ring.rqes[0].off, 128 | expected_token);
        assert_eq!(ring.rqes[0].len, 256);
    }

    #[test]
    fn refill_advances_tail() {
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(4);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        assert_eq!(ring.tail.load(Ordering::Relaxed), 0);
        ifq.refill(0, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), 1);
        ifq.refill(64, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), 2);
    }

    #[test]
    fn refill_index_wraps_around_mask() {
        let entries = 4u32;
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(entries);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        // Fill all 4 entries (head=0, capacity=4).
        for i in 0..entries {
            ifq.refill(i as u64 * 64, 64);
        }
        assert_eq!(ring.tail.load(Ordering::Relaxed), entries);

        // Drain all (simulate kernel consuming).
        ring.head.store(entries, Ordering::Release);

        // Next refill: tail=4, index = 4 & 3 = 0 (wrapped).
        ifq.refill(999, 32);
        assert_eq!(ring.rqes[0].off, 999);
        assert_eq!(ring.rqes[0].len, 32);
        assert_eq!(ring.tail.load(Ordering::Relaxed), entries + 1);
    }

    #[test]
    fn refill_ring_full_is_noop() {
        let entries = 4u32;
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(entries);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        // Fill to capacity.
        for _ in 0..entries {
            ifq.refill(0, 64);
        }
        let tail_after_fill = ring.tail.load(Ordering::Relaxed);
        assert_eq!(tail_after_fill, entries);

        // Next refill is a no-op.
        ifq.refill(0, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), tail_after_fill);
    }

    #[test]
    fn refill_resumes_after_head_advance() {
        let entries = 4u32;
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(entries);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        // Fill to capacity.
        for _ in 0..entries {
            ifq.refill(0, 64);
        }

        // Advance head by 2 (kernel consumed 2).
        ring.head.store(2, Ordering::Release);

        // Can refill 2 more.
        ifq.refill(100, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), entries + 1);
        ifq.refill(200, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), entries + 2);

        // Full again.
        ifq.refill(300, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), entries + 2);
    }

    #[test]
    fn refill_u32_wraparound() {
        let entries = 4u32;
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(entries);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        // Set near u32::MAX.
        let start = u32::MAX - 1;
        ring.head.store(start, Ordering::Release);
        ring.tail.store(start, Ordering::Release);

        // Fill 4 entries (wraps past u32::MAX).
        for i in 0..entries {
            ifq.refill(i as u64 * 100, 64);
        }
        let expected_tail = start.wrapping_add(entries);
        assert_eq!(ring.tail.load(Ordering::Relaxed), expected_tail);

        // Full — refill is no-op.
        ifq.refill(0, 64);
        assert_eq!(ring.tail.load(Ordering::Relaxed), expected_tail);

        // Advance head past wrap point, refill succeeds.
        ring.head.store(start.wrapping_add(2), Ordering::Release);
        ifq.refill(0, 64);
        assert_eq!(
            ring.tail.load(Ordering::Relaxed),
            expected_tail.wrapping_add(1)
        );
    }

    #[test]
    fn refill_batch_fill_drain_cycles() {
        let entries = 8u32;
        let mut area = vec![0u8; 65536];
        let mut ring = TestRing::new(entries);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        for _cycle in 0..100u32 {
            // Fill to capacity.
            for i in 0..entries {
                ifq.refill(i as u64 * 100, 64);
            }
            let tail = ring.tail.load(Ordering::Relaxed);
            // Full — extra refill is no-op.
            ifq.refill(0, 64);
            assert_eq!(ring.tail.load(Ordering::Relaxed), tail);

            // Drain all (kernel consumed everything).
            ring.head.store(tail, Ordering::Release);
        }
        assert_eq!(ring.tail.load(Ordering::Relaxed), 100 * entries);
    }

    // ── CQE parsing tests ──────────────────────────────────────────────────

    #[test]
    fn poll_next_extracts_area_offset() {
        let mut area = vec![0u8; 4096];
        area[128..132].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let mut ring = TestRing::new(4);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 1));
        let test_slot = TestMultiSlot::new();

        let area_offset = 128u64;
        let token = 1u64 << IORING_ZCRX_AREA_SHIFT;
        test_slot.push(RawCqe {
            user_data: 0,
            result: 4,
            flags: 0,
            big_cqe: [area_offset | token, 0],
        });

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Poll directly through the slab to test CQE parsing.
        match test_slot.poll_next(&mut cx) {
            Poll::Ready(Some(raw)) => {
                assert!(raw.result >= 0);
                let off = raw.big_cqe[0];
                let parsed_offset = off & !IORING_ZCRX_AREA_MASK;
                assert_eq!(parsed_offset, area_offset);
                assert_eq!(raw.result as usize, 4);

                // Verify data pointer.
                let data = unsafe { ifq.area_ptr.add(parsed_offset as usize) };
                let slice = unsafe { std::slice::from_raw_parts(data, raw.result as usize) };
                assert_eq!(slice, &[0xDE, 0xAD, 0xBE, 0xEF]);
            }
            other => panic!("expected Ready(Some), got {:?}", other),
        }
    }

    #[test]
    fn poll_next_error_result() {
        let test_slot = TestMultiSlot::new();

        test_slot.push(RawCqe {
            user_data: 0,
            result: -libc::ECONNRESET,
            flags: 0,
            big_cqe: [0, 0],
        });

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        match test_slot.poll_next(&mut cx) {
            Poll::Ready(Some(raw)) => {
                assert!(raw.result < 0);
                assert_eq!(-raw.result, libc::ECONNRESET);
            }
            other => panic!("expected Ready(Some), got {:?}", other),
        }
    }

    #[test]
    fn poll_next_stream_ends_on_done() {
        let test_slot = TestMultiSlot::new();

        test_slot.mark_done();

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Consume the dummy CQE from mark_done.
        match test_slot.poll_next(&mut cx) {
            Poll::Ready(Some(_)) => {} // dummy CQE, ignore
            other => panic!("expected Ready(Some(dummy)), got {:?}", other),
        }
        // Now stream should end.
        match test_slot.poll_next(&mut cx) {
            Poll::Ready(None) => {}
            other => panic!("expected Ready(None), got {:?}", other),
        }
    }

    #[test]
    fn poll_next_multiple_cqes() {
        let test_slot = TestMultiSlot::new();

        for i in 0..3u64 {
            test_slot.push(RawCqe {
                user_data: 0,
                result: 32,
                flags: 0,
                big_cqe: [i * 100, 0],
            });
        }

        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        for i in 0..3u64 {
            match test_slot.poll_next(&mut cx) {
                Poll::Ready(Some(raw)) => {
                    assert_eq!(raw.big_cqe[0], i * 100);
                    assert_eq!(raw.result, 32);
                }
                other => panic!("expected Ready(Some) at {i}, got {:?}", other),
            }
        }

        // No more CQEs — should pend.
        assert!(matches!(test_slot.poll_next(&mut cx), Poll::Pending));
    }

    // ── ZcRxBuf lifecycle tests ─────────────────────────────────────────────

    #[test]
    fn zcrx_buf_as_slice() {
        let mut area = vec![0u8; 4096];
        area[256..260].copy_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        let mut ring = TestRing::new(4);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 0));

        let buf = ZcRxBuf {
            ifq: &*ifq as *const ZcRxIfq,
            data: unsafe { ifq.area_ptr.add(256) },
            len: 4,
            area_offset: 256,
        };

        assert_eq!(buf.as_slice(), &[0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(buf.len(), 4);
        assert!(!buf.is_empty());
    }

    #[test]
    fn zcrx_buf_drop_refills_ring() {
        let mut area = vec![0u8; 4096];
        let mut ring = TestRing::new(4);
        let ifq = ManuallyDrop::new(ZcRxIfq::test_new(&mut area, &mut ring, 2));

        let buf = ZcRxBuf {
            ifq: &*ifq as *const ZcRxIfq,
            data: unsafe { ifq.area_ptr.add(512) },
            len: 128,
            area_offset: 512,
        };

        assert_eq!(ring.tail.load(Ordering::Relaxed), 0);
        drop(buf);
        assert_eq!(ring.tail.load(Ordering::Relaxed), 1);

        let expected_token = 2u64 << IORING_ZCRX_AREA_SHIFT;
        assert_eq!(ring.rqes[0].off, 512 | expected_token);
        assert_eq!(ring.rqes[0].len, 128);
    }
}
