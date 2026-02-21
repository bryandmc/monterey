//! Zero-copy receive (`IORING_OP_RECV_ZC`).
//!
//! Requires hardware with header/data split support and dedicated Rx queues.
//! Available since Linux 6.15+.

use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};

use io_uring::types::{
    io_uring_region_desc, io_uring_zcrx_area_reg, io_uring_zcrx_ifq_reg, io_uring_zcrx_rqe,
    IORING_MEM_REGION_TYPE_USER, IORING_ZCRX_AREA_MASK,
};

use monterey_reactor::{FixedFd, MultiShotSlot, CURRENT_REACTOR};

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
}

impl Default for ZcRxConfig {
    fn default() -> Self {
        Self {
            interface: String::new(),
            hw_rx_queue: 0,
            area_size: 16 * 1024 * 1024,
            refill_ring_entries: 4096,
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
        let area_ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                config.area_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if area_ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let area_ptr = area_ptr as *mut u8;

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
        reactor.register_ifq(&ifq_reg).map_err(|e| {
            unsafe { libc::munmap(area_ptr as *mut libc::c_void, config.area_size); }
            e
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
            unsafe { libc::munmap(area_ptr as *mut libc::c_void, config.area_size); }
            return Err(io::Error::last_os_error());
        }
        let refill_ring_ptr = refill_ring_ptr as *mut u8;

        // 6. Extract refill ring pointers from mmap'd base + kernel-provided offsets.
        let refill_head = unsafe { refill_ring_ptr.add(off_head as usize) as *const AtomicU32 };
        let refill_tail = unsafe { refill_ring_ptr.add(off_tail as usize) as *const AtomicU32 };
        let refill_rqes = unsafe { refill_ring_ptr.add(off_rqes as usize) as *mut io_uring_zcrx_rqe };

        Ok(Self {
            area_ptr,
            area_size: config.area_size,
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
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on the main ring when dropped.
pub struct ZcRxStream {
    _fd: FixedFd,
    user_data: u64,
    ifq: *const ZcRxIfq,
    slot: Rc<MultiShotSlot>,
}

impl ZcRxStream {
    /// Poll for the next zero-copy receive buffer.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ZcRxBuf>>> {
        match self.slot.poll_next(cx) {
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

impl Drop for ZcRxStream {
    fn drop(&mut self) {
        CURRENT_REACTOR.with(|r| {
            if let Ok(mut guard) = r.try_borrow_mut() {
                if let Some(reactor) = guard.as_mut() {
                    reactor.cancel_op(self.user_data);
                }
            }
        });
    }
}

/// Start a multishot zero-copy receive on a socket.
///
/// Submits an `IORING_OP_RECV_ZC` SQE (always multishot) to the main ring.
/// Returns a stream that yields `ZcRxBuf` per incoming data chunk.
/// The socket must be connected to a flow steered to the IFQ's Rx queue.
pub fn recv_zc(fd: FixedFd, ifq: &ZcRxIfq) -> ZcRxStream {
    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv_zc: reactor not initialized");

        let ud = reactor.next_multi_user_data(monterey_reactor::OpType::Io);
        let slot = MultiShotSlot::new();
        reactor.multishot_insert(ud, slot.clone());

        let sqe = io_uring::opcode::RecvZc::new(
            io_uring::types::Fixed(fd.index()),
            u32::MAX,
        )
        .ifq(ifq.zcrx_id())
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot)
    });

    ZcRxStream {
        _fd: fd,
        user_data,
        ifq: ifq as *const ZcRxIfq,
        slot,
    }
}
