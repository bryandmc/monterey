//! Zero-copy receive (`IORING_OP_RECV_ZC`).
//!
//! Requires hardware with header/data split support and dedicated Rx queues.
//! Available since Linux ~6.12.

use std::io;
use std::sync::atomic::{AtomicU32, Ordering};

use monterey_reactor::{FixedFd, CURRENT_REACTOR};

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
pub struct ZcRxIfq {
    area_ptr: *mut u8,
    area_size: usize,
    area_token: u64,
    refill_tail: AtomicU32,
    refill_mask: u32,
    // Refill ring entries — mmap'd by the kernel registration.
    refill_rqes: *mut ZcRxRqe,
}

#[repr(C)]
struct ZcRxRqe {
    off: u64,
    len: u32,
    _pad: u32,
}

// SAFETY: ZcRxIfq owns its memory regions and is !Send (bound to one core).
unsafe impl Send for ZcRxIfq {}

impl ZcRxIfq {
    /// Register a ZC Rx interface queue with the kernel.
    ///
    /// # Errors
    /// Returns an error if the hardware doesn't support header/data split
    /// or if ZC Rx is not available on this kernel version.
    pub fn register(
        reactor: &mut monterey_reactor::Reactor,
        config: &ZcRxConfig,
    ) -> io::Result<Self> {
        // TODO: implement full ZC Rx registration via io_uring.
        // This requires IORING_REGISTER_ZCRX_IFQ (kernel 6.12+).
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "ZC Rx registration not yet implemented — requires kernel 6.12+",
        ))
    }

    /// Return a consumed buffer to the kernel for reuse via the refill ring.
    pub(crate) fn refill(&self, area_offset: u64, len: usize) {
        let tail = self.refill_tail.load(Ordering::Relaxed);
        let index = (tail & self.refill_mask) as usize;
        // SAFETY: refill_rqes points to a valid ring mapped by the kernel.
        unsafe {
            let rqe = &mut *self.refill_rqes.add(index);
            rqe.off = area_offset | self.area_token;
            rqe.len = len as u32;
        }
        self.refill_tail.store(tail.wrapping_add(1), Ordering::Release);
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
pub struct ZcRxStream {
    // TODO: implement multishot ZC Rx stream.
    _fd: FixedFd,
}

/// Start a multishot zero-copy receive on a socket.
///
/// The socket must have been registered with the ZC Rx interface queue.
pub fn recv_zc(fd: FixedFd, ifq: &ZcRxIfq) -> ZcRxStream {
    // TODO: submit IORING_OP_RECV_ZC SQE (kernel 6.12+).
    ZcRxStream { _fd: fd }
}
