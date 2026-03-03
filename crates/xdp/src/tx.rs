//! Transmit handle for AF_XDP.
//!
//! `XdpTx` provides frame allocation, Tx ring submission, and completion
//! ring draining for packet transmission.

use std::cell::RefCell;
use std::io;
use std::rc::Rc;

use crate::frame::XdpTxFrame;
use crate::ring::XdpDesc;
use crate::socket::XdpSocket;

/// Transmit handle for an AF_XDP socket.
///
/// Allocates frames from UMEM, submits them to the Tx ring, and recycles
/// transmitted frames from the completion ring.
pub struct XdpTx {
    socket: Rc<RefCell<XdpSocket>>,
}

impl XdpTx {
    /// Create a new transmit handle.
    pub fn new(socket: Rc<RefCell<XdpSocket>>) -> Self {
        Self { socket }
    }

    /// Allocate a frame for transmit from the UMEM free stack.
    ///
    /// Returns `None` if no frames are available. Call `poll_completions()`
    /// to recycle transmitted frames and try again.
    pub fn alloc_frame(&self) -> Option<XdpTxFrame> {
        XdpTxFrame::new(self.socket.clone())
    }

    /// Submit a frame to the Tx ring for transmission.
    ///
    /// The frame must have been allocated via `alloc_frame()` and have
    /// data written into it. Returns `false` if the Tx ring is full.
    pub fn send(&self, mut frame: XdpTxFrame) -> bool {
        let desc = XdpDesc {
            addr: frame.umem_addr(),
            len: frame.len(),
            options: 0,
        };

        let ok = self.socket.borrow().tx_ring().submit(desc);
        if ok {
            frame.mark_submitted();
        }
        ok
    }

    /// Kick the kernel to process pending Tx ring entries.
    ///
    /// Call after one or more `send()` calls.
    pub fn flush(&self) -> io::Result<()> {
        self.socket.borrow().kick_tx()
    }

    /// Drain the completion ring, recycling transmitted frames back to UMEM.
    ///
    /// Returns the number of frames recycled.
    pub fn poll_completions(&self) -> u32 {
        let mut sock = self.socket.borrow_mut();
        let frame_size = sock.umem().frame_size() as u64;

        let mut recycled = 0u32;
        let addrs: Vec<u64> = {
            let mut addrs = Vec::new();
            sock.completion_ring().drain(|addr| {
                addrs.push(addr);
            });
            addrs
        };

        for addr in &addrs {
            let frame_idx = (addr / frame_size) as u32;
            sock.umem_mut().release_frame(frame_idx);
            recycled += 1;
        }

        // Refill the fill ring with the recycled frame addresses.
        if !addrs.is_empty() {
            sock.fill_ring().submit_batch(&addrs);
        }

        recycled
    }

    /// Number of free slots in the Tx ring.
    pub fn free_slots(&self) -> u32 {
        self.socket.borrow().tx_ring().free_slots()
    }
}
