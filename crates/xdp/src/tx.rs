//! Transmit handle for AF_XDP.
//!
//! `XdpTx` provides frame allocation, Tx ring submission, and completion
//! ring draining for packet transmission.

use std::cell::RefCell;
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
    /// Scratch buffer for completion draining — grows to max burst size
    /// and stays, avoiding per-call allocation.
    scratch: Vec<u64>,
}

impl XdpTx {
    /// Create a new transmit handle.
    pub fn new(socket: Rc<RefCell<XdpSocket>>) -> Self {
        Self {
            socket,
            scratch: Vec::new(),
        }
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
    pub fn flush(&self) {
        self.socket.borrow().kick_tx()
    }

    /// Drain the completion ring, recycling transmitted frames back to UMEM.
    ///
    /// Returns the number of frames recycled.
    pub fn poll_completions(&mut self) -> u32 {
        self.scratch.clear();
        let mut sock = self.socket.borrow_mut();
        let frame_size = sock.umem().frame_size() as u64;

        sock.completion_ring().drain(|addr| {
            self.scratch.push(addr);
        });

        let recycled = self.scratch.len() as u32;
        for &addr in &self.scratch {
            let frame_idx = (addr / frame_size) as u32;
            sock.umem_mut().release_frame(frame_idx);
        }

        // Refill the fill ring with the recycled frame addresses.
        if !self.scratch.is_empty() {
            sock.fill_ring().submit_batch(&self.scratch);
        }

        recycled
    }

    /// Number of free slots in the Tx ring.
    pub fn free_slots(&self) -> u32 {
        self.socket.borrow().tx_ring().free_slots()
    }
}
