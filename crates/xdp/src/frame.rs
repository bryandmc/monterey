//! Zero-copy packet frame reference.
//!
//! `XdpFrame` wraps a received packet from the Rx ring. It provides
//! access to the raw packet data and returns the frame to the UMEM
//! free stack on drop (same pattern as `ZcRxBuf`).

use std::cell::RefCell;
use std::rc::Rc;

use crate::socket::XdpSocket;

/// A zero-copy reference to a received packet in UMEM.
///
/// On drop, the frame is returned to the UMEM free stack and the fill
/// ring is refilled. This ensures continuous Rx without manual frame
/// management.
pub struct XdpFrame {
    /// Back-pointer to the socket (for UMEM + fill ring access).
    socket: Rc<RefCell<XdpSocket>>,
    /// Frame index in the UMEM.
    frame_idx: u32,
    /// Byte offset within the frame where packet data starts.
    data_offset: u32,
    /// Packet length in bytes.
    len: u32,
}

impl XdpFrame {
    /// Create a new frame reference.
    ///
    /// `addr` is the UMEM byte address from the Rx descriptor.
    /// `len` is the packet length from the Rx descriptor.
    pub(crate) fn new(
        socket: Rc<RefCell<XdpSocket>>,
        addr: u64,
        len: u32,
    ) -> Self {
        let sock = socket.borrow();
        let frame_size = sock.umem().frame_size() as u64;
        let frame_idx = (addr / frame_size) as u32;
        let data_offset = (addr % frame_size) as u32;
        drop(sock);

        Self {
            socket,
            frame_idx,
            data_offset,
            len,
        }
    }

    /// Raw pointer to the packet data.
    pub fn as_ptr(&self) -> *const u8 {
        let sock = self.socket.borrow();
        unsafe {
            sock.umem()
                .frame_ptr(self.frame_idx)
                .add(self.data_offset as usize)
        }
    }

    /// Packet data as a byte slice.
    pub fn data(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.as_ptr(), self.len as usize) }
    }

    /// Packet length in bytes.
    pub fn len(&self) -> usize {
        self.len as usize
    }

    /// Returns true if the packet has zero length.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The UMEM frame index.
    pub fn frame_index(&self) -> u32 {
        self.frame_idx
    }

    /// The UMEM address of this frame (for Tx reuse).
    pub fn umem_addr(&self) -> u64 {
        self.frame_idx as u64 * self.socket.borrow().umem().frame_size() as u64
    }
}

impl Drop for XdpFrame {
    fn drop(&mut self) {
        let mut sock = self.socket.borrow_mut();
        let addr = self.frame_idx as u64 * sock.umem().frame_size() as u64;

        // Return frame to UMEM free stack.
        sock.umem_mut().release_frame(self.frame_idx);

        // Refill the fill ring so the kernel has buffers for new packets.
        sock.fill_ring().submit(addr);
    }
}

/// A writable frame for transmit — allocated from the UMEM free stack.
///
/// Write packet data into this frame, then pass it to `XdpTx::send()`.
pub struct XdpTxFrame {
    /// Back-pointer to the socket.
    socket: Rc<RefCell<XdpSocket>>,
    /// Frame index in the UMEM.
    frame_idx: u32,
    /// Number of bytes written so far.
    len: u32,
    /// Whether this frame has been submitted to the Tx ring.
    submitted: bool,
}

impl XdpTxFrame {
    /// Allocate a new Tx frame from the UMEM free stack.
    ///
    /// Returns `None` if no frames are available.
    pub(crate) fn new(socket: Rc<RefCell<XdpSocket>>) -> Option<Self> {
        let idx = socket.borrow_mut().umem_mut().alloc_frame()?;
        Some(Self {
            socket,
            frame_idx: idx,
            len: 0,
            submitted: false,
        })
    }

    /// Writable pointer to the data area (past headroom).
    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        let sock = self.socket.borrow();
        sock.umem().frame_data_ptr(self.frame_idx)
    }

    /// Write data into the frame.
    ///
    /// Returns the number of bytes written (may be less than `data.len()`
    /// if the frame is too small).
    pub fn write(&mut self, data: &[u8]) -> usize {
        let sock = self.socket.borrow();
        let headroom = sock.umem().frame_headroom() as usize;
        let max_len = sock.umem().frame_size() as usize - headroom;
        let copy_len = data.len().min(max_len);
        drop(sock);

        unsafe {
            let dst = self.as_mut_ptr();
            std::ptr::copy_nonoverlapping(data.as_ptr(), dst, copy_len);
        }
        self.len = copy_len as u32;
        copy_len
    }

    /// Set the packet length (for callers who write via `as_mut_ptr()` directly).
    pub fn set_len(&mut self, len: u32) {
        self.len = len;
    }

    /// Packet length in bytes.
    pub fn len(&self) -> u32 {
        self.len
    }

    /// Returns true if no data has been written.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The UMEM address for the Tx descriptor.
    pub(crate) fn umem_addr(&self) -> u64 {
        let sock = self.socket.borrow();
        self.frame_idx as u64 * sock.umem().frame_size() as u64
            + sock.umem().frame_headroom() as u64
    }

    /// Mark as submitted (prevents drop from returning frame to free stack).
    pub(crate) fn mark_submitted(&mut self) {
        self.submitted = true;
    }

    /// The frame index (for internal use).
    pub(crate) fn frame_idx(&self) -> u32 {
        self.frame_idx
    }
}

impl Drop for XdpTxFrame {
    fn drop(&mut self) {
        if !self.submitted {
            // Frame was never sent — return to free stack.
            self.socket
                .borrow_mut()
                .umem_mut()
                .release_frame(self.frame_idx);
        }
        // If submitted, the completion ring will return the frame later.
    }
}
