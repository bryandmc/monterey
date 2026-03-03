//! Async receive stream for AF_XDP.
//!
//! `XdpRxStream` provides an async interface to drain received packets
//! from the Rx ring. Works in both interrupt and busy-poll modes.

use std::cell::RefCell;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use crate::config::XdpPollMode;
use crate::frame::XdpFrame;
use crate::socket::XdpSocket;

/// Async receive stream for an AF_XDP socket.
///
/// In **interrupt** mode, the stream is driven by `IORING_OP_POLL_ADD`
/// CQEs that wake the task when packets arrive.
///
/// In **busy-poll** mode, the reactor calls the registered poll callback
/// every event loop turn, which checks the Rx ring and wakes this stream.
pub struct XdpRxStream {
    socket: Rc<RefCell<XdpSocket>>,
    waker: Rc<RefCell<Option<Waker>>>,
    poll_mode: XdpPollMode,
    /// Stashed received frames from the last Rx ring drain.
    pending: Vec<XdpFrame>,
    /// Scratch buffer for `drain_batch()` — stores fill ring addresses.
    /// Grows to the max burst size and stays, avoiding per-call allocation.
    batch_scratch: Vec<u64>,
}

impl XdpRxStream {
    /// Create a new receive stream.
    pub fn new(socket: Rc<RefCell<XdpSocket>>, poll_mode: XdpPollMode) -> Self {
        Self {
            waker: Rc::new(RefCell::new(None)),
            socket,
            poll_mode,
            pending: Vec::new(),
            batch_scratch: Vec::new(),
        }
    }

    /// Shared waker reference — used by the busy-poll callback to wake this stream.
    pub(crate) fn waker_ref(&self) -> Rc<RefCell<Option<Waker>>> {
        self.waker.clone()
    }

    /// Drain all available Rx ring descriptors in one batch.
    ///
    /// Calls `f` with each packet's data slice, then batch-refills the fill
    /// ring in a single `submit_batch()` call (2 atomic barriers total,
    /// regardless of burst size).
    ///
    /// This is faster than calling `try_recv()` in a loop because:
    /// - No `Rc::clone` or `XdpFrame` construction per packet.
    /// - No per-frame `Drop` (which does individual `fill_ring.submit()`).
    /// - Fill ring refill: 1 `submit_batch()` (2 atomics) vs N `submit()` (2N atomics).
    ///
    /// Returns the number of packets processed.
    pub fn drain_batch<F: FnMut(&[u8])>(&mut self, mut f: F) -> usize {
        self.batch_scratch.clear();

        // Phase 1: immutable borrow — drain Rx ring, call f per packet.
        let socket = self.socket.clone();
        let sock = socket.borrow();
        let umem_ptr = sock.umem().as_ptr();
        let frame_size = sock.umem().frame_size() as u64;

        let count = sock.rx_ring().drain(|desc| {
            let data = unsafe {
                std::slice::from_raw_parts(
                    umem_ptr.add(desc.addr as usize),
                    desc.len as usize,
                )
            };
            f(data);
            // Store frame base address for batch fill-ring refill.
            self.batch_scratch.push(desc.addr & !(frame_size - 1));
        });
        drop(sock);

        // Phase 2: mutable borrow — release frames, batch-refill fill ring.
        if count > 0 {
            let mut sock = socket.borrow_mut();
            let frame_size = sock.umem().frame_size() as u64;
            for &addr in &self.batch_scratch {
                sock.umem_mut().release_frame((addr / frame_size) as u32);
            }
            sock.fill_ring().submit_batch(&self.batch_scratch);
        }

        count as usize
    }

    /// Try to receive the next packet without blocking.
    ///
    /// Returns `Some(frame)` if a packet is available, `None` otherwise.
    pub fn try_recv(&mut self) -> Option<XdpFrame> {
        // Return a stashed frame if available.
        if let Some(frame) = self.pending.pop() {
            return Some(frame);
        }

        // Drain the Rx ring.
        self.drain_rx();
        self.pending.pop()
    }

    /// Receive the next packet, yielding until one is available.
    pub fn recv(&mut self) -> RecvFuture<'_> {
        RecvFuture { stream: self }
    }

    /// Drain the Rx ring into the pending buffer.
    fn drain_rx(&mut self) {
        let socket = self.socket.clone();
        let sock = socket.borrow();
        sock.rx_ring().drain(|desc| {
            let frame = XdpFrame::new(self.socket.clone(), desc.addr, desc.len);
            self.pending.push(frame);
        });
    }
}

/// Future that resolves to the next received `XdpFrame`.
pub struct RecvFuture<'a> {
    stream: &'a mut XdpRxStream,
}

impl<'a> Future for RecvFuture<'a> {
    type Output = XdpFrame;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        // Try to get a frame from the pending buffer or drain Rx ring.
        if let Some(frame) = this.stream.try_recv() {
            return Poll::Ready(frame);
        }

        // No frames available — register waker and yield.
        *this.stream.waker.borrow_mut() = Some(cx.waker().clone());

        // In interrupt mode, we rely on the POLL_ADD CQE to wake us.
        // In busy-poll mode, the reactor callback will check Rx and wake us.

        // Double-check: race between drain and waker registration.
        if let Some(frame) = this.stream.try_recv() {
            return Poll::Ready(frame);
        }

        Poll::Pending
    }
}
