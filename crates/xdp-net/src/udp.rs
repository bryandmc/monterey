//! XDP UDP socket and zero-copy buffer handle.

use std::cell::RefCell;
use std::io;
use std::net::Ipv4Addr;
use std::ops::Deref;
use std::rc::Rc;
use std::time::Duration;

use monterey_channel::UnboundedReceiver;
use monterey_timer::timeout;
use monterey_xdp::XdpFrame;

use crate::header::{MacAddr, UdpPeer};
use crate::stack::StackInner;

// ── XdpBuf ───────────────────────────────────────────────────────────────────

/// Zero-copy handle to received UDP payload data in UMEM.
///
/// The payload bytes live in the XDP frame's UMEM region. Dropping this
/// handle returns the frame to the UMEM free stack and refills the fill ring.
pub struct XdpBuf {
    frame: XdpFrame,
    /// Payload start offset within the frame data (past Eth+IP+UDP headers).
    offset: usize,
    /// Payload length.
    len: usize,
}

impl XdpBuf {
    pub(crate) fn new(frame: XdpFrame, offset: usize, len: usize) -> Self {
        Self { frame, offset, len }
    }

    /// Length of the UDP payload.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Returns true if the payload is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Deref for XdpBuf {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        let data = self.frame.data();
        &data[self.offset..self.offset + self.len]
    }
}

impl AsRef<[u8]> for XdpBuf {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

// ── ReceivedDatagram ─────────────────────────────────────────────────────────

/// A received UDP datagram with zero-copy payload.
pub struct ReceivedDatagram {
    /// Source peer (IP, port, MAC).
    pub peer: UdpPeer,
    /// Zero-copy payload handle into UMEM.
    pub payload: XdpBuf,
}

// ── XdpUdpSocket ─────────────────────────────────────────────────────────────

/// A UDP socket bound to a port on the XDP network stack.
///
/// Provides async `recv_from()` and `send_to()` methods. All I/O is zero-copy
/// on the receive path (payload stays in UMEM) and single-memcpy on the transmit path.
pub struct XdpUdpSocket {
    inner: Rc<RefCell<StackInner>>,
    port: u16,
    rx: UnboundedReceiver<ReceivedDatagram>,
}

impl XdpUdpSocket {
    pub(crate) fn new(
        inner: Rc<RefCell<StackInner>>,
        port: u16,
        rx: UnboundedReceiver<ReceivedDatagram>,
    ) -> Self {
        Self { inner, port, rx }
    }

    /// The local port this socket is bound to.
    pub fn local_port(&self) -> u16 {
        self.port
    }

    /// Receive the next datagram. Suspends until one is available.
    pub async fn recv_from(&mut self) -> io::Result<ReceivedDatagram> {
        self.rx
            .recv()
            .await
            .ok_or_else(|| io::Error::new(io::ErrorKind::BrokenPipe, "xdp stack shut down"))
    }

    /// Try to receive a datagram without blocking.
    pub fn try_recv_from(&mut self) -> Option<ReceivedDatagram> {
        self.rx.try_recv().ok()
    }

    /// Send a datagram to `(ip, port)`, resolving the MAC via ARP if needed.
    ///
    /// This may suspend for up to 3 seconds if ARP resolution is required.
    pub async fn send_to(&self, data: &[u8], ip: Ipv4Addr, port: u16) -> io::Result<usize> {
        let mac = self.resolve_mac(ip).await?;
        let peer = UdpPeer { ip, port, mac };
        self.send_to_with_mac(data, &peer)
    }

    /// Send a datagram to a peer whose MAC is already known (e.g., from a received datagram).
    ///
    /// This is a synchronous fast path — no ARP resolution needed.
    pub fn send_to_with_mac(&self, data: &[u8], peer: &UdpPeer) -> io::Result<usize> {
        let mut inner = self.inner.borrow_mut();
        inner.send_udp(self.port, data, peer)
    }

    /// Resolve an IP to a MAC address, using ARP if not cached.
    async fn resolve_mac(&self, ip: Ipv4Addr) -> io::Result<MacAddr> {
        // Check cache first.
        {
            let mut inner = self.inner.borrow_mut();

            // Use gateway MAC for off-link traffic.
            if let Some(gw_mac) = inner.gateway_mac_for(ip) {
                return Ok(gw_mac);
            }

            if let Some(mac) = inner.arp_cache.lookup(ip) {
                return Ok(mac);
            }
        }

        // Need ARP resolution.
        let rx = {
            let mut inner = self.inner.borrow_mut();
            let (rx, needs_request) = inner.arp_cache.wait_for(ip);
            if needs_request {
                inner.send_arp_request(ip);
            }
            rx
        };

        match timeout(Duration::from_secs(3), rx).await {
            Ok(Ok(mac)) => Ok(mac),
            Ok(Err(_)) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "ARP resolution failed (no response)",
            )),
            Err(_elapsed) => Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "ARP resolution timed out",
            )),
        }
    }
}

impl Drop for XdpUdpSocket {
    fn drop(&mut self) {
        let mut inner = self.inner.borrow_mut();
        inner.port_table.remove(&self.port);
    }
}
