//! XDP network stack — dispatcher loop and port routing.
//!
//! The dispatcher receives raw frames from the XDP socket, parses
//! Ethernet/IPv4/UDP headers, handles ARP inline, and routes UDP
//! datagrams to bound sockets via unbounded channels.

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::Ipv4Addr;
use std::rc::Rc;
use std::time::Duration;

use monterey_channel::{unbounded, UnboundedSender};
use monterey_executor::spawn_background;
use monterey_timer::sleep;
use monterey_xdp::{XdpFrame, XdpPollMode, XdpRxStream, XdpSocket, XdpTx};

use crate::arp::ArpCache;
use crate::config::XdpNetConfig;
use crate::header::{
    write_arp_frame, write_udp_frame, ArpPacket, Ipv4Header, MacAddr, UdpHeader, UdpPeer,
    ARP_OP_REPLY, ARP_OP_REQUEST, ETHERTYPE_ARP, ETHERTYPE_IPV4, IP_PROTO_UDP,
};
use crate::udp::{ReceivedDatagram, XdpBuf, XdpUdpSocket};

// ── StackInner ───────────────────────────────────────────────────────────────

/// Shared state for the XDP network stack.
pub struct StackInner {
    pub(crate) port_table: HashMap<u16, UnboundedSender<ReceivedDatagram>>,
    pub(crate) arp_cache: ArpCache,
    tx: XdpTx,
    our_ip: Ipv4Addr,
    our_mac: MacAddr,
    gateway_mac: Option<MacAddr>,
    max_payload_size: usize,
}

impl StackInner {
    /// Returns the gateway MAC if the target IP is off-link (not same /24 subnet).
    /// Simple heuristic: assumes /24 for on-link determination.
    pub(crate) fn gateway_mac_for(&self, ip: Ipv4Addr) -> Option<MacAddr> {
        let our = self.our_ip.octets();
        let their = ip.octets();
        // Same /24 subnet → on-link, no gateway needed.
        if our[0] == their[0] && our[1] == their[1] && our[2] == their[2] {
            return None;
        }
        self.gateway_mac
    }

    /// Send an ARP request for the given IP.
    pub(crate) fn send_arp_request(&mut self, target_ip: Ipv4Addr) {
        self.tx.poll_completions();
        let Some(mut frame) = self.tx.alloc_frame() else {
            return;
        };

        let mut buf = [0u8; 64];
        let len = write_arp_frame(
            &mut buf,
            &self.our_mac,
            &MacAddr::BROADCAST,
            ARP_OP_REQUEST,
            &self.our_mac,
            self.our_ip,
            &MacAddr::ZERO,
            target_ip,
        );

        frame.write(&buf[..len]);
        self.tx.send(frame);
        self.tx.flush();
    }

    /// Send a UDP datagram.
    pub(crate) fn send_udp(
        &mut self,
        src_port: u16,
        data: &[u8],
        peer: &UdpPeer,
    ) -> io::Result<usize> {
        if data.len() > self.max_payload_size {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "payload exceeds max_payload_size",
            ));
        }

        self.tx.poll_completions();
        let mut frame = self
            .tx
            .alloc_frame()
            .ok_or_else(|| io::Error::new(io::ErrorKind::WouldBlock, "no TX frames available"))?;

        // Write directly into UMEM frame.
        let ptr = frame.as_mut_ptr();
        let buf = unsafe { std::slice::from_raw_parts_mut(ptr, 14 + 20 + 8 + data.len()) };
        let len = write_udp_frame(
            buf,
            &self.our_mac,
            &peer.mac,
            self.our_ip,
            peer.ip,
            src_port,
            peer.port,
            data,
        );
        frame.set_len(len as u32);

        if !self.tx.send(frame) {
            return Err(io::Error::new(io::ErrorKind::WouldBlock, "TX ring full"));
        }
        self.tx.flush();
        Ok(data.len())
    }
}

// ── XdpNetStack ──────────────────────────────────────────────────────────────

/// A userspace UDP/IPv4 network stack over AF_XDP.
///
/// Opens an XDP socket, spawns a background dispatcher that parses incoming
/// frames, handles ARP automatically, and routes UDP datagrams to bound sockets.
pub struct XdpNetStack {
    inner: Rc<RefCell<StackInner>>,
}

impl XdpNetStack {
    /// Create and start the XDP network stack.
    ///
    /// If `config.mac` is `MacAddr::ZERO`, the MAC is auto-detected from the interface.
    pub async fn new(config: XdpNetConfig) -> io::Result<Self> {
        let our_ip = config.ip;
        let our_mac = if config.mac == MacAddr::ZERO {
            crate::config::read_interface_mac(&config.xdp.interface)?
        } else {
            config.mac
        };
        let gateway_mac = config.gateway_mac;
        let max_payload_size = config.max_payload_size;

        // Override UMEM frame count to 8192 for larger in-flight capacity.
        let mut xdp_config = config.xdp;
        if xdp_config.umem.frame_count < 8192 {
            xdp_config.umem.frame_count = 8192;
        }

        let socket = XdpSocket::open(&xdp_config).await?;
        let socket = Rc::new(RefCell::new(socket));

        let rx = XdpRxStream::new(socket.clone(), xdp_config.poll_mode);
        let tx = XdpTx::new(socket.clone());

        // Register poll mode.
        match xdp_config.poll_mode {
            XdpPollMode::BusyPoll => {
                monterey_xdp::poll::register_busy_poll(socket.clone(), rx.waker_ref());
            }
            XdpPollMode::Interrupt => {
                monterey_xdp::interrupt::register_interrupt_poll(
                    socket.borrow().fd(),
                    rx.waker_ref(),
                );
            }
        }

        let inner = Rc::new(RefCell::new(StackInner {
            port_table: HashMap::new(),
            arp_cache: ArpCache::new(),
            tx,
            our_ip,
            our_mac,
            gateway_mac,
            max_payload_size,
        }));

        // Spawn the packet dispatcher.
        spawn_background(dispatch_loop(inner.clone(), rx, our_mac, our_ip));

        // Spawn the ARP retry task.
        spawn_background(arp_retry_loop(inner.clone()));

        Ok(Self { inner })
    }

    /// Bind a UDP socket to the given port.
    ///
    /// Returns an error if the port is already bound.
    pub fn bind_udp(&self, port: u16) -> io::Result<XdpUdpSocket> {
        let (tx, rx) = unbounded();
        let mut inner = self.inner.borrow_mut();
        if inner.port_table.contains_key(&port) {
            return Err(io::Error::new(
                io::ErrorKind::AddrInUse,
                format!("UDP port {port} already bound"),
            ));
        }
        inner.port_table.insert(port, tx);
        drop(inner);
        Ok(XdpUdpSocket::new(self.inner.clone(), port, rx))
    }
}

// ── Dispatcher ───────────────────────────────────────────────────────────────

async fn dispatch_loop(
    inner: Rc<RefCell<StackInner>>,
    mut rx: XdpRxStream,
    our_mac: MacAddr,
    our_ip: Ipv4Addr,
) {
    loop {
        // Yield until at least one packet is available.
        let frame = rx.recv().await;
        process_frame(&inner, frame, our_mac, our_ip);

        // Drain burst — process any remaining frames without yielding.
        while let Some(frame) = rx.try_recv() {
            process_frame(&inner, frame, our_mac, our_ip);
        }
    }
}

fn process_frame(
    inner: &Rc<RefCell<StackInner>>,
    frame: XdpFrame,
    our_mac: MacAddr,
    our_ip: Ipv4Addr,
) {
    // Extract ethertype and destination MAC from the frame data without
    // holding a borrow across the move of `frame` into handle_ipv4.
    let (ethertype, dst_mac) = {
        let data = frame.data();
        if data.len() < 14 {
            return; // Too short.
        }
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&data[0..6]);
        let et = u16::from_be_bytes([data[12], data[13]]);
        (et, MacAddr(mac))
    };

    // Check destination MAC (ours or broadcast).
    if dst_mac != our_mac && dst_mac != MacAddr::BROADCAST {
        return; // Not for us — drop frame.
    }

    match ethertype {
        ETHERTYPE_ARP => {
            let data = frame.data();
            let payload = &data[14..];
            handle_arp(inner, payload, our_mac, our_ip);
            // Frame is dropped here — immediate fill ring refill.
        }
        ETHERTYPE_IPV4 => {
            handle_ipv4(inner, frame, our_mac, our_ip);
        }
        _ => {
            // Unknown ethertype — drop frame.
        }
    }
}

fn handle_arp(inner: &Rc<RefCell<StackInner>>, payload: &[u8], our_mac: MacAddr, our_ip: Ipv4Addr) {
    let Some(arp) = ArpPacket::parse(payload) else {
        return;
    };

    let mut inner = inner.borrow_mut();

    // Always update the cache from the sender.
    inner.arp_cache.insert(arp.sender_ip(), arp.sender_mac());

    match arp.opcode() {
        ARP_OP_REQUEST => {
            // If they're asking for our IP, send a reply.
            if arp.target_ip() == our_ip {
                inner.tx.poll_completions();
                if let Some(mut frame) = inner.tx.alloc_frame() {
                    let mut buf = [0u8; 64];
                    let len = write_arp_frame(
                        &mut buf,
                        &our_mac,
                        &arp.sender_mac(),
                        ARP_OP_REPLY,
                        &our_mac,
                        our_ip,
                        &arp.sender_mac(),
                        arp.sender_ip(),
                    );
                    frame.write(&buf[..len]);
                    inner.tx.send(frame);
                    inner.tx.flush();
                }
            }
        }
        ARP_OP_REPLY => {
            // Cache update already done above.
        }
        _ => {}
    }
}

fn handle_ipv4(
    inner: &Rc<RefCell<StackInner>>,
    frame: XdpFrame,
    _our_mac: MacAddr,
    our_ip: Ipv4Addr,
) {
    // Parse all headers and extract metadata while borrowing frame data,
    // then release the borrow before moving frame into XdpBuf.
    let parsed = {
        let data = frame.data();
        let ip_payload = &data[14..]; // Past Ethernet header.

        let Some(ip) = Ipv4Header::parse(ip_payload) else {
            return;
        };

        if ip.dst_ip() != our_ip {
            return;
        }
        if ip.is_fragment() {
            return;
        }
        if ip.protocol() != IP_PROTO_UDP {
            return;
        }

        let Some(udp) = UdpHeader::parse(ip.payload()) else {
            return;
        };

        let ihl = ip.ihl();
        let payload_len = udp.payload().len();

        // Extract source MAC from ethernet header.
        let mut src_mac_bytes = [0u8; 6];
        src_mac_bytes.copy_from_slice(&data[6..12]);

        Some((
            udp.dst_port(),
            ip.src_ip(),
            udp.src_port(),
            MacAddr(src_mac_bytes),
            14 + ihl + 8, // payload_offset
            payload_len,
        ))
    };

    let Some((dst_port, src_ip, src_port, src_mac, payload_offset, payload_len)) = parsed else {
        return;
    };

    let peer = UdpPeer {
        ip: src_ip,
        port: src_port,
        mac: src_mac,
    };

    let datagram = ReceivedDatagram {
        peer,
        payload: XdpBuf::new(frame, payload_offset, payload_len),
    };

    // Route to the bound socket.
    let inner = inner.borrow();
    if let Some(tx) = inner.port_table.get(&dst_port) {
        let _ = tx.send(datagram);
    }
    // If no socket is bound, datagram (and frame) are dropped here.
}

// ── ARP retry task ───────────────────────────────────────────────────────────

async fn arp_retry_loop(inner: Rc<RefCell<StackInner>>) {
    loop {
        sleep(Duration::from_millis(500)).await;
        let retry_ips = inner.borrow_mut().arp_cache.check_retries();
        for ip in retry_ips {
            inner.borrow_mut().send_arp_request(ip);
        }
    }
}
