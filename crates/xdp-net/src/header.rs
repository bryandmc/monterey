//! Wire format parsing and frame construction for Ethernet/IPv4/UDP/ARP.
//!
//! Zero-copy parsing over byte slices — index reads, no unsafe pointer casts.

use std::fmt;
use std::net::Ipv4Addr;

use crate::checksum::ipv4_checksum;

// ── Constants ────────────────────────────────────────────────────────────────

pub const ETH_HEADER_LEN: usize = 14;
pub const IPV4_HEADER_LEN: usize = 20;
pub const UDP_HEADER_LEN: usize = 8;
pub const ARP_PACKET_LEN: usize = 28;

pub const ETHERTYPE_IPV4: u16 = 0x0800;
pub const ETHERTYPE_ARP: u16 = 0x0806;

pub const IP_PROTO_UDP: u8 = 17;

pub const ARP_OP_REQUEST: u16 = 1;
pub const ARP_OP_REPLY: u16 = 2;

// ── MacAddr ──────────────────────────────────────────────────────────────────

/// A 6-byte MAC address.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct MacAddr(pub [u8; 6]);

impl MacAddr {
    pub const BROADCAST: Self = Self([0xFF; 6]);
    pub const ZERO: Self = Self([0; 6]);

    pub fn as_bytes(&self) -> &[u8; 6] {
        &self.0
    }
}

impl fmt::Display for MacAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let [a, b, c, d, e, g] = self.0;
        write!(f, "{a:02x}:{b:02x}:{c:02x}:{d:02x}:{e:02x}:{g:02x}")
    }
}

impl fmt::Debug for MacAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "MacAddr({self})")
    }
}

// ── UdpPeer ──────────────────────────────────────────────────────────────────

/// Source/destination peer for UDP datagrams.
#[derive(Debug, Clone, Copy)]
pub struct UdpPeer {
    pub ip: Ipv4Addr,
    pub port: u16,
    pub mac: MacAddr,
}

// ── EthernetHeader ───────────────────────────────────────────────────────────

/// Parsed Ethernet header (14 bytes).
pub struct EthernetHeader<'a> {
    data: &'a [u8],
}

impl<'a> EthernetHeader<'a> {
    /// Parse an Ethernet header from the start of `data`.
    /// Returns `None` if `data` is too short.
    pub fn parse(data: &'a [u8]) -> Option<Self> {
        if data.len() < ETH_HEADER_LEN {
            return None;
        }
        Some(Self { data })
    }

    pub fn dst_mac(&self) -> MacAddr {
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&self.data[0..6]);
        MacAddr(mac)
    }

    pub fn src_mac(&self) -> MacAddr {
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&self.data[6..12]);
        MacAddr(mac)
    }

    pub fn ethertype(&self) -> u16 {
        u16::from_be_bytes([self.data[12], self.data[13]])
    }

    pub fn payload(&self) -> &'a [u8] {
        &self.data[ETH_HEADER_LEN..]
    }
}

// ── Ipv4Header ───────────────────────────────────────────────────────────────

/// Parsed IPv4 header (20+ bytes).
pub struct Ipv4Header<'a> {
    data: &'a [u8],
}

impl<'a> Ipv4Header<'a> {
    /// Parse an IPv4 header from `data`.
    /// Returns `None` if too short or not version 4.
    pub fn parse(data: &'a [u8]) -> Option<Self> {
        if data.len() < IPV4_HEADER_LEN {
            return None;
        }
        let version = data[0] >> 4;
        if version != 4 {
            return None;
        }
        Some(Self { data })
    }

    /// Internet Header Length in bytes (usually 20).
    pub fn ihl(&self) -> usize {
        ((self.data[0] & 0x0F) as usize) * 4
    }

    /// Total packet length (header + data).
    pub fn total_length(&self) -> u16 {
        u16::from_be_bytes([self.data[2], self.data[3]])
    }

    /// Protocol number (17 = UDP).
    pub fn protocol(&self) -> u8 {
        self.data[9]
    }

    pub fn src_ip(&self) -> Ipv4Addr {
        Ipv4Addr::new(self.data[12], self.data[13], self.data[14], self.data[15])
    }

    pub fn dst_ip(&self) -> Ipv4Addr {
        Ipv4Addr::new(self.data[16], self.data[17], self.data[18], self.data[19])
    }

    /// Returns true if this packet is a fragment (MF set or fragment offset > 0).
    pub fn is_fragment(&self) -> bool {
        let flags_frag = u16::from_be_bytes([self.data[6], self.data[7]]);
        let mf = (flags_frag & 0x2000) != 0;
        let offset = flags_frag & 0x1FFF;
        mf || offset != 0
    }

    /// Payload slice (past the IP header, accounting for IHL).
    pub fn payload(&self) -> &'a [u8] {
        let ihl = self.ihl();
        if self.data.len() > ihl {
            &self.data[ihl..]
        } else {
            &[]
        }
    }
}

// ── UdpHeader ────────────────────────────────────────────────────────────────

/// Parsed UDP header (8 bytes).
pub struct UdpHeader<'a> {
    data: &'a [u8],
}

impl<'a> UdpHeader<'a> {
    /// Parse a UDP header from `data`.
    pub fn parse(data: &'a [u8]) -> Option<Self> {
        if data.len() < UDP_HEADER_LEN {
            return None;
        }
        Some(Self { data })
    }

    pub fn src_port(&self) -> u16 {
        u16::from_be_bytes([self.data[0], self.data[1]])
    }

    pub fn dst_port(&self) -> u16 {
        u16::from_be_bytes([self.data[2], self.data[3]])
    }

    pub fn length(&self) -> u16 {
        u16::from_be_bytes([self.data[4], self.data[5]])
    }

    /// Payload slice (past the 8-byte UDP header).
    pub fn payload(&self) -> &'a [u8] {
        let udp_len = self.length() as usize;
        let payload_len = udp_len.saturating_sub(UDP_HEADER_LEN);
        let available = self.data.len() - UDP_HEADER_LEN;
        &self.data[UDP_HEADER_LEN..UDP_HEADER_LEN + payload_len.min(available)]
    }
}

// ── ArpPacket ────────────────────────────────────────────────────────────────

/// Parsed ARP packet (28 bytes, Ethernet/IPv4 only).
pub struct ArpPacket<'a> {
    data: &'a [u8],
}

impl<'a> ArpPacket<'a> {
    /// Parse an ARP packet from `data`.
    pub fn parse(data: &'a [u8]) -> Option<Self> {
        if data.len() < ARP_PACKET_LEN {
            return None;
        }
        // Hardware type must be Ethernet (1), protocol type IPv4 (0x0800).
        let hw_type = u16::from_be_bytes([data[0], data[1]]);
        let proto_type = u16::from_be_bytes([data[2], data[3]]);
        if hw_type != 1 || proto_type != ETHERTYPE_IPV4 {
            return None;
        }
        Some(Self { data })
    }

    pub fn opcode(&self) -> u16 {
        u16::from_be_bytes([self.data[6], self.data[7]])
    }

    pub fn sender_mac(&self) -> MacAddr {
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&self.data[8..14]);
        MacAddr(mac)
    }

    pub fn sender_ip(&self) -> Ipv4Addr {
        Ipv4Addr::new(self.data[14], self.data[15], self.data[16], self.data[17])
    }

    pub fn target_mac(&self) -> MacAddr {
        let mut mac = [0u8; 6];
        mac.copy_from_slice(&self.data[18..24]);
        MacAddr(mac)
    }

    pub fn target_ip(&self) -> Ipv4Addr {
        Ipv4Addr::new(self.data[24], self.data[25], self.data[26], self.data[27])
    }
}

// ── Frame writers ────────────────────────────────────────────────────────────

/// Write a complete UDP/IPv4/Ethernet frame into `buf`.
///
/// Returns the total frame length (Eth + IP + UDP + payload).
/// `buf` must be large enough (ETH_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN + payload.len()).
#[allow(clippy::too_many_arguments)]
pub fn write_udp_frame(
    buf: &mut [u8],
    src_mac: &MacAddr,
    dst_mac: &MacAddr,
    src_ip: Ipv4Addr,
    dst_ip: Ipv4Addr,
    src_port: u16,
    dst_port: u16,
    payload: &[u8],
) -> usize {
    let total_len = ETH_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN + payload.len();
    debug_assert!(buf.len() >= total_len);

    let mut off = 0;

    // Ethernet header.
    buf[off..off + 6].copy_from_slice(&dst_mac.0);
    off += 6;
    buf[off..off + 6].copy_from_slice(&src_mac.0);
    off += 6;
    buf[off..off + 2].copy_from_slice(&ETHERTYPE_IPV4.to_be_bytes());
    off += 2;

    // IPv4 header (20 bytes, no options).
    let ip_total_len = (IPV4_HEADER_LEN + UDP_HEADER_LEN + payload.len()) as u16;
    let ip_start = off;
    let mut ip_hdr = [0u8; 20];
    ip_hdr[0] = 0x45; // Version 4, IHL 5
    ip_hdr[2..4].copy_from_slice(&ip_total_len.to_be_bytes());
    // ip_hdr[4..6] = ID (0)
    ip_hdr[6] = 0x40; // DF flag
    ip_hdr[8] = 64; // TTL
    ip_hdr[9] = IP_PROTO_UDP;
    // ip_hdr[10..12] = checksum (computed below)
    ip_hdr[12..16].copy_from_slice(&src_ip.octets());
    ip_hdr[16..20].copy_from_slice(&dst_ip.octets());

    let cksum = ipv4_checksum(&ip_hdr);
    ip_hdr[10..12].copy_from_slice(&cksum.to_be_bytes());

    buf[ip_start..ip_start + 20].copy_from_slice(&ip_hdr);
    off += 20;

    // UDP header (8 bytes).
    let udp_len = (UDP_HEADER_LEN + payload.len()) as u16;
    buf[off..off + 2].copy_from_slice(&src_port.to_be_bytes());
    off += 2;
    buf[off..off + 2].copy_from_slice(&dst_port.to_be_bytes());
    off += 2;
    buf[off..off + 2].copy_from_slice(&udp_len.to_be_bytes());
    off += 2;
    buf[off..off + 2].copy_from_slice(&0u16.to_be_bytes()); // Checksum = 0 (valid for IPv4)
    off += 2;

    // Payload.
    buf[off..off + payload.len()].copy_from_slice(payload);

    total_len
}

#[allow(clippy::too_many_arguments)]
/// Write a complete ARP/Ethernet frame into `buf`.
///
/// Returns the total frame length.
pub fn write_arp_frame(
    buf: &mut [u8],
    src_mac: &MacAddr,
    dst_mac: &MacAddr,
    opcode: u16,
    sender_mac: &MacAddr,
    sender_ip: Ipv4Addr,
    target_mac: &MacAddr,
    target_ip: Ipv4Addr,
) -> usize {
    let total_len = ETH_HEADER_LEN + ARP_PACKET_LEN;
    debug_assert!(buf.len() >= total_len);

    let mut off = 0;

    // Ethernet header.
    buf[off..off + 6].copy_from_slice(&dst_mac.0);
    off += 6;
    buf[off..off + 6].copy_from_slice(&src_mac.0);
    off += 6;
    buf[off..off + 2].copy_from_slice(&ETHERTYPE_ARP.to_be_bytes());
    off += 2;

    // ARP packet (28 bytes).
    buf[off..off + 2].copy_from_slice(&1u16.to_be_bytes()); // Hardware type: Ethernet
    off += 2;
    buf[off..off + 2].copy_from_slice(&ETHERTYPE_IPV4.to_be_bytes()); // Protocol type: IPv4
    off += 2;
    buf[off] = 6; // Hardware addr len
    off += 1;
    buf[off] = 4; // Protocol addr len
    off += 1;
    buf[off..off + 2].copy_from_slice(&opcode.to_be_bytes());
    off += 2;
    buf[off..off + 6].copy_from_slice(&sender_mac.0);
    off += 6;
    buf[off..off + 4].copy_from_slice(&sender_ip.octets());
    off += 4;
    buf[off..off + 6].copy_from_slice(&target_mac.0);
    off += 6;
    buf[off..off + 4].copy_from_slice(&target_ip.octets());

    total_len
}

/// Minimum frame size to hold a UDP packet with `payload_len` bytes.
pub const fn udp_frame_size(payload_len: usize) -> usize {
    ETH_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN + payload_len
}

/// Offset from start of frame to start of UDP payload.
pub const UDP_PAYLOAD_OFFSET: usize = ETH_HEADER_LEN + IPV4_HEADER_LEN + UDP_HEADER_LEN;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_ethernet() {
        let mut frame = [0u8; 64];
        frame[0..6].copy_from_slice(&[0xFF; 6]); // dst
        frame[6..12].copy_from_slice(&[0x11; 6]); // src
        frame[12..14].copy_from_slice(&ETHERTYPE_IPV4.to_be_bytes());

        let eth = EthernetHeader::parse(&frame).unwrap();
        assert_eq!(eth.dst_mac(), MacAddr::BROADCAST);
        assert_eq!(eth.src_mac(), MacAddr([0x11; 6]));
        assert_eq!(eth.ethertype(), ETHERTYPE_IPV4);
        assert_eq!(eth.payload().len(), 50);
    }

    #[test]
    fn roundtrip_udp_frame() {
        let src_mac = MacAddr([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]);
        let dst_mac = MacAddr([0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF]);
        let src_ip = Ipv4Addr::new(10, 0, 0, 1);
        let dst_ip = Ipv4Addr::new(10, 0, 0, 2);
        let payload = b"hello XDP";

        let mut buf = [0u8; 256];
        let len = write_udp_frame(
            &mut buf, &src_mac, &dst_mac, src_ip, dst_ip, 1234, 5678, payload,
        );

        // Parse it back.
        let eth = EthernetHeader::parse(&buf[..len]).unwrap();
        assert_eq!(eth.dst_mac(), dst_mac);
        assert_eq!(eth.src_mac(), src_mac);
        assert_eq!(eth.ethertype(), ETHERTYPE_IPV4);

        let ip = Ipv4Header::parse(eth.payload()).unwrap();
        assert_eq!(ip.protocol(), IP_PROTO_UDP);
        assert_eq!(ip.src_ip(), src_ip);
        assert_eq!(ip.dst_ip(), dst_ip);
        assert!(!ip.is_fragment());

        let udp = UdpHeader::parse(ip.payload()).unwrap();
        assert_eq!(udp.src_port(), 1234);
        assert_eq!(udp.dst_port(), 5678);
        assert_eq!(udp.payload(), payload);
    }

    #[test]
    fn roundtrip_arp_frame() {
        let src_mac = MacAddr([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]);
        let target_ip = Ipv4Addr::new(10, 0, 0, 2);
        let src_ip = Ipv4Addr::new(10, 0, 0, 1);

        let mut buf = [0u8; 256];
        let len = write_arp_frame(
            &mut buf,
            &src_mac,
            &MacAddr::BROADCAST,
            ARP_OP_REQUEST,
            &src_mac,
            src_ip,
            &MacAddr::ZERO,
            target_ip,
        );
        assert_eq!(len, ETH_HEADER_LEN + ARP_PACKET_LEN);

        let eth = EthernetHeader::parse(&buf[..len]).unwrap();
        assert_eq!(eth.ethertype(), ETHERTYPE_ARP);

        let arp = ArpPacket::parse(eth.payload()).unwrap();
        assert_eq!(arp.opcode(), ARP_OP_REQUEST);
        assert_eq!(arp.sender_mac(), src_mac);
        assert_eq!(arp.sender_ip(), src_ip);
        assert_eq!(arp.target_ip(), target_ip);
    }

    #[test]
    fn short_data_rejected() {
        assert!(EthernetHeader::parse(&[0u8; 13]).is_none());
        assert!(Ipv4Header::parse(&[0u8; 19]).is_none());
        assert!(UdpHeader::parse(&[0u8; 7]).is_none());
        assert!(ArpPacket::parse(&[0u8; 27]).is_none());
    }

    #[test]
    fn ipv4_wrong_version() {
        let mut data = [0u8; 20];
        data[0] = 0x60; // version 6
        assert!(Ipv4Header::parse(&data).is_none());
    }
}
