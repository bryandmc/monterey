//! Userspace UDP/IPv4 network stack over AF_XDP.
//!
//! Provides zero-copy async UDP I/O that bypasses the kernel network stack
//! entirely. Parses Ethernet/IPv4/UDP, handles ARP automatically, and routes
//! datagrams to bound sockets.
//!
//! # Quick Start
//!
//! ```rust,ignore
//! use monterey_xdp_net::{XdpNetStack, XdpNetConfig, MacAddr};
//! use monterey_xdp::{XdpConfig, XdpPollMode};
//! use std::net::Ipv4Addr;
//!
//! let stack = XdpNetStack::new(XdpNetConfig {
//!     xdp: XdpConfig { interface: "eth0".into(), ..Default::default() },
//!     ip: Ipv4Addr::new(10, 0, 0, 1),
//!     mac: MacAddr([0x00, 0x11, 0x22, 0x33, 0x44, 0x55]),
//!     ..Default::default()
//! }).await.unwrap();
//!
//! let mut udp = stack.bind_udp(8080).unwrap();
//! let msg = udp.recv_from().await.unwrap();
//! udp.send_to_with_mac(b"reply", &msg.peer).unwrap();
//! ```

pub mod arp;
pub mod checksum;
pub mod config;
pub mod header;
pub mod stack;
pub mod udp;

// Public API re-exports.
pub use config::{read_interface_mac, XdpNetConfig};
pub use header::{MacAddr, UdpPeer};
pub use stack::XdpNetStack;
pub use udp::{ReceivedDatagram, XdpBuf, XdpUdpSocket};
