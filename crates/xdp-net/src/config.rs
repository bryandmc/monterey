//! Configuration for the XDP network stack.

use std::net::Ipv4Addr;

use monterey_xdp::XdpConfig;

use crate::header::MacAddr;

/// Configuration for [`XdpNetStack`](crate::stack::XdpNetStack).
pub struct XdpNetConfig {
    /// AF_XDP socket configuration.
    pub xdp: XdpConfig,
    /// Our IPv4 address.
    pub ip: Ipv4Addr,
    /// Our MAC address.
    pub mac: MacAddr,
    /// Gateway MAC for off-link traffic. If `None`, only on-link traffic is supported.
    pub gateway_mac: Option<MacAddr>,
    /// Maximum UDP payload size. Default: 1472 (MTU 1500 - 20B IP - 8B UDP).
    pub max_payload_size: usize,
}

impl Default for XdpNetConfig {
    fn default() -> Self {
        Self {
            xdp: XdpConfig::default(),
            ip: Ipv4Addr::UNSPECIFIED,
            mac: MacAddr::ZERO,
            gateway_mac: None,
            max_payload_size: 1472,
        }
    }
}
