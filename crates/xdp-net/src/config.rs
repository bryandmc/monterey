//! Configuration for the XDP network stack.

use std::io;
use std::net::Ipv4Addr;

use monterey_xdp::XdpConfig;

use crate::header::MacAddr;

/// Configuration for [`XdpNetStack`](crate::stack::XdpNetStack).
pub struct XdpNetConfig {
    /// AF_XDP socket configuration.
    pub xdp: XdpConfig,
    /// Our IPv4 address.
    pub ip: Ipv4Addr,
    /// Our MAC address. If `MacAddr::ZERO`, auto-detected from the interface.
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

/// Read the MAC address of a network interface from sysfs.
pub fn read_interface_mac(interface: &str) -> io::Result<MacAddr> {
    let path = format!("/sys/class/net/{interface}/address");
    let contents = std::fs::read_to_string(&path).map_err(|e| {
        io::Error::new(
            e.kind(),
            format!("failed to read MAC from {path}: {e}"),
        )
    })?;
    parse_mac(contents.trim()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid MAC in {path}: {contents:?}"),
        )
    })
}

/// Parse "aa:bb:cc:dd:ee:ff" into a MacAddr.
fn parse_mac(s: &str) -> Option<MacAddr> {
    let parts: Vec<&str> = s.split(':').collect();
    if parts.len() != 6 {
        return None;
    }
    let mut mac = [0u8; 6];
    for (i, part) in parts.iter().enumerate() {
        mac[i] = u8::from_str_radix(part, 16).ok()?;
    }
    Some(MacAddr(mac))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_mac_valid() {
        let mac = parse_mac("de:ad:be:ef:00:01").unwrap();
        assert_eq!(mac, MacAddr([0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01]));
    }

    #[test]
    fn parse_mac_invalid() {
        assert!(parse_mac("not-a-mac").is_none());
        assert!(parse_mac("aa:bb:cc:dd:ee").is_none());
        assert!(parse_mac("aa:bb:cc:dd:ee:gg").is_none());
    }
}
