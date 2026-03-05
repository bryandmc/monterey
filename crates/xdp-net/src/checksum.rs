//! IPv4 header checksum (RFC 1071).

/// Compute the IPv4 header checksum over a 20-byte header.
///
/// The checksum field (bytes 10-11) must be zeroed before calling.
pub fn ipv4_checksum(header: &[u8; 20]) -> u16 {
    let mut sum: u32 = 0;
    for i in (0..20).step_by(2) {
        sum += u16::from_be_bytes([header[i], header[i + 1]]) as u32;
    }
    // Fold 32-bit carry into 16-bit.
    while sum >> 16 != 0 {
        sum = (sum & 0xFFFF) + (sum >> 16);
    }
    !(sum as u16)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc_example() {
        // Example from RFC 1071: IP header with known good checksum.
        let mut hdr = [0u8; 20];
        // Version + IHL = 0x45, DSCP/ECN = 0x00
        hdr[0] = 0x45;
        // Total length = 60
        hdr[2] = 0x00;
        hdr[3] = 0x3C;
        // ID
        hdr[4] = 0x1C;
        hdr[5] = 0x46;
        // Flags + Fragment offset = 0x4000 (DF)
        hdr[6] = 0x40;
        hdr[7] = 0x00;
        // TTL = 64, Protocol = TCP (6)
        hdr[8] = 0x40;
        hdr[9] = 0x06;
        // Checksum = 0 (for computation)
        hdr[10] = 0x00;
        hdr[11] = 0x00;
        // Src IP = 172.16.0.1
        hdr[12] = 0xAC;
        hdr[13] = 0x10;
        hdr[14] = 0x00;
        hdr[15] = 0x01;
        // Dst IP = 172.16.0.2
        hdr[16] = 0xAC;
        hdr[17] = 0x10;
        hdr[18] = 0x00;
        hdr[19] = 0x02;

        let cksum = ipv4_checksum(&hdr);
        assert_ne!(cksum, 0);

        // Verify: computing checksum over header WITH checksum filled in should give 0.
        hdr[10] = (cksum >> 8) as u8;
        hdr[11] = cksum as u8;
        assert_eq!(ipv4_checksum(&hdr), 0);
    }
}
