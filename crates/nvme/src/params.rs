//! NVMe device parameters and validation helpers.

use crate::error::NvmeError;

/// Device parameters discovered from the NVMe Identify Namespace response.
#[derive(Clone, Debug)]
pub struct NvmeDeviceParams {
    /// Logical Block Address size in bytes (e.g., 512 or 4096).
    pub lba_size: usize,

    /// Namespace Optimal I/O Boundary in blocks (0 = no recommendation).
    pub noiob: u32,

    /// Maximum Data Transfer Size in bytes.
    pub mdts: usize,

    /// Metadata size per LBA in bytes (0 = no metadata support).
    pub metadata_size: u16,

    /// Total namespace size in LBAs.
    pub ns_size: u64,

    /// Number of I/O queues supported.
    pub num_io_queues: u16,

    /// Volatile Write Cache present and enabled.
    pub vwc_enabled: bool,

    /// Atomic Write Unit Power Fail in LBAs (0-based, so actual unit = awupf + 1).
    /// 0 means the device guarantees single-LBA atomicity only.
    pub awupf: u16,
}

impl NvmeDeviceParams {
    /// Check that an LBA range is valid for this namespace.
    pub fn validate_lba(&self, lba: u64, num_blocks: u16) -> Result<(), NvmeError> {
        if lba + num_blocks as u64 > self.ns_size {
            return Err(NvmeError::LbaOutOfRange {
                lba,
                num_blocks,
                ns_size: self.ns_size,
            });
        }
        Ok(())
    }

    /// Check that a transfer size doesn't exceed MDTS.
    pub fn validate_transfer(&self, bytes: usize) -> Result<(), NvmeError> {
        if bytes > self.mdts {
            return Err(NvmeError::ExceedsMdts {
                requested: bytes,
                mdts: self.mdts,
            });
        }
        Ok(())
    }

    /// Check alignment of a buffer address and size against the LBA size.
    pub fn validate_alignment(&self, addr: usize, size: usize) -> Result<(), NvmeError> {
        if !addr.is_multiple_of(self.lba_size) || !size.is_multiple_of(self.lba_size) {
            return Err(NvmeError::Misaligned {
                addr,
                size,
                required: self.lba_size,
            });
        }
        Ok(())
    }

    /// Return the optimal I/O size in bytes.
    /// Falls back to one LBA if `noiob` is not set.
    pub fn optimal_io_bytes(&self) -> usize {
        if self.noiob > 0 {
            self.noiob as usize * self.lba_size
        } else {
            self.lba_size
        }
    }

    /// Parse device parameters from a raw 4096-byte Identify Namespace response.
    pub fn from_identify_namespace(data: &[u8]) -> Self {
        assert!(data.len() >= 128, "Identify Namespace data too short");

        // NSZE — Namespace Size (offset 0, 8 bytes)
        let ns_size = u64::from_le_bytes(data[0..8].try_into().unwrap());

        // NOIOB — Namespace Optimal I/O Boundary (offset 16, 4 bytes)
        let noiob = u32::from_le_bytes(data[16..20].try_into().unwrap());

        // LBAF[0] — LBA Format 0 (offset 128, 4 bytes per entry)
        // LBADS field (bits 23:16) gives log2(LBA size)
        let lbaf0 = u32::from_le_bytes(data[128..132].try_into().unwrap());
        let lba_size_log2 = (lbaf0 >> 16) & 0xFF;
        let lba_size = if lba_size_log2 > 0 {
            1usize << lba_size_log2
        } else {
            512
        };

        // MS — Metadata Size (bits 15:0 of LBAF[0])
        let metadata_size = (lbaf0 & 0xFFFF) as u16;

        Self {
            lba_size,
            noiob,
            // MDTS comes from Identify Controller; use a conservative default.
            mdts: 128 * 1024,
            metadata_size,
            ns_size,
            num_io_queues: 1,
            vwc_enabled: false,
            awupf: 0,
        }
    }

    /// Apply fields from a 4096-byte Identify Controller response.
    ///
    /// Extracts MDTS (byte 77), VWC (byte 525 bit 0), and AWUPF (bytes 520-521).
    /// Call this after `from_identify_namespace` to override conservative defaults.
    pub fn apply_identify_controller(&mut self, data: &[u8; 4096]) {
        // MDTS — Maximum Data Transfer Size (byte 77).
        // Value is in units of 2^N * MPSMIN (4KiB). 0 = no limit reported.
        let mdts_raw = data[77];
        if mdts_raw > 0 {
            // Cap at 24 to avoid overflow (16 MiB is more than generous).
            let shift = (mdts_raw as u32).min(24);
            self.mdts = (1usize << shift) * 4096;
        }

        // AWUPF — Atomic Write Unit Power Fail (bytes 520-521, LE u16, 0-based).
        self.awupf = u16::from_le_bytes([data[520], data[521]]);

        // VWC — Volatile Write Cache (byte 525, bit 0).
        self.vwc_enabled = data[525] & 1 != 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_params() -> NvmeDeviceParams {
        NvmeDeviceParams {
            lba_size: 4096,
            noiob: 16,
            mdts: 128 * 1024,
            metadata_size: 0,
            ns_size: 1_000_000,
            num_io_queues: 4,
            vwc_enabled: true,
            awupf: 0,
        }
    }

    #[test]
    fn validate_lba_in_range() {
        let params = test_params();
        assert!(params.validate_lba(0, 100).is_ok());
        assert!(params.validate_lba(999_990, 10).is_ok());
    }

    #[test]
    fn validate_lba_out_of_range() {
        let params = test_params();
        match params.validate_lba(999_999, 2) {
            Err(NvmeError::LbaOutOfRange {
                lba,
                num_blocks,
                ns_size,
            }) => {
                assert_eq!(lba, 999_999);
                assert_eq!(num_blocks, 2);
                assert_eq!(ns_size, 1_000_000);
            }
            other => panic!("expected LbaOutOfRange, got {:?}", other),
        }
    }

    #[test]
    fn validate_transfer_ok() {
        let params = test_params();
        assert!(params.validate_transfer(128 * 1024).is_ok());
        assert!(params.validate_transfer(1).is_ok());
    }

    #[test]
    fn validate_transfer_exceeds_mdts() {
        let params = test_params();
        match params.validate_transfer(128 * 1024 + 1) {
            Err(NvmeError::ExceedsMdts { requested, mdts }) => {
                assert_eq!(requested, 128 * 1024 + 1);
                assert_eq!(mdts, 128 * 1024);
            }
            other => panic!("expected ExceedsMdts, got {:?}", other),
        }
    }

    #[test]
    fn validate_alignment_ok() {
        let params = test_params();
        assert!(params.validate_alignment(4096, 8192).is_ok());
        assert!(params.validate_alignment(0, 4096).is_ok());
    }

    #[test]
    fn validate_alignment_bad() {
        let params = test_params();
        match params.validate_alignment(4097, 4096) {
            Err(NvmeError::Misaligned {
                addr,
                size,
                required,
            }) => {
                assert_eq!(addr, 4097);
                assert_eq!(size, 4096);
                assert_eq!(required, 4096);
            }
            other => panic!("expected Misaligned, got {:?}", other),
        }
    }

    #[test]
    fn optimal_io_bytes_with_noiob() {
        let params = test_params();
        assert_eq!(params.optimal_io_bytes(), 16 * 4096);
    }

    #[test]
    fn optimal_io_bytes_without_noiob() {
        let mut params = test_params();
        params.noiob = 0;
        // Falls back to lba_size when noiob is 0.
        assert_eq!(params.optimal_io_bytes(), 4096);
    }

    #[test]
    fn apply_identify_controller_sets_fields() {
        let mut params = test_params();
        let mut ctrl_data = [0u8; 4096];

        // MDTS at byte 77: value 5 → (1 << 5) * 4096 = 131072 = 128 KiB
        ctrl_data[77] = 5;
        // AWUPF at bytes 520-521: value 7 (LE u16)
        ctrl_data[520] = 7;
        ctrl_data[521] = 0;
        // VWC at byte 525, bit 0
        ctrl_data[525] = 0x01;

        params.apply_identify_controller(&ctrl_data);
        assert_eq!(params.mdts, (1 << 5) * 4096);
        assert_eq!(params.awupf, 7);
        assert!(params.vwc_enabled);
    }

    #[test]
    fn apply_identify_controller_mdts_zero_keeps_default() {
        let mut params = test_params();
        let ctrl_data = [0u8; 4096]; // mdts=0 → keep default

        params.apply_identify_controller(&ctrl_data);
        assert_eq!(params.mdts, 128 * 1024); // unchanged
    }

    #[test]
    fn apply_identify_controller_vwc_disabled() {
        let mut params = test_params();
        let mut ctrl_data = [0u8; 4096];
        ctrl_data[525] = 0x00; // VWC not present

        params.apply_identify_controller(&ctrl_data);
        assert!(!params.vwc_enabled);
    }

    #[test]
    fn from_identify_namespace() {
        let mut data = vec![0u8; 4096];
        // NSZE at offset 0 (8 bytes LE)
        let ns_size: u64 = 500_000;
        data[0..8].copy_from_slice(&ns_size.to_le_bytes());
        // NOIOB at offset 16 (4 bytes LE)
        let noiob: u32 = 32;
        data[16..20].copy_from_slice(&noiob.to_le_bytes());
        // LBAF[0] at offset 128 (4 bytes LE)
        // LBADS = 12 (log2(4096)) in bits 23:16, MS = 0
        let lbaf0: u32 = 12 << 16;
        data[128..132].copy_from_slice(&lbaf0.to_le_bytes());

        let params = NvmeDeviceParams::from_identify_namespace(&data);
        assert_eq!(params.ns_size, 500_000);
        assert_eq!(params.noiob, 32);
        assert_eq!(params.lba_size, 4096);
        assert_eq!(params.metadata_size, 0);
    }
}
