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
        if addr % self.lba_size != 0 || size % self.lba_size != 0 {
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
        let lba_size = if lba_size_log2 > 0 { 1usize << lba_size_log2 } else { 512 };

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
        }
    }
}
