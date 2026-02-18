//! NVMe command builder.
//!
//! Constructs raw NVM I/O and admin commands for passthrough via io_uring.

/// Raw NVMe command structure.
///
/// Matches the kernel `nvme_passthru_cmd64` layout expected by `NVME_URING_CMD_IO`.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct NvmeCommand {
    pub opcode: u8,
    pub flags: u8,
    pub rsvd1: u16,
    pub nsid: u32,
    pub cdw2: u32,
    pub cdw3: u32,
    pub metadata: u64,
    pub addr: u64,
    pub metadata_len: u32,
    pub data_len: u32,
    pub cdw10: u32,
    pub cdw11: u32,
    pub cdw12: u32,
    pub cdw13: u32,
    pub cdw14: u32,
    pub cdw15: u32,
    pub timeout_ms: u32,
    pub result: u32,
}

impl NvmeCommand {
    /// Create a zeroed NvmeCommand.
    pub fn zeroed() -> Self {
        Self::default()
    }

    /// NVM Read command (opcode 0x02).
    pub fn read(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        Self {
            opcode: 0x02,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32, // 0-based count
            ..Self::zeroed()
        }
    }

    /// NVM Write command (opcode 0x01).
    pub fn write(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        Self {
            opcode: 0x01,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32,
            ..Self::zeroed()
        }
    }

    /// NVM Write with Force Unit Access (FUA) — data hits persistent media.
    pub fn write_fua(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        let mut cmd = Self::write(nsid, lba, num_blocks);
        cmd.cdw12 |= 1 << 30; // FUA bit
        cmd
    }

    /// NVM Flush — commit volatile write cache to persistent media.
    pub fn flush(nsid: u32) -> Self {
        Self {
            opcode: 0x00,
            nsid,
            ..Self::zeroed()
        }
    }

    /// Dataset Management (TRIM / deallocate ranges).
    pub fn dataset_management(nsid: u32, num_ranges: u16) -> Self {
        Self {
            opcode: 0x09,
            nsid,
            cdw10: (num_ranges - 1) as u32,
            cdw11: 0x04, // AD (Attribute – Deallocate)
            ..Self::zeroed()
        }
    }

    /// Identify Namespace admin command.
    pub fn admin_identify_ns(nsid: u32) -> Self {
        Self {
            opcode: 0x06, // Identify
            nsid,
            cdw10: 0x00, // CNS = 0x00 (Identify Namespace)
            ..Self::zeroed()
        }
    }

    /// Identify Controller admin command.
    pub fn admin_identify_ctrl() -> Self {
        Self {
            opcode: 0x06,
            nsid: 0xFFFF_FFFF,
            cdw10: 0x01, // CNS = 0x01 (Identify Controller)
            ..Self::zeroed()
        }
    }

    /// Return the command as a byte slice.
    pub fn as_bytes(&self) -> &[u8] {
        // SAFETY: NvmeCommand is #[repr(C)] and POD.
        unsafe {
            std::slice::from_raw_parts(
                self as *const Self as *const u8,
                std::mem::size_of::<Self>(),
            )
        }
    }
}

/// io_uring `URING_CMD` subcommand codes for NVMe.
pub const NVME_URING_CMD_IO: u32 = 0x44;
pub const NVME_URING_CMD_IO_VEC: u32 = 0x45;
pub const NVME_URING_CMD_ADMIN: u32 = 0x40;
