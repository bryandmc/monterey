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
///
/// These are `_IOWR('N', nr, struct nvme_uring_cmd)` ioctl numbers from
/// `<linux/nvme_ioctl.h>`. The kernel's NVMe uring_cmd handler dispatches
/// on these values directly.
pub const NVME_URING_CMD_IO: u32 = 0xC048_4E80;
pub const NVME_URING_CMD_IO_VEC: u32 = 0xC048_4E81;
pub const NVME_URING_CMD_ADMIN: u32 = 0xC048_4E82;

/// Synchronous ioctl for NVMe admin passthrough.
///
/// `_IOWR('N', 0x41, struct nvme_passthru_cmd)` — works on both controller
/// (`/dev/nvmeX`) and namespace (`/dev/ngXnY`) character devices. Used for
/// one-time setup commands (Identify) since namespace devices do not support
/// admin commands via `IORING_OP_URING_CMD`.
pub const NVME_IOCTL_ADMIN_CMD: libc::c_ulong = 0xC048_4E41;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nvme_cmd_read() {
        let cmd = NvmeCommand::read(1, 100, 8);
        assert_eq!(cmd.opcode, 0x02);
        assert_eq!(cmd.nsid, 1);
        assert_eq!(cmd.cdw10, 100); // LBA low
        assert_eq!(cmd.cdw11, 0);   // LBA high
        assert_eq!(cmd.cdw12, 7);   // num_blocks - 1
    }

    #[test]
    fn nvme_cmd_write() {
        let cmd = NvmeCommand::write(2, 200, 4);
        assert_eq!(cmd.opcode, 0x01);
        assert_eq!(cmd.nsid, 2);
        assert_eq!(cmd.cdw10, 200);
        assert_eq!(cmd.cdw12, 3); // 4 - 1
    }

    #[test]
    fn nvme_cmd_write_fua() {
        let cmd = NvmeCommand::write_fua(1, 0, 1);
        assert_eq!(cmd.opcode, 0x01);
        assert!(cmd.cdw12 & (1 << 30) != 0, "FUA bit not set");
    }

    #[test]
    fn nvme_cmd_flush() {
        let cmd = NvmeCommand::flush(3);
        assert_eq!(cmd.opcode, 0x00);
        assert_eq!(cmd.nsid, 3);
    }

    #[test]
    fn nvme_cmd_dataset_management() {
        let cmd = NvmeCommand::dataset_management(1, 4);
        assert_eq!(cmd.opcode, 0x09);
        assert_eq!(cmd.cdw10, 3); // num_ranges - 1
        assert_eq!(cmd.cdw11, 0x04); // AD bit
    }

    #[test]
    fn nvme_cmd_admin_identify_ns() {
        let cmd = NvmeCommand::admin_identify_ns(1);
        assert_eq!(cmd.opcode, 0x06);
        assert_eq!(cmd.nsid, 1);
        assert_eq!(cmd.cdw10, 0x00);
    }

    #[test]
    fn nvme_cmd_admin_identify_ctrl() {
        let cmd = NvmeCommand::admin_identify_ctrl();
        assert_eq!(cmd.opcode, 0x06);
        assert_eq!(cmd.nsid, 0xFFFF_FFFF);
        assert_eq!(cmd.cdw10, 0x01);
    }

    #[test]
    fn nvme_cmd_zeroed() {
        let cmd = NvmeCommand::zeroed();
        let bytes = cmd.as_bytes();
        assert!(bytes.iter().all(|&b| b == 0));
    }

    #[test]
    fn nvme_cmd_as_bytes_len() {
        let cmd = NvmeCommand::zeroed();
        assert_eq!(cmd.as_bytes().len(), std::mem::size_of::<NvmeCommand>());
    }

    #[test]
    fn nvme_cmd_read_large_lba() {
        let lba: u64 = (1u64 << 32) + 42;
        let cmd = NvmeCommand::read(1, lba, 1);
        assert_eq!(cmd.cdw10, 42);      // Low 32 bits
        assert_eq!(cmd.cdw11, 1);       // High 32 bits
    }
}
