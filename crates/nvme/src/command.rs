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

    /// NVM Compare and Write command (opcode 0x05).
    ///
    /// Atomic compare-and-swap on `num_blocks` LBAs. The data buffer must
    /// contain `[compare_data | write_data]` concatenated (2 * num_blocks * LBA size).
    pub fn compare_and_write(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        Self {
            opcode: 0x05,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32,
            ..Self::zeroed()
        }
    }

    /// NVM Write Zeroes command (opcode 0x08).
    ///
    /// Zero `num_blocks` LBAs without any data transfer.
    pub fn write_zeroes(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        Self {
            opcode: 0x08,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32,
            ..Self::zeroed()
        }
    }

    /// NVM Write Zeroes with deallocate hint (opcode 0x08, bit 25 set).
    ///
    /// Zeros the LBAs and hints the controller it may deallocate the blocks.
    pub fn write_zeroes_dealloc(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        let mut cmd = Self::write_zeroes(nsid, lba, num_blocks);
        cmd.cdw12 |= 1 << 25; // Deallocate bit
        cmd
    }

    /// NVM Verify command (opcode 0x0C).
    ///
    /// Verify media integrity for `num_blocks` LBAs without data transfer.
    pub fn verify(nsid: u32, lba: u64, num_blocks: u16) -> Self {
        Self {
            opcode: 0x0C,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32,
            ..Self::zeroed()
        }
    }

    /// NVM Write with Streams directive (opcode 0x01).
    ///
    /// Writes data with a stream ID for SSD-side data placement.
    /// CDW12 bits 23:20 = 1 (Streams directive type), CDW13 = stream_id.
    pub fn write_stream(nsid: u32, lba: u64, num_blocks: u16, stream_id: u16) -> Self {
        Self {
            opcode: 0x01,
            nsid,
            cdw10: lba as u32,
            cdw11: (lba >> 32) as u32,
            cdw12: (num_blocks - 1) as u32 | (1 << 20), // Directive type = Streams
            cdw13: stream_id as u32,
            ..Self::zeroed()
        }
    }

    /// NVM Write FUA with Streams directive.
    pub fn write_fua_stream(nsid: u32, lba: u64, num_blocks: u16, stream_id: u16) -> Self {
        let mut cmd = Self::write_stream(nsid, lba, num_blocks, stream_id);
        cmd.cdw12 |= 1 << 30; // FUA bit
        cmd
    }

    /// Reservation Register command (opcode 0x0D).
    ///
    /// `action` in bits 2:0 of CDW10 (0=Register, 1=Unregister, 2=Replace).
    pub fn reservation_register(nsid: u32, action: u8) -> Self {
        Self {
            opcode: 0x0D,
            nsid,
            cdw10: (action & 0x07) as u32,
            ..Self::zeroed()
        }
    }

    /// Reservation Report command (opcode 0x0E).
    ///
    /// `num_dwords` = number of dwords to return (size of report buffer / 4 - 1).
    pub fn reservation_report(nsid: u32, num_dwords: u32) -> Self {
        Self {
            opcode: 0x0E,
            nsid,
            cdw10: num_dwords,
            ..Self::zeroed()
        }
    }

    /// Reservation Acquire command (opcode 0x11).
    ///
    /// `action` in bits 2:0, reservation `type_` in bits 15:8 of CDW10.
    pub fn reservation_acquire(nsid: u32, action: u8, type_: u8) -> Self {
        Self {
            opcode: 0x11,
            nsid,
            cdw10: (action & 0x07) as u32 | ((type_ as u32) << 8),
            ..Self::zeroed()
        }
    }

    /// Reservation Release command (opcode 0x15).
    ///
    /// `action` in bits 2:0, reservation `type_` in bits 15:8 of CDW10.
    pub fn reservation_release(nsid: u32, action: u8, type_: u8) -> Self {
        Self {
            opcode: 0x15,
            nsid,
            cdw10: (action & 0x07) as u32 | ((type_ as u32) << 8),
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
        assert_eq!(cmd.cdw11, 0); // LBA high
        assert_eq!(cmd.cdw12, 7); // num_blocks - 1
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
    fn nvme_cmd_compare_and_write() {
        let cmd = NvmeCommand::compare_and_write(1, 50, 4);
        assert_eq!(cmd.opcode, 0x05);
        assert_eq!(cmd.nsid, 1);
        assert_eq!(cmd.cdw10, 50);
        assert_eq!(cmd.cdw12, 3); // 4 - 1
    }

    #[test]
    fn nvme_cmd_write_zeroes() {
        let cmd = NvmeCommand::write_zeroes(1, 100, 8);
        assert_eq!(cmd.opcode, 0x08);
        assert_eq!(cmd.cdw10, 100);
        assert_eq!(cmd.cdw12, 7); // 8 - 1
        assert!(cmd.cdw12 & (1 << 25) == 0, "dealloc bit should not be set");
    }

    #[test]
    fn nvme_cmd_write_zeroes_dealloc() {
        let cmd = NvmeCommand::write_zeroes_dealloc(1, 100, 8);
        assert_eq!(cmd.opcode, 0x08);
        assert_eq!(cmd.cdw12 & 0xFFFF, 7); // 8 - 1
        assert!(cmd.cdw12 & (1 << 25) != 0, "dealloc bit should be set");
    }

    #[test]
    fn nvme_cmd_verify() {
        let cmd = NvmeCommand::verify(1, 200, 16);
        assert_eq!(cmd.opcode, 0x0C);
        assert_eq!(cmd.cdw10, 200);
        assert_eq!(cmd.cdw12, 15); // 16 - 1
    }

    #[test]
    fn nvme_cmd_write_stream() {
        let cmd = NvmeCommand::write_stream(1, 0, 1, 42);
        assert_eq!(cmd.opcode, 0x01);
        assert_eq!(cmd.cdw12 & (0xF << 20), 1 << 20, "Streams directive type");
        assert_eq!(cmd.cdw13, 42);
    }

    #[test]
    fn nvme_cmd_write_fua_stream() {
        let cmd = NvmeCommand::write_fua_stream(1, 0, 1, 7);
        assert_eq!(cmd.opcode, 0x01);
        assert!(cmd.cdw12 & (1 << 30) != 0, "FUA bit should be set");
        assert_eq!(cmd.cdw12 & (0xF << 20), 1 << 20, "Streams directive type");
        assert_eq!(cmd.cdw13, 7);
    }

    #[test]
    fn nvme_cmd_reservation_register() {
        let cmd = NvmeCommand::reservation_register(1, 2);
        assert_eq!(cmd.opcode, 0x0D);
        assert_eq!(cmd.cdw10 & 0x07, 2);
    }

    #[test]
    fn nvme_cmd_reservation_report() {
        let cmd = NvmeCommand::reservation_report(1, 1023);
        assert_eq!(cmd.opcode, 0x0E);
        assert_eq!(cmd.cdw10, 1023);
    }

    #[test]
    fn nvme_cmd_reservation_acquire() {
        let cmd = NvmeCommand::reservation_acquire(1, 0, 3);
        assert_eq!(cmd.opcode, 0x11);
        assert_eq!(cmd.cdw10 & 0x07, 0); // action
        assert_eq!((cmd.cdw10 >> 8) & 0xFF, 3); // type
    }

    #[test]
    fn nvme_cmd_reservation_release() {
        let cmd = NvmeCommand::reservation_release(1, 1, 5);
        assert_eq!(cmd.opcode, 0x15);
        assert_eq!(cmd.cdw10 & 0x07, 1); // action
        assert_eq!((cmd.cdw10 >> 8) & 0xFF, 5); // type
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
        assert_eq!(cmd.cdw10, 42); // Low 32 bits
        assert_eq!(cmd.cdw11, 1); // High 32 bits
    }
}
