//! NVMe passthrough subsystem for the monterey runtime.
//!
//! Submits raw NVM commands through `IORING_OP_URING_CMD` via the `/dev/ngX`
//! character device interface, completely bypassing the Linux block layer.

pub mod command;
pub mod device;
pub mod error;
pub mod params;
pub mod passthru;

pub use command::NvmeCommand;
pub use device::NvmeDevice;
pub use error::NvmeError;
pub use params::NvmeDeviceParams;
pub use passthru::{
    nvme_compare_and_write, nvme_flush, nvme_passthru, nvme_read, nvme_reservation_acquire,
    nvme_reservation_register, nvme_reservation_release, nvme_reservation_report, nvme_verify,
    nvme_write, nvme_write_fua, nvme_write_fua_stream, nvme_write_stream, nvme_write_zeroes,
    nvme_write_zeroes_dealloc, NvmeResult,
};
