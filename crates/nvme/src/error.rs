//! NVMe error types and status code decoding.

use std::io;

/// Errors from NVMe passthrough operations.
#[derive(Debug)]
pub enum NvmeError {
    /// NVMe command completed with a non-zero status code.
    CommandError {
        status_code_type: u8, // SCT field
        status_code: u8,      // SC field
        dnr: bool,            // Do Not Retry
        more: bool,           // More information available
    },

    /// The kernel returned an error (not an NVMe completion status).
    KernelError(io::Error),

    /// No buffer available in the pool.
    NoBufferAvailable,

    /// LBA range is out of bounds for this namespace.
    LbaOutOfRange {
        lba: u64,
        num_blocks: u16,
        ns_size: u64,
    },

    /// Transfer size exceeds MDTS.
    ExceedsMdts { requested: usize, mdts: usize },

    /// Buffer address or size is not properly aligned.
    Misaligned {
        addr: usize,
        size: usize,
        required: usize,
    },
}

impl NvmeError {
    /// True if this error is potentially retryable (DNR bit not set).
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::CommandError { dnr, .. } => !dnr,
            Self::NoBufferAvailable => true,
            _ => false,
        }
    }

    /// Decode a kernel CQE result into an `NvmeError`.
    pub fn from_kernel_result(result: i32) -> Self {
        if result < 0 {
            Self::KernelError(io::Error::from_raw_os_error(-result))
        } else {
            // NVMe status is packed in the upper bits of a positive result.
            Self::CommandError {
                status_code_type: ((result >> 25) & 0x7) as u8,
                status_code: ((result >> 17) & 0xFF) as u8,
                dnr: (result >> 30) & 1 != 0,
                more: (result >> 29) & 1 != 0,
            }
        }
    }
}

impl std::fmt::Display for NvmeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CommandError { status_code_type, status_code, dnr, .. } => {
                write!(
                    f,
                    "NVMe command error: SCT={:#x} SC={:#x} DNR={}",
                    status_code_type, status_code, dnr
                )
            }
            Self::KernelError(e) => write!(f, "kernel error: {}", e),
            Self::NoBufferAvailable => write!(f, "no buffer available"),
            Self::LbaOutOfRange { lba, num_blocks, ns_size } => {
                write!(f, "LBA out of range: lba={} blocks={} ns_size={}", lba, num_blocks, ns_size)
            }
            Self::ExceedsMdts { requested, mdts } => {
                write!(f, "transfer size {} exceeds MDTS {}", requested, mdts)
            }
            Self::Misaligned { addr, size, required } => {
                write!(f, "misaligned: addr={:#x} size={} required={}", addr, size, required)
            }
        }
    }
}

impl std::error::Error for NvmeError {}
