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

    /// Compare and Write command failed: on-disk data did not match expected.
    CompareFailure,

    /// Buffer is too small for the requested operation.
    BufferTooSmall { needed: usize, provided: usize },
}

impl NvmeError {
    /// True if this error is potentially retryable (DNR bit not set).
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::CommandError { dnr, .. } => !dnr,
            Self::NoBufferAvailable => true,
            Self::CompareFailure => false,
            Self::BufferTooSmall { .. } => false,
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
            Self::CommandError {
                status_code_type,
                status_code,
                dnr,
                ..
            } => {
                write!(
                    f,
                    "NVMe command error: SCT={:#x} SC={:#x} DNR={}",
                    status_code_type, status_code, dnr
                )
            }
            Self::KernelError(e) => write!(f, "kernel error: {}", e),
            Self::NoBufferAvailable => write!(f, "no buffer available"),
            Self::LbaOutOfRange {
                lba,
                num_blocks,
                ns_size,
            } => {
                write!(
                    f,
                    "LBA out of range: lba={} blocks={} ns_size={}",
                    lba, num_blocks, ns_size
                )
            }
            Self::ExceedsMdts { requested, mdts } => {
                write!(f, "transfer size {} exceeds MDTS {}", requested, mdts)
            }
            Self::Misaligned {
                addr,
                size,
                required,
            } => {
                write!(
                    f,
                    "misaligned: addr={:#x} size={} required={}",
                    addr, size, required
                )
            }
            Self::CompareFailure => {
                write!(f, "compare and write: on-disk data did not match expected")
            }
            Self::BufferTooSmall { needed, provided } => {
                write!(
                    f,
                    "buffer too small: needed {} bytes, provided {}",
                    needed, provided
                )
            }
        }
    }
}

impl std::error::Error for NvmeError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nvme_error_is_retryable() {
        let err = NvmeError::CommandError {
            status_code_type: 0,
            status_code: 1,
            dnr: false,
            more: false,
        };
        assert!(err.is_retryable());
    }

    #[test]
    fn nvme_error_not_retryable() {
        let err = NvmeError::CommandError {
            status_code_type: 0,
            status_code: 1,
            dnr: true,
            more: false,
        };
        assert!(!err.is_retryable());
    }

    #[test]
    fn nvme_error_no_buffer_is_retryable() {
        assert!(NvmeError::NoBufferAvailable.is_retryable());
    }

    #[test]
    fn nvme_error_lba_out_of_range_not_retryable() {
        let err = NvmeError::LbaOutOfRange {
            lba: 0,
            num_blocks: 1,
            ns_size: 0,
        };
        assert!(!err.is_retryable());
    }

    #[test]
    fn nvme_error_from_kernel_result_negative() {
        match NvmeError::from_kernel_result(-libc::EIO) {
            NvmeError::KernelError(e) => {
                assert_eq!(e.raw_os_error(), Some(libc::EIO));
            }
            other => panic!("expected KernelError, got {:?}", other),
        }
    }

    #[test]
    fn nvme_error_from_kernel_result_zero() {
        match NvmeError::from_kernel_result(0) {
            NvmeError::CommandError {
                status_code_type,
                status_code,
                dnr,
                more,
            } => {
                assert_eq!(status_code_type, 0);
                assert_eq!(status_code, 0);
                assert!(!dnr);
                assert!(!more);
            }
            other => panic!("expected CommandError, got {:?}", other),
        }
    }

    #[test]
    fn nvme_error_display() {
        let err = NvmeError::CommandError {
            status_code_type: 0x1,
            status_code: 0x80,
            dnr: true,
            more: false,
        };
        let msg = format!("{}", err);
        assert!(msg.contains("SCT="));
        assert!(msg.contains("SC="));
        assert!(msg.contains("DNR=true"));
    }

    #[test]
    fn nvme_error_from_kernel_result_with_status_bits() {
        // Construct a positive result with known status bits:
        // DNR=1 (bit 30), SCT=1 (bits 27:25), SC=0x42 (bits 24:17)
        let result: i32 = (1 << 30) | (1 << 25) | (0x42 << 17);
        match NvmeError::from_kernel_result(result) {
            NvmeError::CommandError {
                status_code_type,
                status_code,
                dnr,
                ..
            } => {
                assert_eq!(status_code_type, 1);
                assert_eq!(status_code, 0x42);
                assert!(dnr);
            }
            other => panic!("expected CommandError, got {:?}", other),
        }
    }
}
