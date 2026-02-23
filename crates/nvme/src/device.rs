//! NVMe device handle: open, discover, and configure.

use std::path::{Path, PathBuf};

use monterey_buffers::{SharedBufferPool, current_buf_pool};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::command::{NvmeCommand, NVME_IOCTL_ADMIN_CMD};
use crate::error::NvmeError;
use crate::params::NvmeDeviceParams;

/// An opened NVMe device ready for passthrough I/O.
///
/// `!Send` — bound to the core that opened it.
pub struct NvmeDevice {
    /// Character device path (e.g., `/dev/ng0n1`)
    path: PathBuf,

    /// Fixed fd registered with this core's reactor.
    fixed_fd: FixedFd,

    /// NVMe namespace ID (typically 1).
    nsid: u32,

    /// Device parameters discovered at open time via Identify Namespace.
    params: NvmeDeviceParams,

    /// Reference to this core's buffer pool.
    buf_pool: SharedBufferPool,
}

impl NvmeDevice {
    /// Open an NVMe character device and discover its parameters.
    ///
    /// Issues an Identify Namespace admin command to populate device parameters
    /// (LBA size, namespace size, optimal I/O boundary, etc.).
    ///
    /// Must be called from a monterey core thread (uses `current_buf_pool()`).
    pub async fn open(path: &Path) -> Result<Self, NvmeError> {
        // Open the character device via io_uring IORING_OP_OPENAT.
        let path_cstr = std::ffi::CString::new(path.to_str().unwrap())
            .map_err(|e| NvmeError::KernelError(std::io::Error::other(e)))?;

        let slot_id = CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().expect("NvmeDevice::open: reactor not initialized");

            let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

            let sqe = io_uring::opcode::OpenAt::new(
                io_uring::types::Fd(libc::AT_FDCWD),
                path_cstr.as_ptr(),
            )
            .flags(libc::O_RDWR)
            .build()
            .user_data(ud);

            reactor.push_sqe(sqe);
            slot_id
        });

        let (result, _) = YieldOnCompletion::new(slot_id).await;
        let raw_fd = check_io_result(result)
            .map_err(NvmeError::KernelError)?;

        // Register as a fixed fd with the reactor.
        let fixed_fd = CURRENT_REACTOR.with(|r| {
            r.borrow_mut()
                .as_mut()
                .expect("NvmeDevice::open: reactor not initialized")
                .register_files_all(&[raw_fd])
        })
        .map_err(NvmeError::KernelError)?[0];

        // ── Identify Namespace via ioctl ────────────────────────────────────
        //
        // The namespace generic device (/dev/ngXnY) does not support admin
        // commands via IORING_OP_URING_CMD — only I/O commands are accepted
        // through uring_cmd. Use a synchronous ioctl for this one-time setup.
        let buf_pool = current_buf_pool();
        let nsid = 1u32;
        let mut identify_buf = vec![0u8; 4096];
        let mut cmd = NvmeCommand::admin_identify_ns(nsid);
        cmd.addr = identify_buf.as_mut_ptr() as u64;
        cmd.data_len = 4096;

        let ret = unsafe {
            libc::ioctl(raw_fd, NVME_IOCTL_ADMIN_CMD, &cmd)
        };
        if ret != 0 {
            unsafe { libc::close(raw_fd) };
            return Err(NvmeError::KernelError(std::io::Error::last_os_error()));
        }

        let params = NvmeDeviceParams::from_identify_namespace(&identify_buf);

        Ok(Self {
            path: path.to_path_buf(),
            fixed_fd,
            nsid,
            params,
            buf_pool,
        })
    }

    pub fn fixed_fd(&self) -> FixedFd {
        self.fixed_fd
    }

    pub fn nsid(&self) -> u32 {
        self.nsid
    }

    pub fn params(&self) -> &NvmeDeviceParams {
        &self.params
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn buf_pool(&self) -> &SharedBufferPool {
        &self.buf_pool
    }
}
