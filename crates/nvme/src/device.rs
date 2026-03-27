//! NVMe device handle: open, discover, and configure.

use std::path::{Path, PathBuf};

use monterey_buffers::SharedWaitingPool;
use monterey_reactor::submit::{check_io_result, YieldOnCompletion};
use monterey_reactor::{waiting_pool, with_reactor_mut, FixedFd};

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
    buf_pool: SharedWaitingPool,
}

impl NvmeDevice {
    /// Open an NVMe character device and discover its parameters.
    ///
    /// Issues an Identify Namespace admin command to populate device parameters
    /// (LBA size, namespace size, optimal I/O boundary, etc.).
    ///
    /// Must be called from a monterey core thread (uses `waiting_pool()`).
    pub async fn open(path: &Path) -> Result<Self, NvmeError> {
        // Open the character device via io_uring IORING_OP_OPENAT.
        let path_str = path
            .to_str()
            .ok_or_else(|| NvmeError::KernelError(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "NVMe device path is not valid UTF-8",
            )))?;
        let path_cstr = std::ffi::CString::new(path_str)
            .map_err(|e| NvmeError::KernelError(std::io::Error::other(e)))?;

        let slot_id = with_reactor_mut(|reactor| {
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
        let raw_fd = check_io_result(result).map_err(NvmeError::KernelError)?;

        // ── Identify Namespace via ioctl ────────────────────────────────────
        //
        // The namespace generic device (/dev/ngXnY) does not support admin
        // commands via IORING_OP_URING_CMD — only I/O commands are accepted
        // through uring_cmd. Use a synchronous ioctl for this one-time setup.
        //
        // We run the ioctl BEFORE registering the fixed fd so that on failure
        // we only close the raw fd (no double-close risk).
        let nsid = 1u32;
        let mut identify_buf = vec![0u8; 4096];
        let mut cmd = NvmeCommand::admin_identify_ns(nsid);
        cmd.addr = identify_buf.as_mut_ptr() as u64;
        cmd.data_len = 4096;

        let ret = unsafe { libc::ioctl(raw_fd, NVME_IOCTL_ADMIN_CMD, &cmd) };
        if ret != 0 {
            let err = std::io::Error::last_os_error();
            unsafe { libc::close(raw_fd) };
            return Err(NvmeError::KernelError(err));
        }

        let mut params = NvmeDeviceParams::from_identify_namespace(&identify_buf);

        // ── Identify Controller via ioctl ────────────────────────────────────
        //
        // Extract real MDTS, VWC, and AWUPF from the controller data structure.
        // Uses nsid=0xFFFFFFFF and CNS=1 (Identify Controller).
        let mut ctrl_buf = [0u8; 4096];
        let mut ctrl_cmd = NvmeCommand::admin_identify_ctrl();
        ctrl_cmd.addr = ctrl_buf.as_mut_ptr() as u64;
        ctrl_cmd.data_len = 4096;

        let ctrl_ret = unsafe { libc::ioctl(raw_fd, NVME_IOCTL_ADMIN_CMD, &ctrl_cmd) };
        if ctrl_ret == 0 {
            params.apply_identify_controller(&ctrl_buf);
        }
        // Non-fatal if it fails — keep the conservative defaults from
        // from_identify_namespace().

        // Register as a fixed fd with the reactor.
        let fixed_fd = match with_reactor_mut(|reactor| reactor.register_files_all(&[raw_fd])) {
            Ok(fds) => fds[0],
            Err(e) => {
                unsafe { libc::close(raw_fd) };
                return Err(NvmeError::KernelError(e));
            }
        };

        // Close the raw fd — the fixed file table entry keeps the kernel file alive.
        unsafe { libc::close(raw_fd) };

        let buf_pool = waiting_pool(monterey_buffers::DEFAULT_POOL);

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

    pub fn buf_pool(&self) -> &SharedWaitingPool {
        &self.buf_pool
    }
}
