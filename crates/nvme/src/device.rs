//! NVMe device handle: open, discover, and configure.

use std::path::{Path, PathBuf};

use monterey_buffers::{SharedBufferPool, current_buf_pool, acquire_buf};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::command::NvmeCommand;
use crate::error::NvmeError;
use crate::params::NvmeDeviceParams;
use crate::passthru::nvme_admin_passthru;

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

        let slot = CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().expect("NvmeDevice::open: reactor not initialized");

            let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
            let slot = monterey_reactor::CompletionSlot::new();
            reactor.completion_map_insert(ud, slot.clone());

            let sqe = io_uring::opcode::OpenAt::new(
                io_uring::types::Fd(libc::AT_FDCWD),
                path_cstr.as_ptr(),
            )
            .flags(libc::O_RDWR)
            .build()
            .user_data(ud);

            reactor.push_sqe(sqe);
            slot
        });

        let (result, _) = YieldOnCompletion::new(slot).await;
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

        // ── Identify Namespace ────────────────────────────────────────────────
        //
        // Get the core's buffer pool and borrow a buffer to receive the
        // 4096-byte identify data.
        let buf_pool = current_buf_pool();
        let nsid = 1u32;
        let id_buf = acquire_buf(&buf_pool)
            .ok_or(NvmeError::NoBufferAvailable)?;

        let id_cmd = NvmeCommand::admin_identify_ns(nsid);
        nvme_admin_passthru(fixed_fd, id_cmd, Some(&id_buf)).await?;

        // Parse the returned 4096-byte Identify Namespace data structure.
        let identify_data: &[u8] = unsafe {
            std::slice::from_raw_parts(id_buf.as_ptr() as *const u8, id_buf.capacity())
        };
        let params = NvmeDeviceParams::from_identify_namespace(identify_data);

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
