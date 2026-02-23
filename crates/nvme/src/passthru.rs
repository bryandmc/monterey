//! NVMe passthrough submission via `IORING_OP_URING_CMD`.

use monterey_buffers::{OwnedBuf, BufferRef, acquire_buf_async};
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::YieldOnCompletion;

use crate::command::{NvmeCommand, NVME_URING_CMD_IO, NVME_URING_CMD_ADMIN};
use crate::device::NvmeDevice;
use crate::error::NvmeError;

/// Result of a successful NVMe command completion.
#[derive(Debug, Clone, Copy)]
pub struct NvmeResult {
    pub status: u32,
    pub result: u32,
}

// ── Inner submit helper ───────────────────────────────────────────────────────

/// Submit a raw NVMe URING_CMD SQE with the given subcommand type.
async fn nvme_passthru_inner(
    fd: FixedFd,
    mut cmd: NvmeCommand,
    buf: Option<&OwnedBuf>,
    cmd_type: u32,
) -> Result<NvmeResult, NvmeError> {
    if let Some(b) = buf {
        cmd.addr = b.as_ptr() as u64;
        cmd.data_len = b.capacity() as u32;
    }

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("nvme_passthru: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        // Copy the NvmeCommand into a fixed 80-byte array for UringCmd80.
        let mut cmd_bytes = [0u8; 80];
        let copy_len = std::mem::size_of::<NvmeCommand>().min(80);
        unsafe {
            std::ptr::copy_nonoverlapping(
                &cmd as *const NvmeCommand as *const u8,
                cmd_bytes.as_mut_ptr(),
                copy_len,
            );
        }

        let mut builder = io_uring::opcode::UringCmd80::new(
            io_uring::types::Fixed(fd.index()),
            cmd_type,
        )
        .cmd(cmd_bytes);

        // Use registered buffers when available — tells the kernel to use
        // pre-pinned DMA mappings instead of per-I/O page pin/unpin.
        if let Some(b) = buf {
            builder = builder.buf_index(Some(b.index()));
        }

        let sqe = builder.build().user_data(ud);

        if cmd_type == NVME_URING_CMD_IO && reactor.has_iopoll() {
            reactor.push_sqe128_iopoll(sqe);
        } else {
            reactor.push_sqe128(sqe);
        }
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;

    if result < 0 {
        Err(NvmeError::from_kernel_result(result))
    } else if result > 0 {
        Err(NvmeError::from_kernel_result(result))
    } else {
        Ok(NvmeResult { status: 0, result: 0 })
    }
}

// ── Public API ────────────────────────────────────────────────────────────────

/// Submit a raw NVMe I/O passthrough command.
///
/// The caller must already have a registered fixed fd for the NVMe character
/// device (`/dev/ngX`).
pub async fn nvme_passthru(
    fd: FixedFd,
    cmd: NvmeCommand,
    buf: Option<&OwnedBuf>,
) -> Result<NvmeResult, NvmeError> {
    nvme_passthru_inner(fd, cmd, buf, NVME_URING_CMD_IO).await
}

/// Submit an NVMe admin passthrough command (e.g., Identify, Get Log Page).
pub(crate) async fn nvme_admin_passthru(
    fd: FixedFd,
    cmd: NvmeCommand,
    buf: Option<&OwnedBuf>,
) -> Result<NvmeResult, NvmeError> {
    nvme_passthru_inner(fd, cmd, buf, NVME_URING_CMD_ADMIN).await
}

/// Read `num_blocks` starting at `lba` into a buffer from the device's pool.
/// Returns a `BufferRef` for zero-copy access to the data.
pub async fn nvme_read(
    dev: &NvmeDevice,
    lba: u64,
    num_blocks: u16,
) -> Result<BufferRef, NvmeError> {
    let buf = acquire_buf_async().await;

    let cmd = NvmeCommand::read(dev.nsid(), lba, num_blocks);
    nvme_passthru(dev.fixed_fd(), cmd, Some(&buf)).await?;

    let byte_len = num_blocks as usize * dev.params().lba_size;
    Ok(buf.into_ref(byte_len))
}

/// Write the contents of `buf` starting at `lba`.
/// `buf` must be in a registered fixed buffer.
pub async fn nvme_write(
    dev: &NvmeDevice,
    lba: u64,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let num_blocks = (buf.capacity() / dev.params().lba_size) as u16;
    let cmd = NvmeCommand::write(dev.nsid(), lba, num_blocks);
    nvme_passthru(dev.fixed_fd(), cmd, Some(buf)).await?;
    Ok(())
}

/// Write with Force Unit Access — guaranteed persistent on completion.
pub async fn nvme_write_fua(
    dev: &NvmeDevice,
    lba: u64,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let num_blocks = (buf.capacity() / dev.params().lba_size) as u16;
    let cmd = NvmeCommand::write_fua(dev.nsid(), lba, num_blocks);
    nvme_passthru(dev.fixed_fd(), cmd, Some(buf)).await?;
    Ok(())
}

/// Flush the device's volatile write cache.
pub async fn nvme_flush(dev: &NvmeDevice) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::flush(dev.nsid());
    nvme_passthru(dev.fixed_fd(), cmd, None).await?;
    Ok(())
}
