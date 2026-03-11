//! NVMe passthrough submission via `IORING_OP_URING_CMD`.

use monterey_buffers::{BufferRef, OwnedBuf};
use monterey_reactor::submit::YieldOnCompletion;
use monterey_reactor::{acquire_buf_async, with_reactor_mut, FixedFd};

use crate::command::{NvmeCommand, NVME_URING_CMD_ADMIN, NVME_URING_CMD_IO};
use crate::device::NvmeDevice;
use crate::error::NvmeError;
use crate::params::NvmeDeviceParams;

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

    let slot_id = with_reactor_mut(|reactor| {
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

        let mut builder =
            io_uring::opcode::UringCmd80::new(io_uring::types::Fixed(fd.index()), cmd_type)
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

    if result != 0 {
        Err(NvmeError::from_kernel_result(result))
    } else {
        Ok(NvmeResult {
            status: 0,
            result: 0,
        })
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
#[allow(dead_code)]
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
pub async fn nvme_write(dev: &NvmeDevice, lba: u64, buf: &OwnedBuf) -> Result<(), NvmeError> {
    let num_blocks = (buf.capacity() / dev.params().lba_size) as u16;
    let cmd = NvmeCommand::write(dev.nsid(), lba, num_blocks);
    nvme_passthru(dev.fixed_fd(), cmd, Some(buf)).await?;
    Ok(())
}

/// Write with Force Unit Access — guaranteed persistent on completion.
pub async fn nvme_write_fua(dev: &NvmeDevice, lba: u64, buf: &OwnedBuf) -> Result<(), NvmeError> {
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

/// Compare and Write: atomic compare-and-swap on `num_blocks` LBAs.
///
/// `compare_data` must contain the expected on-disk content. `write_data`
/// must contain the replacement. Both must be exactly `num_blocks * lba_size`
/// bytes. If the on-disk data matches `compare_data`, it is atomically replaced
/// with `write_data`. Otherwise, [`NvmeError::CompareFailure`] is returned.
///
/// Uses an unregistered buffer (kernel does per-I/O page pin).
pub async fn nvme_compare_and_write(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
    compare_data: &[u8],
    write_data: &[u8],
    params: &NvmeDeviceParams,
) -> Result<(), NvmeError> {
    let block_bytes = num_blocks as usize * params.lba_size;
    if compare_data.len() < block_bytes {
        return Err(NvmeError::BufferTooSmall {
            needed: block_bytes,
            provided: compare_data.len(),
        });
    }
    if write_data.len() < block_bytes {
        return Err(NvmeError::BufferTooSmall {
            needed: block_bytes,
            provided: write_data.len(),
        });
    }

    // Buffer layout: [compare_data | write_data]
    let total = block_bytes * 2;
    let mut buf = vec![0u8; total];
    buf[..block_bytes].copy_from_slice(&compare_data[..block_bytes]);
    buf[block_bytes..].copy_from_slice(&write_data[..block_bytes]);

    let mut cmd = NvmeCommand::compare_and_write(nsid, lba, num_blocks);
    cmd.addr = buf.as_ptr() as u64;
    cmd.data_len = total as u32;

    match nvme_passthru_inner(fd, cmd, None, NVME_URING_CMD_IO).await {
        Ok(_) => Ok(()),
        Err(NvmeError::CommandError {
            status_code_type: 0,
            status_code: 0x85,
            ..
        }) => Err(NvmeError::CompareFailure),
        Err(e) => Err(e),
    }
}

/// Write Zeroes: zero `num_blocks` LBAs without data transfer.
pub async fn nvme_write_zeroes(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::write_zeroes(nsid, lba, num_blocks);
    nvme_passthru_inner(fd, cmd, None, NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Write Zeroes with deallocate hint: zero and potentially deallocate blocks.
pub async fn nvme_write_zeroes_dealloc(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::write_zeroes_dealloc(nsid, lba, num_blocks);
    nvme_passthru_inner(fd, cmd, None, NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Verify: check media integrity for `num_blocks` LBAs (no data transfer).
pub async fn nvme_verify(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::verify(nsid, lba, num_blocks);
    nvme_passthru_inner(fd, cmd, None, NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Write with stream directive for SSD-side data placement.
///
/// `stream_id` selects the write stream. `buf` must be a registered fixed buffer.
pub async fn nvme_write_stream(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
    buf: &OwnedBuf,
    stream_id: u16,
    params: &NvmeDeviceParams,
) -> Result<(), NvmeError> {
    let byte_len = num_blocks as usize * params.lba_size;
    params.validate_transfer(byte_len)?;
    let cmd = NvmeCommand::write_stream(nsid, lba, num_blocks, stream_id);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Write FUA with stream directive — persistent on completion.
pub async fn nvme_write_fua_stream(
    fd: FixedFd,
    nsid: u32,
    lba: u64,
    num_blocks: u16,
    buf: &OwnedBuf,
    stream_id: u16,
    params: &NvmeDeviceParams,
) -> Result<(), NvmeError> {
    let byte_len = num_blocks as usize * params.lba_size;
    params.validate_transfer(byte_len)?;
    let cmd = NvmeCommand::write_fua_stream(nsid, lba, num_blocks, stream_id);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Reservation Register: register, unregister, or replace a reservation key.
///
/// `action`: 0=Register, 1=Unregister, 2=Replace.
/// `buf` contains the 16-byte reservation key structure (current key + new key).
pub async fn nvme_reservation_register(
    fd: FixedFd,
    nsid: u32,
    action: u8,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::reservation_register(nsid, action);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Reservation Report: retrieve reservation status for a namespace.
///
/// `buf` receives the reservation status data structure.
pub async fn nvme_reservation_report(
    fd: FixedFd,
    nsid: u32,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let num_dwords = (buf.capacity() / 4).saturating_sub(1) as u32;
    let cmd = NvmeCommand::reservation_report(nsid, num_dwords);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Reservation Acquire: acquire or preempt a reservation.
///
/// `action`: 0=Acquire, 1=Preempt, 2=Preempt & Abort.
/// `type_`: reservation type (e.g., 1=Write Exclusive, 2=Exclusive Access).
/// `buf` contains the 16-byte acquisition structure.
pub async fn nvme_reservation_acquire(
    fd: FixedFd,
    nsid: u32,
    action: u8,
    type_: u8,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::reservation_acquire(nsid, action, type_);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}

/// Reservation Release: release or clear a reservation.
///
/// `action`: 0=Release, 1=Clear.
/// `type_`: reservation type being released.
/// `buf` contains the 8-byte release structure (current reservation key).
pub async fn nvme_reservation_release(
    fd: FixedFd,
    nsid: u32,
    action: u8,
    type_: u8,
    buf: &OwnedBuf,
) -> Result<(), NvmeError> {
    let cmd = NvmeCommand::reservation_release(nsid, action, type_);
    nvme_passthru_inner(fd, cmd, Some(buf), NVME_URING_CMD_IO).await?;
    Ok(())
}
