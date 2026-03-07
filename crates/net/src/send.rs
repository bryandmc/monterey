//! Send operations including zero-copy send.

use std::io;

use monterey_buffers::{BufferRef, OwnedBuf};
use monterey_reactor::submit::{check_io_result, MultiCompletion, YieldOnCompletion};
use monterey_reactor::{with_reactor, with_reactor_mut, FixedFd};

const IORING_CQE_F_MORE: u32 = 1 << 1;

/// Set in the notification CQE's `result` field when
/// `IORING_SEND_ZC_REPORT_USAGE` was requested and the kernel fell back to
/// copying (i.e. the send was NOT truly zero-copy).
const IORING_NOTIF_USAGE_ZC_COPIED: u32 = 1 << 31;

/// Request usage reporting in the notification CQE (maps to the `ioprio`
/// field of the SQE as documented in `include/uapi/linux/io_uring.h`).
const IORING_SEND_ZC_REPORT_USAGE: u16 = 1;

/// Send data from a registered buffer using `IORING_OP_WRITE_FIXED`.
///
/// The kernel skips `copy_from_user` because the buffer pages are already
/// pinned via `IORING_REGISTER_BUFFERS`. Use this when sending data that
/// is already in a registered buffer (e.g. from [`monterey_fs::read`]).
pub async fn send_fixed(fd: FixedFd, data: &BufferRef) -> io::Result<usize> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr(),
            data.len() as u32,
            data.index(),
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Send data via `IORING_OP_SEND`.
///
/// Takes a plain byte slice. For data already in a registered buffer (e.g.
/// from [`monterey_fs::read`]), use [`send_fixed`] instead to avoid
/// `copy_from_user` overhead.
///
/// # Examples
///
/// ```ignore
/// send(fd, b"hello").await?;
/// ```
pub async fn send(fd: FixedFd, data: &[u8]) -> io::Result<usize> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Send::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr(),
            data.len() as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Zero-copy send from a registered fixed buffer.
///
/// Takes ownership of the buffer so it remains valid while the NIC DMA
/// engine may still reference the pages. The buffer is dropped after the
/// notification CQE arrives (or immediately if the kernel copies the data).
///
/// Uses a multi-shot slab slot so both CQEs (completion + notification) are
/// correctly captured even when they arrive in the same CQE batch.
///
/// # IoStrategy behavior
///
/// - **`LowLatency`**: Returns after the send-complete CQE (#1) and spawns a
///   background task to hold the buffer alive until the notification CQE (#2).
///   This works because `submit_and_flush()` flushes deferred task_work every
///   event loop turn, so the notification arrives promptly.
///
/// - **`Throughput`**: Awaits the notification CQE inline, since plain
///   `submit()` does not flush deferred task_work and the notification may
///   not arrive until the next blocking `submit_and_wait(1)`.
pub async fn send_zc(fd: FixedFd, data: OwnedBuf) -> io::Result<usize> {
    let multi = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendZc::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr() as *const u8,
            data.capacity() as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        MultiCompletion::new(slot_id, ud)
    });

    // Await the completion CQE (bytes sent).
    let cqe = std::future::poll_fn(|cx| multi.poll_next(cx))
        .await
        .expect("send_zc: completion CQE missing");
    let bytes_sent = check_io_result(cqe.result)? as usize;

    if cqe.flags & IORING_CQE_F_MORE != 0 {
        let strategy = with_reactor(|r| r.io_strategy());
        if strategy == monterey_reactor::IoStrategy::LowLatency {
            // Background task holds buffer alive until notification CQE.
            monterey_executor::spawn_background(async move {
                let _notif = std::future::poll_fn(|cx| multi.poll_next(cx)).await;
                drop(data); // OwnedBuf returned to pool
            });
        } else {
            // Throughput mode: await inline (notification may not flush otherwise).
            let _notif = std::future::poll_fn(|cx| multi.poll_next(cx))
                .await
                .expect("send_zc: notification CQE missing");
        }
    }

    Ok(bytes_sent)
}

/// The result of a zero-copy send with usage reporting.
pub struct ZcSendResult {
    pub bytes_sent: usize,
    /// True if the send was truly zero-copied by the kernel.
    /// False if the kernel fell back to copying the buffer.
    pub was_zero_copy: bool,
}

/// Send data from multiple provided buffers in a single SQE (`SendBundle`).
///
/// Takes a buffer group ID and a total byte count. The kernel sends data from
/// consecutive provided buffers starting from the first available in the group.
///
/// The buffers are consumed by the kernel and recycled automatically.
pub async fn send_bundle(fd: FixedFd, buf_group: u16, len: u32) -> io::Result<usize> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendBundle::new(
            io_uring::types::Fixed(fd.index()),
            buf_group,
        )
        .len(len)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)? as usize)
}

/// Zero-copy send with usage reporting (`IORING_SEND_ZC_REPORT_USAGE`).
///
/// Sets the report-usage flag so the kernel indicates in the notification CQE
/// whether the buffer was actually zero-copied or fell back to a copy.
///
/// Uses a multi-shot slab slot so both CQEs (completion + notification) are
/// correctly captured even when they arrive in the same CQE batch.
pub async fn send_zc_report(fd: FixedFd, data: &OwnedBuf) -> io::Result<ZcSendResult> {
    let multi = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        // IORING_SEND_ZC_REPORT_USAGE is encoded in the SQE's `ioprio` field.
        // In io-uring 0.7, `SendZc::zc_flags()` sets this field.
        let sqe = io_uring::opcode::SendZc::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr() as *const u8,
            data.capacity() as u32,
        )
        .zc_flags(IORING_SEND_ZC_REPORT_USAGE)
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        MultiCompletion::new(slot_id, ud)
    });

    let cqe = std::future::poll_fn(|cx| multi.poll_next(cx))
        .await
        .expect("send_zc_report: completion CQE missing");
    let bytes_sent = check_io_result(cqe.result)? as usize;

    if cqe.flags & IORING_CQE_F_MORE != 0 {
        // Await the notification CQE (buffer released by NIC).
        let notif = std::future::poll_fn(|cx| multi.poll_next(cx))
            .await
            .expect("send_zc_report: notification CQE missing");

        // IORING_NOTIF_USAGE_ZC_COPIED is set when the kernel copied the
        // buffer rather than zero-copying it.
        let was_zero_copy = (notif.result as u32 & IORING_NOTIF_USAGE_ZC_COPIED) == 0;
        return Ok(ZcSendResult {
            bytes_sent,
            was_zero_copy,
        });
    }

    // No notification CQE expected — assume zero-copy succeeded.
    Ok(ZcSendResult {
        bytes_sent,
        was_zero_copy: true,
    })
}
