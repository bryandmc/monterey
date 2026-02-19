//! Send operations including zero-copy send.

use std::io;

use monterey_buffers::OwnedBuf;
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

const IORING_CQE_F_MORE: u32 = 1 << 1;
const IORING_CQE_F_NOTIF: u32 = 1 << 3;

/// Set in the notification CQE's `result` field when
/// `IORING_SEND_ZC_REPORT_USAGE` was requested and the kernel fell back to
/// copying (i.e. the send was NOT truly zero-copy).
const IORING_NOTIF_USAGE_ZC_COPIED: u32 = 1 << 31;

/// Request usage reporting in the notification CQE (maps to the `ioprio`
/// field of the SQE as documented in `include/uapi/linux/io_uring.h`).
const IORING_SEND_ZC_REPORT_USAGE: u16 = 1;

/// Send data from a fixed buffer.
pub async fn send(fd: FixedFd, data: &OwnedBuf) -> io::Result<usize> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Send::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr() as *const u8,
            data.capacity() as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _flags) = YieldOnCompletion::new(slot).await;
    Ok(check_io_result(result)? as usize)
}

/// Zero-copy send from a registered fixed buffer.
///
/// The buffer must remain valid until the NIC releases it — this future
/// awaits both the completion CQE and the notification CQE before returning.
/// Returns the number of bytes sent.
///
/// Uses a `MultiShotSlot` so both CQEs (completion + notification) are
/// correctly captured even when they arrive in the same CQE batch.
pub async fn send_zc(fd: FixedFd, data: &OwnedBuf) -> io::Result<usize> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_zc: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::MultiShotSlot::new();
        reactor.multishot_insert(ud, slot.clone());

        let sqe = io_uring::opcode::SendZc::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr() as *const u8,
            data.capacity() as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    // Await the completion CQE (bytes sent).
    let cqe = std::future::poll_fn(|cx| slot.poll_next(cx)).await
        .expect("send_zc: completion CQE missing");
    let bytes_sent = check_io_result(cqe.result)? as usize;

    if cqe.flags & IORING_CQE_F_MORE != 0 {
        // Await the notification CQE (buffer released by NIC).
        let notif = std::future::poll_fn(|cx| slot.poll_next(cx)).await
            .expect("send_zc: notification CQE missing");
        debug_assert!(
            notif.flags & IORING_CQE_F_NOTIF != 0,
            "expected notification CQE after send_zc"
        );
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

/// Zero-copy send with usage reporting (`IORING_SEND_ZC_REPORT_USAGE`).
///
/// Sets the report-usage flag so the kernel indicates in the notification CQE
/// whether the buffer was actually zero-copied or fell back to a copy.
///
/// Uses a `MultiShotSlot` so both CQEs (completion + notification) are
/// correctly captured even when they arrive in the same CQE batch.
pub async fn send_zc_report(fd: FixedFd, data: &OwnedBuf) -> io::Result<ZcSendResult> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_zc_report: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::MultiShotSlot::new();
        reactor.multishot_insert(ud, slot.clone());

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
        slot
    });

    let cqe = std::future::poll_fn(|cx| slot.poll_next(cx)).await
        .expect("send_zc_report: completion CQE missing");
    let bytes_sent = check_io_result(cqe.result)? as usize;

    if cqe.flags & IORING_CQE_F_MORE != 0 {
        // Await the notification CQE (buffer released by NIC).
        let notif = std::future::poll_fn(|cx| slot.poll_next(cx)).await
            .expect("send_zc_report: notification CQE missing");

        // IORING_NOTIF_USAGE_ZC_COPIED is set when the kernel copied the
        // buffer rather than zero-copying it.
        let was_zero_copy = (notif.result as u32 & IORING_NOTIF_USAGE_ZC_COPIED) == 0;
        return Ok(ZcSendResult { bytes_sent, was_zero_copy });
    }

    // No notification CQE expected — assume zero-copy succeeded.
    Ok(ZcSendResult { bytes_sent, was_zero_copy: true })
}
