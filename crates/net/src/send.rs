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
pub async fn send_zc(fd: FixedFd, data: &OwnedBuf) -> io::Result<usize> {
    let (ud, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_zc: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::SendZc::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr() as *const u8,
            data.capacity() as u32,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot)
    });

    // Await the completion CQE (bytes sent).
    let (result, flags) = YieldOnCompletion::new(slot).await;
    let bytes_sent = check_io_result(result)? as usize;

    if flags & IORING_CQE_F_MORE != 0 {
        // The notification CQE arrives with the SAME user_data as the send
        // SQE. Re-register a slot for it so dispatch_cqe can deliver it.
        let notif_slot = CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().unwrap();
            let slot = monterey_reactor::CompletionSlot::new();
            reactor.completion_map_insert(ud, slot.clone()); // same ud
            slot
        });

        let (_notif_result, notif_flags) = YieldOnCompletion::new(notif_slot).await;
        debug_assert!(
            notif_flags & IORING_CQE_F_NOTIF != 0,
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
pub async fn send_zc_report(fd: FixedFd, data: &OwnedBuf) -> io::Result<ZcSendResult> {
    let (ud, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_zc_report: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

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
        (ud, slot)
    });

    let (result, flags) = YieldOnCompletion::new(slot).await;
    let bytes_sent = check_io_result(result)? as usize;

    if flags & IORING_CQE_F_MORE != 0 {
        // Re-register for the notification CQE (arrives with same user_data).
        let notif_slot = CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().unwrap();
            let slot = monterey_reactor::CompletionSlot::new();
            reactor.completion_map_insert(ud, slot.clone());
            slot
        });

        let (notif_result, _notif_flags) = YieldOnCompletion::new(notif_slot).await;

        // IORING_NOTIF_USAGE_ZC_COPIED is set when the kernel copied the
        // buffer rather than zero-copying it.
        let was_zero_copy = (notif_result as u32 & IORING_NOTIF_USAGE_ZC_COPIED) == 0;
        return Ok(ZcSendResult { bytes_sent, was_zero_copy });
    }

    // No notification CQE expected — assume zero-copy succeeded.
    Ok(ZcSendResult { bytes_sent, was_zero_copy: true })
}
