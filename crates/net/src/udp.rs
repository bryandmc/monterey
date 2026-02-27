//! UDP socket lifecycle.

use std::io;
use std::net::SocketAddr;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::accept::parse_sockaddr;
use crate::msg_pool::{MSG_POOL, write_sockaddr};
use crate::tcp::{create_socket_direct, submit_bind, close_fixed_fd_background};

/// Create a UDP socket bound to the given address.
///
/// Uses direct fd installation — no process fd is allocated, no
/// `register_files()` syscall is needed.
pub async fn udp_bind(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() { libc::AF_INET6 } else { libc::AF_INET };
    let fixed = create_socket_direct(domain, libc::SOCK_DGRAM).await?;

    // Bind via io_uring IORING_OP_BIND using the direct fd.
    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(fixed, &storage as *const _ as *const libc::sockaddr, addrlen).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

/// "Connect" a UDP socket to a remote address (sets default destination).
pub async fn udp_connect(fd: FixedFd, addr: SocketAddr) -> io::Result<()> {
    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("udp_connect: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Connect::new(
            io_uring::types::Fixed(fd.index()),
            &storage as *const _ as *const libc::sockaddr,
            addrlen,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    check_io_result(result)?;
    Ok(())
}

/// Send a datagram to a specific address via `IORING_OP_SENDMSG`.
pub async fn send_to(
    fd: FixedFd,
    data: &[u8],
    addr: SocketAddr,
) -> io::Result<usize> {
    // Allocate msghdr + iovec + sockaddr from the pre-allocated pool (zero heap allocs).
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_send(data, addr));

    let (slot_id, user_data) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_to: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendMsg::new(
            io_uring::types::Fixed(fd.index()),
            msg_ptr,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (slot_id, ud)
    });

    // Guard cancels the SQE on drop. The pool entry is intentionally NOT
    // released on cancellation — it stays allocated to prevent the kernel
    // from accessing recycled memory during async cancellation.
    let guard = MsgGuard::new(user_data, msg_idx);

    let (result, _) = YieldOnCompletion::new(slot_id).await;

    // Completed normally — release the pool entry.
    guard.disarm();
    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));

    Ok(check_io_result(result)? as usize)
}

/// Receive a datagram into a caller-provided buffer via `IORING_OP_RECVMSG`.
///
/// Returns the number of bytes received and the sender's address.
/// The caller provides the receive buffer, avoiding per-call heap allocation.
pub async fn recv_from(
    fd: FixedFd,
    buf: &mut [u8],
) -> io::Result<(usize, SocketAddr)> {
    // Allocate msghdr + iovec + sockaddr_storage from the pool (zero extra allocs).
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_recv(buf));

    let (slot_id, user_data) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv_from: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMsg::new(
            io_uring::types::Fixed(fd.index()),
            msg_ptr,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (slot_id, ud)
    });

    // Guard cancels the SQE on drop. Pool entry is NOT released on
    // cancellation to prevent the kernel from accessing recycled memory.
    let guard = MsgGuard::new(user_data, msg_idx);

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    let bytes_received = check_io_result(result)? as usize;

    // Read peer address from the pool entry before releasing.
    let peer_sockaddr = MSG_POOL.with(|p| {
        let pool = p.borrow();
        let addrlen = pool.addrlen(msg_idx);
        parse_sockaddr(pool.addr(msg_idx), addrlen)
    })?;

    // Completed normally — release the pool entry.
    guard.disarm();
    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));

    Ok((bytes_received, peer_sockaddr))
}

// ── Cancellation guard ──────────────────────────────────────────────────────

use crate::msg_pool::MsgSlotIdx;

/// Cancellation guard for sendmsg/recvmsg operations.
///
/// If the async future is dropped before completion, the kernel may still
/// hold pointers to the pool entry's msghdr/iovec. This guard:
/// 1. Submits `IORING_OP_ASYNC_CANCEL` to stop the in-flight SQE.
/// 2. Intentionally does NOT release the pool entry — it stays allocated
///    to prevent the kernel from accessing recycled memory.
///
/// On the happy path, call `disarm()` after the CQE arrives, then release
/// the pool entry explicitly.
struct MsgGuard {
    user_data: u64,
    _msg_idx: MsgSlotIdx,
    armed: std::cell::Cell<bool>,
}

impl MsgGuard {
    fn new(user_data: u64, msg_idx: MsgSlotIdx) -> Self {
        Self { user_data, _msg_idx: msg_idx, armed: std::cell::Cell::new(true) }
    }

    fn disarm(&self) {
        self.armed.set(false);
    }
}

impl Drop for MsgGuard {
    fn drop(&mut self) {
        if !self.armed.get() {
            return;
        }
        // Cancel the in-flight SQE.
        CURRENT_REACTOR.with(|r| {
            if let Ok(mut guard) = r.try_borrow_mut() {
                if let Some(reactor) = guard.as_mut() {
                    reactor.cancel_op(self.user_data);
                }
            }
        });
        // Pool entry is intentionally NOT released — leaked to prevent
        // the kernel from accessing recycled memory during async cancel.
    }
}
