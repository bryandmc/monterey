//! UDP socket lifecycle.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use monterey_reactor::submit::{check_io_result, MultiCompletion, YieldOnCompletion};
use monterey_reactor::{try_with_reactor_mut, with_reactor_mut, FixedFd};

use crate::accept::parse_sockaddr;
use crate::msg_pool::{write_sockaddr, MsgSlotIdx, MSG_POOL};
use crate::tcp::{close_fixed_fd_background, create_socket_direct, submit_bind};

use crate::setsockopt;

/// Create a UDP socket bound to the given address.
///
/// Uses direct fd installation — no process fd is allocated, no
/// `register_files()` syscall is needed.
pub async fn udp_bind(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() {
        libc::AF_INET6
    } else {
        libc::AF_INET
    };
    let fixed = create_socket_direct(domain, libc::SOCK_DGRAM).await?;

    // Bind via io_uring IORING_OP_BIND using the direct fd.
    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(
        fixed,
        &storage as *const _ as *const libc::sockaddr,
        addrlen,
    )
    .await
    {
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

    let slot_id = with_reactor_mut(|reactor| {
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
pub async fn send_to(fd: FixedFd, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
    // Allocate msghdr + iovec + sockaddr from the pre-allocated pool (zero heap allocs).
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_send(data, addr));

    let (slot_id, user_data) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendMsg::new(io_uring::types::Fixed(fd.index()), msg_ptr)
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
pub async fn recv_from(fd: FixedFd, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
    // Allocate msghdr + iovec + sockaddr_storage from the pool (zero extra allocs).
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_recv(buf));

    let (slot_id, user_data) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMsg::new(io_uring::types::Fixed(fd.index()), msg_ptr)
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

// ── Bind variants ───────────────────────────────────────────────────────────

/// Create a UDP socket bound with `SO_REUSEPORT`.
///
/// Multiple cores can bind to the same address; the kernel distributes
/// incoming datagrams among listeners.
pub async fn udp_bind_reuseport(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() {
        libc::AF_INET6
    } else {
        libc::AF_INET
    };
    let fixed = create_socket_direct(domain, libc::SOCK_DGRAM).await?;

    let one: libc::c_int = 1;
    if let Err(e) = setsockopt(
        fixed,
        libc::SOL_SOCKET as u32,
        libc::SO_REUSEPORT as u32,
        &one as *const _ as *const libc::c_void,
        std::mem::size_of_val(&one) as u32,
    )
    .await
    {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(
        fixed,
        &storage as *const _ as *const libc::sockaddr,
        addrlen,
    )
    .await
    {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

/// Create a UDP socket bound with `SO_REUSEADDR`.
pub async fn udp_bind_reuseaddr(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() {
        libc::AF_INET6
    } else {
        libc::AF_INET
    };
    let fixed = create_socket_direct(domain, libc::SOCK_DGRAM).await?;

    let one: libc::c_int = 1;
    if let Err(e) = setsockopt(
        fixed,
        libc::SOL_SOCKET as u32,
        libc::SO_REUSEADDR as u32,
        &one as *const _ as *const libc::c_void,
        std::mem::size_of_val(&one) as u32,
    )
    .await
    {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(
        fixed,
        &storage as *const _ as *const libc::sockaddr,
        addrlen,
    )
    .await
    {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

// ── Zero-copy send ──────────────────────────────────────────────────────────

/// Send a datagram to a specific address via `IORING_OP_SENDMSG_ZC` (zero-copy).
///
/// The kernel pins the data pages and DMA-transfers directly from them.
/// Uses a multi-shot slab slot to handle both the completion CQE and the
/// notification CQE (buffer release).
pub async fn send_to_zc(fd: FixedFd, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_send(data, addr));

    let multi = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendMsgZc::new(io_uring::types::Fixed(fd.index()), msg_ptr)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        MultiCompletion::new(slot_id, ud)
    });

    // Await the completion CQE (bytes sent).
    let cqe = std::future::poll_fn(|cx| multi.poll_next(cx))
        .await
        .expect("send_to_zc: completion CQE missing");
    let bytes_sent = check_io_result(cqe.result)? as usize;

    const IORING_CQE_F_MORE: u32 = 1 << 1;
    if cqe.flags & IORING_CQE_F_MORE != 0 {
        // Await the notification CQE (buffer released by NIC).
        let _notif = std::future::poll_fn(|cx| multi.poll_next(cx)).await;
    }

    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));
    Ok(bytes_sent)
}

// ── Peek ────────────────────────────────────────────────────────────────────

/// Peek at the next datagram without consuming it (`MSG_PEEK`).
///
/// Returns the number of bytes peeked and the sender's address.
/// The datagram remains in the socket's receive queue.
pub async fn peek_from(fd: FixedFd, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_recv(buf));

    let (slot_id, user_data) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMsg::new(io_uring::types::Fixed(fd.index()), msg_ptr)
            .flags(libc::MSG_PEEK as u32)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        (slot_id, ud)
    });

    let guard = MsgGuard::new(user_data, msg_idx);

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    let bytes_received = check_io_result(result)? as usize;

    let peer_sockaddr = MSG_POOL.with(|p| {
        let pool = p.borrow();
        parse_sockaddr(pool.addr(msg_idx), pool.addrlen(msg_idx))
    })?;

    guard.disarm();
    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));

    Ok((bytes_received, peer_sockaddr))
}

// ── Multishot recvmsg ───────────────────────────────────────────────────────

/// A received datagram from multishot recvmsg.
///
/// Holds the underlying provided buffer alive and provides access to
/// just the payload portion (after the `io_uring_recvmsg_out` header
/// and name/control data). The buffer is recycled to the ring on drop.
pub struct Datagram {
    /// The full provided buffer (including recvmsg_out header + name + payload).
    _buf: monterey_buffers::ProvidedBufRef,
    /// Heap-copied payload data (avoids lifetime entanglement with RecvMsgOut).
    payload: Vec<u8>,
    /// Sender address.
    addr: SocketAddr,
}

impl Datagram {
    /// The datagram payload.
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// The sender's address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

impl std::ops::Deref for Datagram {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        self.payload()
    }
}

/// Start a multishot recvmsg on a UDP socket using the provided buffer ring.
///
/// Returns a stream that yields [`Datagram`]s — each containing the datagram
/// payload and the sender's address. Uses `RecvMsgMulti` (one SQE handles
/// many datagrams) with provided buffers (zero-copy into ring buffers).
///
/// Cancelled automatically on drop.
pub fn recv_msg_multi(fd: FixedFd, buf_group: u16) -> RecvMsgStream {
    let (msg_idx, msg_ptr) =
        MSG_POOL.with(|p| p.borrow_mut().alloc_recvmsg_template());

    let (user_data, slot_id) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMsgMulti::new(
            io_uring::types::Fixed(fd.index()),
            msg_ptr,
            buf_group,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    RecvMsgStream {
        _fd: fd,
        multi: MultiCompletion::new(slot_id, user_data),
        msg_idx,
        namelen: std::mem::size_of::<libc::sockaddr_storage>() as u32,
    }
}

/// A stream of received datagrams from a multishot recvmsg.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct RecvMsgStream {
    _fd: FixedFd,
    multi: MultiCompletion,
    msg_idx: MsgSlotIdx,
    namelen: u32,
}

impl RecvMsgStream {
    /// Poll for the next received datagram.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Datagram>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(-raw.result))));
                }

                let buf_id = (raw.flags >> 16) as u16;
                let ring = monterey_reactor::current_provided_ring();
                let buf_len = raw.result as usize;

                // The provided buffer contains: io_uring_recvmsg_out header,
                // name data (sockaddr), control data, then the payload.
                let buf_ref =
                    monterey_buffers::ProvidedBufRef::from_cqe(ring, buf_len, buf_id);
                let buf_data = buf_ref.as_slice();

                // Build a minimal msghdr template for RecvMsgOut::parse().
                let mut msghdr: libc::msghdr = unsafe { std::mem::zeroed() };
                msghdr.msg_namelen = self.namelen;
                msghdr.msg_controllen = 0;

                match io_uring::types::RecvMsgOut::parse(buf_data, &msghdr) {
                    Ok(parsed) => {
                        let name_data = parsed.name_data();
                        let payload = parsed.payload_data().to_vec();

                        // Parse the source address from name_data.
                        let addr = parse_name_data(name_data);
                        match addr {
                            Ok(peer) => {
                                Poll::Ready(Some(Ok(Datagram {
                                    _buf: buf_ref,
                                    payload,
                                    addr: peer,
                                })))
                            }
                            Err(e) => Poll::Ready(Some(Err(e))),
                        }
                    }
                    Err(()) => Poll::Ready(Some(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "recvmsg: failed to parse RecvMsgOut",
                    )))),
                }
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for RecvMsgStream {
    fn drop(&mut self) {
        // MultiCompletion handles SQE cancellation.
        // Release the persistent msghdr slot.
        MSG_POOL.with(|p| p.borrow_mut().release(self.msg_idx));
    }
}

/// Parse a sockaddr from the name_data portion of a RecvMsgOut.
fn parse_name_data(name_data: &[u8]) -> io::Result<SocketAddr> {
    if name_data.len() >= std::mem::size_of::<libc::sockaddr_storage>() {
        let storage = unsafe { &*(name_data.as_ptr() as *const libc::sockaddr_storage) };
        parse_sockaddr(storage, name_data.len() as libc::socklen_t)
    } else if name_data.len() >= std::mem::size_of::<libc::sockaddr_in>() {
        // Name data may be smaller than sockaddr_storage (e.g. sockaddr_in is 16 bytes).
        let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        unsafe {
            std::ptr::copy_nonoverlapping(
                name_data.as_ptr(),
                &mut storage as *mut _ as *mut u8,
                name_data.len(),
            );
        }
        parse_sockaddr(&storage, name_data.len() as libc::socklen_t)
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "recvmsg: name data too short",
        ))
    }
}

// ── Cancellation guard ──────────────────────────────────────────────────────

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
        Self {
            user_data,
            _msg_idx: msg_idx,
            armed: std::cell::Cell::new(true),
        }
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
        try_with_reactor_mut(|reactor| {
            reactor.cancel_op(self.user_data);
        });
        // Pool entry is intentionally NOT released — leaked to prevent
        // the kernel from accessing recycled memory during async cancel.
    }
}
