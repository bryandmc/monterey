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

const IORING_CQE_F_MORE: u32 = 1 << 1;
const IORING_CQE_F_BUFFER: u32 = 1 << 0;
const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;

/// Payload offset within a provided buffer for multishot recvmsg.
///
/// Buffer layout: `io_uring_recvmsg_out` header (16 bytes) + name data
/// (sockaddr_storage, 128 bytes) + control data (0 bytes) + payload.
const RECVMSG_PAYLOAD_OFFSET: usize = {
    // io_uring_recvmsg_out: namelen(4) + controllen(4) + payloadlen(4) + flags(4) = 16
    16 + std::mem::size_of::<libc::sockaddr_storage>()
};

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

/// Internal: create + setsockopt + bind for a UDP socket with a given sockopt.
async fn udp_bind_with_sockopt(addr: SocketAddr, optname: libc::c_int) -> io::Result<FixedFd> {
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
        optname as u32,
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

/// Create a UDP socket bound with `SO_REUSEPORT`.
///
/// Multiple cores can bind to the same address; the kernel distributes
/// incoming datagrams among listeners.
pub async fn udp_bind_reuseport(addr: SocketAddr) -> io::Result<FixedFd> {
    udp_bind_with_sockopt(addr, libc::SO_REUSEPORT).await
}

/// Create a UDP socket bound with `SO_REUSEADDR`.
pub async fn udp_bind_reuseaddr(addr: SocketAddr) -> io::Result<FixedFd> {
    udp_bind_with_sockopt(addr, libc::SO_REUSEADDR).await
}

// ── Zero-copy send ──────────────────────────────────────────────────────────

/// Send a datagram to a specific address via `IORING_OP_SENDMSG_ZC` (zero-copy).
///
/// The kernel pins the data pages and DMA-transfers directly from them.
/// Uses a multi-shot slab slot to handle both the completion CQE and the
/// notification CQE (buffer release).
pub async fn send_to_zc(fd: FixedFd, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
    let (msg_idx, msg_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_send(data, addr));

    let (multi, user_data) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SendMsgZc::new(io_uring::types::Fixed(fd.index()), msg_ptr)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        (MultiCompletion::new(slot_id, ud), ud)
    });

    // Guard cancels the SQE and intentionally leaks the pool entry on drop
    // (kernel may still hold a pointer to the msghdr during async cancel).
    let guard = MsgGuard::new(user_data, msg_idx);

    // Await the completion CQE (bytes sent).
    let cqe = std::future::poll_fn(|cx| multi.poll_next(cx))
        .await
        .expect("send_to_zc: completion CQE missing");

    // Check for notification CQE before checking the result, so we don't
    // exit early and leave the notification CQE orphaned.
    let has_notif = cqe.flags & IORING_CQE_F_MORE != 0;
    let send_result = check_io_result(cqe.result);

    if has_notif {
        // Await the notification CQE (buffer released by NIC).
        let _notif = std::future::poll_fn(|cx| multi.poll_next(cx)).await;
    }

    // Completed normally — release the pool entry.
    guard.disarm();
    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));

    Ok(send_result? as usize)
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
/// Holds the underlying provided buffer alive. The payload is accessed
/// via offset into the buffer — no heap allocation, fully zero-copy.
/// The buffer is recycled to the ring on drop.
pub struct Datagram {
    /// The full provided buffer (recvmsg_out header + name + payload).
    buf: monterey_buffers::ProvidedBufRef,
    /// Byte offset of the payload within `buf`.
    payload_offset: u16,
    /// Length of the payload in bytes.
    payload_len: u16,
    /// Sender address.
    addr: SocketAddr,
}

impl Datagram {
    /// The datagram payload (zero-copy slice into the provided buffer).
    pub fn payload(&self) -> &[u8] {
        let start = self.payload_offset as usize;
        &self.buf.as_slice()[start..start + self.payload_len as usize]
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
    }
}

/// A stream of received datagrams from a multishot recvmsg.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct RecvMsgStream {
    _fd: FixedFd,
    multi: MultiCompletion,
    msg_idx: MsgSlotIdx,
}

impl RecvMsgStream {
    /// Poll for the next received datagram.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Datagram>>> {
        const NAMELEN: u32 = std::mem::size_of::<libc::sockaddr_storage>() as u32;

        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                // On error, recycle the provided buffer if the kernel allocated one.
                if raw.result < 0 {
                    if raw.flags & IORING_CQE_F_BUFFER != 0 {
                        let buf_id = (raw.flags >> 16) as u16;
                        let buf_more = raw.flags & IORING_CQE_F_BUF_MORE != 0;
                        let ring = monterey_reactor::current_provided_ring();
                        // Construct and immediately drop to return buffer to ring.
                        drop(monterey_buffers::ProvidedBufRef::from_cqe_inc(ring, 0, buf_id, buf_more));
                    }
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(-raw.result))));
                }

                let buf_id = (raw.flags >> 16) as u16;
                let buf_more = raw.flags & IORING_CQE_F_BUF_MORE != 0;
                let ring = monterey_reactor::current_provided_ring();
                let buf_len = raw.result as usize;

                let buf_ref =
                    monterey_buffers::ProvidedBufRef::from_cqe_inc(ring, buf_len, buf_id, buf_more);
                let buf_data = buf_ref.as_slice();

                // Build a minimal msghdr template for RecvMsgOut::parse().
                let mut msghdr: libc::msghdr = unsafe { std::mem::zeroed() };
                msghdr.msg_namelen = NAMELEN;
                msghdr.msg_controllen = 0;

                match io_uring::types::RecvMsgOut::parse(buf_data, &msghdr) {
                    Ok(parsed) => {
                        let name_data = parsed.name_data();
                        let payload_data = parsed.payload_data();
                        let payload_len = payload_data.len();

                        // Parse the source address directly from name_data.
                        let addr = parse_name_data(name_data);
                        match addr {
                            Ok(peer) => {
                                Poll::Ready(Some(Ok(Datagram {
                                    buf: buf_ref,
                                    payload_offset: RECVMSG_PAYLOAD_OFFSET as u16,
                                    payload_len: payload_len as u16,
                                    addr: peer,
                                })))
                            }
                            Err(e) => Poll::Ready(Some(Err(e))),
                        }
                    }
                    Err(()) => Poll::Ready(Some(Err(io::Error::from(
                        io::ErrorKind::InvalidData,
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
///
/// Dispatches on `sa_family` and casts directly to the concrete sockaddr
/// type, avoiding an intermediate `sockaddr_storage` copy.
fn parse_name_data(name_data: &[u8]) -> io::Result<SocketAddr> {
    if name_data.len() < 2 {
        return Err(io::Error::from(io::ErrorKind::InvalidData));
    }

    // SAFETY: sa_family is the first u16 in any sockaddr variant.
    let family = u16::from_ne_bytes([name_data[0], name_data[1]]) as libc::c_int;

    match family {
        libc::AF_INET => {
            if name_data.len() < std::mem::size_of::<libc::sockaddr_in>() {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            let sa = unsafe { &*(name_data.as_ptr() as *const libc::sockaddr_in) };
            let ip = std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr));
            let port = u16::from_be(sa.sin_port);
            Ok(SocketAddr::from((ip, port)))
        }
        libc::AF_INET6 => {
            if name_data.len() < std::mem::size_of::<libc::sockaddr_in6>() {
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            let sa = unsafe { &*(name_data.as_ptr() as *const libc::sockaddr_in6) };
            let ip = std::net::Ipv6Addr::from(sa.sin6_addr.s6_addr);
            let port = u16::from_be(sa.sin6_port);
            Ok(SocketAddr::from((ip, port)))
        }
        _ => Err(io::Error::from(io::ErrorKind::InvalidData)),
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
    msg_idx: MsgSlotIdx,
    armed: std::cell::Cell<bool>,
}

impl MsgGuard {
    fn new(user_data: u64, msg_idx: MsgSlotIdx) -> Self {
        Self {
            user_data,
            msg_idx,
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
        // Defer MsgPool release until the kernel is done with the memory.
        // The deferred cleanup runs after at least one full event loop
        // iteration, ensuring the cancel SQE has been flushed and the
        // -ECANCELED CQE has been processed.
        let msg_idx = self.msg_idx;
        monterey_reactor::defer_cleanup(move || {
            MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));
        });
    }
}
