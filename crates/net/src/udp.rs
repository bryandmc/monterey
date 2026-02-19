//! UDP socket lifecycle.

use std::io;
use std::net::SocketAddr;

use monterey_buffers::ProvidedBufRef;
use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::accept::parse_sockaddr;

/// Create a UDP socket bound to the given address.
pub async fn udp_bind(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() { libc::AF_INET6 } else { libc::AF_INET };

    // Create socket via io_uring IORING_OP_SOCKET.
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("udp_bind: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Socket::new(
            domain,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    let raw_fd = check_io_result(result)?;

    // Bind via io_uring IORING_OP_BIND (before registering as FixedFd).
    let (sockaddr_bytes, addrlen) = sockaddr_storage(addr);
    let bind_slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("udp_bind: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Bind::new(
            io_uring::types::Fd(raw_fd),
            sockaddr_bytes.as_ptr() as *const libc::sockaddr,
            addrlen,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (bind_result, _) = YieldOnCompletion::new(bind_slot).await;
    if let Err(e) = check_io_result(bind_result) {
        // Fire-and-forget close on bind failure.
        CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().unwrap();
            let sqe = io_uring::opcode::Close::new(io_uring::types::Fd(raw_fd))
                .build()
                .user_data(0);
            reactor.push_sqe(sqe);
        });
        return Err(e);
    }

    let fixed = CURRENT_REACTOR.with(|r| {
        r.borrow_mut()
            .as_mut()
            .expect("udp_bind: reactor not initialized")
            .register_files(&[raw_fd])
    })?[0];

    Ok(fixed)
}

/// "Connect" a UDP socket to a remote address (sets default destination).
pub async fn udp_connect(fd: FixedFd, addr: SocketAddr) -> io::Result<()> {
    let (sockaddr, addrlen) = sockaddr_storage(addr);

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("udp_connect: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Connect::new(
            io_uring::types::Fixed(fd.index()),
            sockaddr.as_ptr() as *const libc::sockaddr,
            addrlen,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    check_io_result(result)?;
    Ok(())
}

/// Send a datagram to a specific address via `IORING_OP_SENDMSG`.
pub async fn send_to(
    fd: FixedFd,
    data: &[u8],
    addr: SocketAddr,
) -> io::Result<usize> {
    // Build the destination address into a heap-allocated storage so the
    // pointer remains valid across the await point.
    let (sockaddr_bytes, addrlen) = sockaddr_storage(addr);
    let sockaddr_box = sockaddr_bytes.into_boxed_slice();

    let mut iov = libc::iovec {
        iov_base: data.as_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_name = sockaddr_box.as_ptr() as *mut libc::c_void;
    msg.msg_namelen = addrlen;
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("send_to: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::SendMsg::new(
            io_uring::types::Fixed(fd.index()),
            &msg as *const libc::msghdr,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    // Keep the heap data alive across the await.
    let (result, _) = YieldOnCompletion::new(slot).await;
    drop(sockaddr_box);
    drop(iov);
    drop(msg);

    Ok(check_io_result(result)? as usize)
}

/// Receive a datagram via `IORING_OP_RECVMSG`, returning the data and sender.
///
/// A pre-allocated 64 KiB buffer is used for the receive. The returned
/// `ProvidedBufRef` points into heap memory that is deliberately leaked
/// since `ProvidedBufRef` has no `Drop` implementation (the caller is
/// expected to process the data and discard the reference).
pub async fn recv_from(
    fd: FixedFd,
    _buf_group: u16,
) -> io::Result<(ProvidedBufRef, SocketAddr)> {
    // Maximum UDP payload (65507 bytes) rounded up to 64 KiB.
    const MAX_UDP: usize = 65536;

    // Heap-allocate everything so raw pointers remain stable across the await.
    let mut recv_buf: Vec<u8> = vec![0u8; MAX_UDP];
    let mut peer_addr = Box::new(unsafe { std::mem::zeroed::<libc::sockaddr_storage>() });
    let peer_addrlen = Box::new(
        std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
    );

    let mut iov = libc::iovec {
        iov_base: recv_buf.as_mut_ptr() as *mut libc::c_void,
        iov_len: recv_buf.len(),
    };

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_name = peer_addr.as_mut() as *mut libc::sockaddr_storage as *mut libc::c_void;
    msg.msg_namelen = *peer_addrlen;
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("recv_from: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::RecvMsg::new(
            io_uring::types::Fixed(fd.index()),
            &mut msg as *mut libc::msghdr,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    let bytes_received = check_io_result(result)? as usize;

    let peer_sockaddr = parse_sockaddr(&peer_addr, msg.msg_namelen)?;

    // Truncate buffer and hand off ownership to a heap-stable allocation.
    recv_buf.truncate(bytes_received);
    let buf_box = recv_buf.into_boxed_slice();
    // SAFETY: buf_box is non-empty (bytes_received > 0 from a successful recv).
    let ptr = Box::into_raw(buf_box);
    // SAFETY: ptr is valid for bytes_received bytes; we leak it intentionally
    // because ProvidedBufRef has no Drop (the buffer ring tracks lifetime).
    let provided = ProvidedBufRef::from_cqe(
        unsafe { (*ptr).as_ptr() },
        bytes_received,
        _buf_group,
        0, // buf_id unused for heap-backed buffers
    );

    Ok((provided, peer_sockaddr))
}

fn sockaddr_storage(addr: SocketAddr) -> (Vec<u8>, libc::socklen_t) {
    match addr {
        SocketAddr::V4(v4) => {
            let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sa.sin_family = libc::AF_INET as libc::sa_family_t;
            sa.sin_port = v4.port().to_be();
            sa.sin_addr.s_addr = u32::from(*v4.ip()).to_be();
            let b = unsafe {
                std::slice::from_raw_parts(&sa as *const _ as *const u8, std::mem::size_of_val(&sa))
            };
            (b.to_vec(), std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t)
        }
        SocketAddr::V6(v6) => {
            let mut sa: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sa.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sa.sin6_port = v6.port().to_be();
            sa.sin6_addr.s6_addr = v6.ip().octets();
            let b = unsafe {
                std::slice::from_raw_parts(&sa as *const _ as *const u8, std::mem::size_of_val(&sa))
            };
            (b.to_vec(), std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t)
        }
    }
}
