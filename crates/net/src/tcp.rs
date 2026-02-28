//! TCP socket lifecycle.

use std::io;
use std::net::SocketAddr;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::msg_pool::write_sockaddr;

/// Create a TCP listener bound to the given address with `SO_REUSEPORT`.
///
/// Like [`tcp_listen`], but additionally sets `SO_REUSEPORT` so multiple
/// cores can bind to the same address. The kernel distributes incoming
/// connections among listeners by 4-tuple hash.
pub async fn tcp_listen_reuseport(addr: SocketAddr, backlog: u32) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() { libc::AF_INET6 } else { libc::AF_INET };
    let fixed = create_socket_direct(domain, libc::SOCK_STREAM).await?;

    let one: libc::c_int = 1;
    // SO_REUSEADDR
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
    // SO_REUSEPORT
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

    // Bind + listen (shared with tcp_listen).
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(fixed, &storage as *const _ as *const libc::sockaddr, addrlen).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }
    if let Err(e) = submit_listen(fixed, backlog).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

/// Create a TCP listener bound to the given address.
///
/// Internally performs: `socket()` → `setsockopt()` → `bind()` → `listen()`,
/// all via io_uring with direct file descriptors. The socket is installed
/// directly into the fixed file table — no process fd is allocated.
/// Returns a fixed fd ready for `accept()` / `accept_once()`.
pub async fn tcp_listen(addr: SocketAddr, backlog: u32) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() { libc::AF_INET6 } else { libc::AF_INET };
    let fixed = create_socket_direct(domain, libc::SOCK_STREAM).await?;

    // Set SO_REUSEADDR via io_uring SOCKET_URING_OP_SETSOCKOPT.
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

    // Bind via io_uring IORING_OP_BIND.
    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(fixed, &storage as *const _ as *const libc::sockaddr, addrlen).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    // Listen via io_uring IORING_OP_LISTEN.
    if let Err(e) = submit_listen(fixed, backlog).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

/// Connect to a remote TCP endpoint.
///
/// Internally: `socket()` → async `IORING_OP_CONNECT`.
/// Uses direct fd installation — no process fd is allocated.
pub async fn tcp_connect(addr: SocketAddr) -> io::Result<FixedFd> {
    let domain = if addr.is_ipv6() { libc::AF_INET6 } else { libc::AF_INET };
    let fixed = create_socket_direct(domain, libc::SOCK_STREAM).await?;

    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("tcp_connect: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Connect::new(
            io_uring::types::Fixed(fixed.index()),
            &storage as *const _ as *const libc::sockaddr,
            addrlen,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    if let Err(e) = check_io_result(result) {
        close_fixed_fd_background(fixed);
        return Err(e);
    }
    Ok(fixed)
}

/// Create a socket via io_uring with direct fd installation.
///
/// The socket is installed directly into the fixed file table via
/// `file_index()` — no process fd is allocated, no `register_files()`
/// syscall is needed.
///
/// Shared by TCP and UDP socket creation.
pub(crate) async fn create_socket_direct(domain: i32, sock_type: i32) -> io::Result<FixedFd> {
    let (fixed, slot_id) = CURRENT_REACTOR.with(|r| -> io::Result<_> {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("create_socket_direct: reactor not initialized");

        let (fixed, dest) = reactor.alloc_fixed_slot()?;
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        // SOCK_CLOEXEC is omitted: direct fds bypass the process fd table,
        // so close-on-exec is not applicable. SOCK_NONBLOCK is kept as it
        // affects the socket's I/O behavior.
        let sqe = io_uring::opcode::Socket::new(
            domain,
            sock_type | libc::SOCK_NONBLOCK,
            0,
        )
        .file_index(Some(dest))
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        Ok((fixed, slot_id))
    })?;

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    if let Err(e) = check_io_result(result) {
        // Socket creation failed — release the pre-allocated slot.
        CURRENT_REACTOR.with(|r| {
            r.borrow_mut().as_mut().unwrap().deregister_fixed_fd(fixed);
        });
        return Err(e);
    }
    Ok(fixed)
}

/// Set a socket option via io_uring `SOCKET_URING_OP_SETSOCKOPT`.
///
/// # Safety
/// The caller must ensure `optval` points to valid data of at least
/// `optlen` bytes that remains valid until the operation completes.
pub async fn setsockopt(
    fd: FixedFd,
    level: u32,
    optname: u32,
    optval: *const libc::c_void,
    optlen: u32,
) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("setsockopt: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::SetSockOpt::new(
            io_uring::types::Fixed(fd.index()),
            level,
            optname,
            optval,
            optlen,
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

/// Bind a socket via io_uring IORING_OP_BIND.
pub(crate) async fn submit_bind(fd: FixedFd, sockaddr: *const libc::sockaddr, addrlen: libc::socklen_t) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_bind: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Bind::new(
            io_uring::types::Fixed(fd.index()),
            sockaddr,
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

/// Listen on a socket via io_uring IORING_OP_LISTEN.
async fn submit_listen(fd: FixedFd, backlog: u32) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_listen: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Listen::new(
            io_uring::types::Fixed(fd.index()),
            backlog as i32,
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

/// Fire-and-forget close of a direct fixed fd via the ring.
///
/// Submits `IORING_OP_CLOSE` with `user_data=0` so the CQE is silently
/// discarded. Also releases the slot from local tracking.
/// Used for error-path cleanup.
pub(crate) fn close_fixed_fd_background(fd: FixedFd) {
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("close_fixed_fd_background: reactor not initialized");

        let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fd.index()))
            .build()
            .user_data(0);

        reactor.push_sqe(sqe);
        reactor.deregister_fixed_fd(fd);
    });
}
