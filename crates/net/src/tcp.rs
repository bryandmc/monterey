//! TCP socket lifecycle.

use std::io;
use std::net::SocketAddr;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

use crate::msg_pool::write_sockaddr;

/// Create a TCP listener bound to the given address.
///
/// Internally performs: `socket()` → `setsockopt()` → `bind()` → `listen()`,
/// all via io_uring (except `setsockopt` which has no io_uring equivalent).
/// Returns a fixed fd ready for `accept()` / `accept_once()`.
pub async fn tcp_listen(addr: SocketAddr, backlog: u32) -> io::Result<FixedFd> {
    let raw_fd = create_tcp_socket(addr.is_ipv6()).await?;

    // Set SO_REUSEADDR (no io_uring equivalent for setsockopt).
    let one: libc::c_int = 1;
    // SAFETY: raw_fd is a valid socket, one is a valid c_int pointer.
    unsafe {
        libc::setsockopt(
            raw_fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEADDR,
            &one as *const _ as *const libc::c_void,
            std::mem::size_of_val(&one) as libc::socklen_t,
        )
    };

    // Bind via io_uring IORING_OP_BIND.
    // SAFETY: sockaddr_storage is a plain-data struct, zeroed is a valid representation.
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr(&mut storage, addr);
    if let Err(e) = submit_bind(raw_fd, &storage as *const _ as *const libc::sockaddr, addrlen).await {
        close_fd_background(raw_fd);
        return Err(e);
    }

    // Listen via io_uring IORING_OP_LISTEN.
    if let Err(e) = submit_listen(raw_fd, backlog).await {
        close_fd_background(raw_fd);
        return Err(e);
    }

    register_fd(raw_fd)
}

/// Connect to a remote TCP endpoint.
///
/// Internally: `socket()` → async `IORING_OP_CONNECT`.
pub async fn tcp_connect(addr: SocketAddr) -> io::Result<FixedFd> {
    let raw_fd = create_tcp_socket(addr.is_ipv6()).await?;
    let fixed = register_fd(raw_fd)?;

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
        // Connect failed — close the socket and release the fixed fd slot.
        CURRENT_REACTOR.with(|r| {
            let mut guard = r.borrow_mut();
            let reactor = guard.as_mut().unwrap();
            let sqe = io_uring::opcode::Close::new(io_uring::types::Fixed(fixed.index()))
                .build()
                .user_data(0);
            reactor.push_sqe(sqe);
            reactor.deregister_fixed_fd(fixed);
        });
        return Err(e);
    }
    Ok(fixed)
}

/// Create a TCP socket via io_uring IORING_OP_SOCKET.
async fn create_tcp_socket(ipv6: bool) -> io::Result<i32> {
    let domain = if ipv6 { libc::AF_INET6 } else { libc::AF_INET };

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("create_tcp_socket: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Socket::new(
            domain,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _) = YieldOnCompletion::new(slot_id).await;
    Ok(check_io_result(result)?)
}

/// Bind a socket via io_uring IORING_OP_BIND.
async fn submit_bind(raw_fd: i32, sockaddr: *const libc::sockaddr, addrlen: libc::socklen_t) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_bind: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Bind::new(
            io_uring::types::Fd(raw_fd),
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
async fn submit_listen(raw_fd: i32, backlog: u32) -> io::Result<()> {
    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_listen: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Listen::new(
            io_uring::types::Fd(raw_fd),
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

/// Fire-and-forget close of a raw fd via the ring.
///
/// Submits `IORING_OP_CLOSE` with `user_data=0` so the CQE is silently
/// discarded. Used for error-path cleanup where we don't need to await
/// the close result.
fn close_fd_background(raw_fd: i32) {
    CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("close_fd_background: reactor not initialized");

        let sqe = io_uring::opcode::Close::new(io_uring::types::Fd(raw_fd))
            .build()
            .user_data(0);

        reactor.push_sqe(sqe);
    });
}

fn register_fd(raw_fd: i32) -> io::Result<FixedFd> {
    CURRENT_REACTOR.with(|r| {
        r.borrow_mut()
            .as_mut()
            .expect("register_fd: reactor not initialized")
            .register_files(&[raw_fd])
    })
    .map(|v| v[0])
}

