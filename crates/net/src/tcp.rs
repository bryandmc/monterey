//! TCP socket lifecycle.

use std::io;
use std::net::SocketAddr;

use monterey_reactor::{FixedFd, CURRENT_REACTOR};
use monterey_reactor::submit::{YieldOnCompletion, check_io_result};

/// Create a TCP listener bound to the given address.
///
/// Internally performs: `socket()` → `setsockopt()` → `bind()` → `listen()`,
/// all via io_uring (except `setsockopt` which has no io_uring equivalent).
/// Returns a fixed fd ready for `accept()` / `accept_once()`.
pub async fn tcp_listen(addr: SocketAddr, backlog: u32) -> io::Result<FixedFd> {
    let raw_fd = create_tcp_socket(addr.is_ipv6()).await?;

    // Set SO_REUSEADDR (no io_uring equivalent for setsockopt).
    let one: libc::c_int = 1;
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
    let (sockaddr, addrlen) = sockaddr_from_std(addr);
    if let Err(e) = submit_bind(raw_fd, &sockaddr, addrlen).await {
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

    let (sockaddr, addrlen) = sockaddr_from_std(addr);

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("tcp_connect: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Connect::new(
            io_uring::types::Fixed(fixed.index()),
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
    Ok(fixed)
}

/// Create a TCP socket via io_uring IORING_OP_SOCKET.
async fn create_tcp_socket(ipv6: bool) -> io::Result<i32> {
    let domain = if ipv6 { libc::AF_INET6 } else { libc::AF_INET };

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("create_tcp_socket: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Socket::new(
            domain,
            libc::SOCK_STREAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _) = YieldOnCompletion::new(slot).await;
    Ok(check_io_result(result)?)
}

/// Bind a socket via io_uring IORING_OP_BIND.
async fn submit_bind(raw_fd: i32, sockaddr: &[u8], addrlen: libc::socklen_t) -> io::Result<()> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_bind: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Bind::new(
            io_uring::types::Fd(raw_fd),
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

/// Listen on a socket via io_uring IORING_OP_LISTEN.
async fn submit_listen(raw_fd: i32, backlog: u32) -> io::Result<()> {
    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("submit_listen: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Listen::new(
            io_uring::types::Fd(raw_fd),
            backlog as i32,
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

/// Convert a `std::net::SocketAddr` to a raw sockaddr buffer.
fn sockaddr_from_std(addr: SocketAddr) -> (Vec<u8>, libc::socklen_t) {
    match addr {
        SocketAddr::V4(v4) => {
            let mut sa: libc::sockaddr_in = unsafe { std::mem::zeroed() };
            sa.sin_family = libc::AF_INET as libc::sa_family_t;
            sa.sin_port = v4.port().to_be();
            sa.sin_addr.s_addr = u32::from(*v4.ip()).to_be();
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    &sa as *const _ as *const u8,
                    std::mem::size_of_val(&sa),
                )
            };
            (bytes.to_vec(), std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t)
        }
        SocketAddr::V6(v6) => {
            let mut sa: libc::sockaddr_in6 = unsafe { std::mem::zeroed() };
            sa.sin6_family = libc::AF_INET6 as libc::sa_family_t;
            sa.sin6_port = v6.port().to_be();
            sa.sin6_addr.s6_addr = v6.ip().octets();
            let bytes = unsafe {
                std::slice::from_raw_parts(
                    &sa as *const _ as *const u8,
                    std::mem::size_of_val(&sa),
                )
            };
            (bytes.to_vec(), std::mem::size_of::<libc::sockaddr_in6>() as libc::socklen_t)
        }
    }
}
