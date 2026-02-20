//! Multishot accept stream.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use monterey_reactor::{FixedFd, MultiShotSlot, CURRENT_REACTOR};
use monterey_reactor::submit::check_io_result;

/// Start a multishot accept on a listening socket.
///
/// Returns a stream that yields new connections as they arrive.
/// A single SQE is submitted; the kernel generates a CQE per connection.
/// Cancelled automatically when the `AcceptStream` is dropped.
pub fn accept(listener: FixedFd) -> AcceptStream {
    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("accept: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = MultiShotSlot::new();
        reactor.multishot_insert(ud, slot.clone());

        let sqe = io_uring::opcode::AcceptMulti::new(
            io_uring::types::Fixed(listener.index()),
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot)
    });

    AcceptStream {
        _listener: listener,
        user_data,
        slot,
    }
}

/// Accept exactly one connection (not multishot).
///
/// Pre-allocates a `sockaddr_storage` on the heap so the kernel can write
/// the peer address; parses it after the CQE arrives.
pub async fn accept_once(listener: FixedFd) -> io::Result<(FixedFd, SocketAddr)> {
    // Heap-allocate the address buffers so their addresses are stable across
    // the await point regardless of any future-state moves before pinning.
    let mut peer_addr = Box::new(unsafe { std::mem::zeroed::<libc::sockaddr_storage>() });
    let mut peer_addrlen = Box::new(
        std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t,
    );

    let slot = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("accept_once: reactor not initialized");

        let ud = reactor.next_user_data(monterey_reactor::OpType::Io);
        let slot = monterey_reactor::CompletionSlot::new();
        reactor.completion_map_insert(ud, slot.clone());

        let sqe = io_uring::opcode::Accept::new(
            io_uring::types::Fixed(listener.index()),
            peer_addr.as_mut() as *mut libc::sockaddr_storage as *mut libc::sockaddr,
            peer_addrlen.as_mut() as *mut libc::socklen_t,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot
    });

    let (result, _flags) = monterey_reactor::submit::YieldOnCompletion::new(slot).await;
    let raw_fd = check_io_result(result)?;

    // Register the new fd as a fixed fd.
    let fixed = CURRENT_REACTOR.with(|r| {
        r.borrow_mut()
            .as_mut()
            .unwrap()
            .register_files(&[raw_fd])
    })?[0];

    let peer_sockaddr = parse_sockaddr(&peer_addr, *peer_addrlen)?;
    Ok((fixed, peer_sockaddr))
}

/// Parse a `sockaddr_storage` into a `SocketAddr`.
pub(crate) fn parse_sockaddr(
    storage: &libc::sockaddr_storage,
    _len: libc::socklen_t,
) -> io::Result<SocketAddr> {
    // SAFETY: the kernel filled `storage` with a valid address of the
    // appropriate family.
    unsafe {
        match storage.ss_family as libc::c_int {
            libc::AF_INET => {
                let sa = &*(storage as *const _ as *const libc::sockaddr_in);
                let ip = std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr));
                let port = u16::from_be(sa.sin_port);
                Ok(SocketAddr::from((ip, port)))
            }
            libc::AF_INET6 => {
                let sa = &*(storage as *const _ as *const libc::sockaddr_in6);
                let ip = std::net::Ipv6Addr::from(sa.sin6_addr.s6_addr);
                let port = u16::from_be(sa.sin6_port);
                Ok(SocketAddr::from((ip, port)))
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unsupported address family",
            )),
        }
    }
}

/// Retrieve the peer address of a connected socket via `getpeername(2)`.
///
/// No io_uring opcode exists for this, so it uses a synchronous libc call
/// (same exception category as `setsockopt`).
fn getpeername(raw_fd: i32) -> io::Result<SocketAddr> {
    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let mut len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
    let rc = unsafe {
        libc::getpeername(
            raw_fd,
            &mut storage as *mut _ as *mut libc::sockaddr,
            &mut len,
        )
    };
    if rc < 0 {
        return Err(io::Error::last_os_error());
    }
    parse_sockaddr(&storage, len)
}

/// A stream of incoming TCP connections from a multishot accept.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct AcceptStream {
    _listener: FixedFd,
    user_data: u64,
    slot: Rc<MultiShotSlot>,
}

impl AcceptStream {
    /// Poll for the next accepted connection.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<(FixedFd, SocketAddr)>>> {
        match self.slot.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(
                        io::Error::from_raw_os_error(-raw.result),
                    )));
                }

                let raw_fd = raw.result;

                // Register the new fd as a fixed fd.
                let fixed = match CURRENT_REACTOR.with(|r| {
                    r.borrow_mut()
                        .as_mut()
                        .unwrap()
                        .register_files(&[raw_fd])
                }) {
                    Ok(fds) => fds[0],
                    Err(e) => return Poll::Ready(Some(Err(e))),
                };

                // AcceptMulti CQEs don't carry the peer address, so we
                // retrieve it via getpeername(2) (synchronous, no io_uring
                // opcode exists for this).
                let peer = match getpeername(raw_fd) {
                    Ok(addr) => addr,
                    Err(e) => return Poll::Ready(Some(Err(e))),
                };

                Poll::Ready(Some(Ok((fixed, peer))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for AcceptStream {
    fn drop(&mut self) {
        CURRENT_REACTOR.with(|r| {
            if let Ok(mut guard) = r.try_borrow_mut() {
                if let Some(reactor) = guard.as_mut() {
                    reactor.cancel_op(self.user_data);
                }
            }
        });
    }
}
