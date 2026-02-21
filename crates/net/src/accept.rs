//! Multishot accept stream.

use std::cell::Cell;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use monterey_reactor::{FixedFd, MultiShotSlot, CURRENT_REACTOR};
use monterey_reactor::submit::check_io_result;

use crate::msg_pool::MSG_POOL;

/// A lazily-resolved peer socket address.
///
/// For single-shot accept ([`accept_once`]), the address is available
/// immediately — the kernel fills it via the Accept SQE at zero extra cost.
/// For multishot accept ([`AcceptStream`]), the address is resolved on demand
/// via `getpeername(2)`, saving a syscall per connection when the caller
/// doesn't need the peer address.
pub struct LazySocketAddr {
    addr: Cell<Option<SocketAddr>>,
    raw_fd: i32,
}

impl LazySocketAddr {
    /// Create a pre-resolved address (kernel provided it for free).
    fn resolved(addr: SocketAddr, raw_fd: i32) -> Self {
        Self { addr: Cell::new(Some(addr)), raw_fd }
    }

    /// Create a deferred address (will call `getpeername` on first access).
    fn deferred(raw_fd: i32) -> Self {
        Self { addr: Cell::new(None), raw_fd }
    }

    /// Resolve the peer address, calling `getpeername(2)` if not already known.
    ///
    /// The result is cached — subsequent calls return the cached value.
    pub fn resolve(&self) -> io::Result<SocketAddr> {
        if let Some(addr) = self.addr.get() {
            return Ok(addr);
        }
        let addr = getpeername(self.raw_fd)?;
        self.addr.set(Some(addr));
        Ok(addr)
    }

    /// Returns the address if already resolved, without making a syscall.
    pub fn get(&self) -> Option<SocketAddr> {
        self.addr.get()
    }
}

impl fmt::Display for LazySocketAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.addr.get() {
            Some(addr) => write!(f, "{addr}"),
            None => write!(f, "<unresolved>"),
        }
    }
}

impl fmt::Debug for LazySocketAddr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.addr.get() {
            Some(addr) => write!(f, "LazySocketAddr({addr})"),
            None => write!(f, "LazySocketAddr(<unresolved>, fd={})", self.raw_fd),
        }
    }
}

/// Start a multishot accept on a listening socket.
///
/// Returns a stream that yields new connections as they arrive.
/// A single SQE is submitted; the kernel generates a CQE per connection.
/// Cancelled automatically when the `AcceptStream` is dropped.
pub fn accept(listener: FixedFd) -> AcceptStream {
    let (user_data, slot) = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("accept: reactor not initialized");

        let ud = reactor.next_multi_user_data(monterey_reactor::OpType::Io);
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
/// Uses a pre-allocated `MsgPool` entry for the `sockaddr_storage` so
/// the kernel can write the peer address with zero heap allocation.
pub async fn accept_once(listener: FixedFd) -> io::Result<(FixedFd, LazySocketAddr)> {
    let (msg_idx, addr_ptr, len_ptr) =
        MSG_POOL.with(|p| p.borrow_mut().alloc_accept());

    let slot_id = CURRENT_REACTOR.with(|r| {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("accept_once: reactor not initialized");

        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Accept::new(
            io_uring::types::Fixed(listener.index()),
            addr_ptr,
            len_ptr,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, _flags) = monterey_reactor::submit::YieldOnCompletion::new(slot_id).await;
    let raw_fd = check_io_result(result)?;

    // Register the new fd as a fixed fd.
    let fixed = CURRENT_REACTOR.with(|r| {
        r.borrow_mut()
            .as_mut()
            .unwrap()
            .register_files(&[raw_fd])
    })?[0];

    // The kernel filled the sockaddr via the Accept SQE — zero extra cost.
    let peer_sockaddr = MSG_POOL.with(|p| {
        let pool = p.borrow();
        parse_sockaddr(pool.addr(msg_idx), pool.addrlen(msg_idx))
    })?;

    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));
    Ok((fixed, LazySocketAddr::resolved(peer_sockaddr, raw_fd)))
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
    ///
    /// Returns a [`LazySocketAddr`] that defers the `getpeername(2)` syscall
    /// until [`LazySocketAddr::resolve`] is called. If the caller never needs
    /// the peer address, no syscall is made.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<(FixedFd, LazySocketAddr)>>> {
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

                // AcceptMulti CQEs don't carry the peer address.
                // Defer getpeername(2) until the caller actually needs it.
                Poll::Ready(Some(Ok((fixed, LazySocketAddr::deferred(raw_fd)))))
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
