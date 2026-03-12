//! Multishot accept stream.

use std::cell::Cell;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use monterey_reactor::submit::{check_io_result, MultiCompletion};
use monterey_reactor::{with_reactor_mut, FixedFd};

use crate::msg_pool::MSG_POOL;

/// A lazily-resolved peer socket address.
///
/// For single-shot accept ([`accept_once`]), the address is available
/// immediately — the kernel fills it via the Accept SQE at zero extra cost.
/// For multishot accept ([`AcceptStream`]), the address is not available —
/// direct fd installation bypasses the process fd table, so `getpeername(2)`
/// cannot be used. If the peer address is needed, use [`accept_once`] instead.
pub struct LazySocketAddr {
    addr: Cell<Option<SocketAddr>>,
}

impl LazySocketAddr {
    /// Create a pre-resolved address (kernel provided it for free).
    fn resolved(addr: SocketAddr) -> Self {
        Self {
            addr: Cell::new(Some(addr)),
        }
    }

    /// Create a deferred address (multishot accept — no address available).
    fn deferred() -> Self {
        Self {
            addr: Cell::new(None),
        }
    }

    /// Returns the address if already resolved.
    ///
    /// For single-shot accept, this always returns `Some`.
    /// For multishot accept with direct fd installation, this returns `None`
    /// because no raw fd exists for `getpeername(2)`.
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
            None => write!(f, "LazySocketAddr(<unresolved>)"),
        }
    }
}

/// Start a multishot accept on a listening socket.
///
/// Returns a stream that yields new connections as they arrive.
/// A single SQE is submitted; the kernel generates a CQE per connection.
/// Uses `allocate_file_index(true)` so accepted fds are installed directly
/// into the fixed file table — no `register_files()` syscall per connection.
/// Cancelled automatically when the `AcceptStream` is dropped.
///
/// # Examples
///
/// ```no_run
/// # use monterey_reactor::FixedFd;
/// # async fn example(listener: FixedFd) {
/// use std::pin::Pin;
/// let mut stream = monterey_net::accept(listener);
/// while let Some(Ok((fd, peer))) = std::future::poll_fn(|cx| {
///     Pin::new(&mut stream).poll_next(cx)
/// }).await {
///     // handle connection with fd
/// }
/// # }
/// ```
pub fn accept(listener: FixedFd) -> AcceptStream {
    let (user_data, slot_id) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::AcceptMulti::new(io_uring::types::Fixed(listener.index()))
            .allocate_file_index(true)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    AcceptStream {
        _listener: listener,
        multi: MultiCompletion::new(slot_id, user_data),
    }
}

/// Accept exactly one connection (not multishot).
///
/// Uses direct fd installation — the accepted socket is installed directly
/// into the fixed file table. The peer address is filled by the kernel via
/// the Accept SQE's addr/addrlen parameters at zero extra cost.
///
/// # Examples
///
/// ```no_run
/// # use monterey_reactor::FixedFd;
/// # async fn example(listener: FixedFd) -> std::io::Result<()> {
/// let (conn_fd, peer) = monterey_net::accept_once(listener).await?;
/// println!("connection from {peer}");
/// # Ok(())
/// # }
/// ```
pub async fn accept_once(listener: FixedFd) -> io::Result<(FixedFd, LazySocketAddr)> {
    let (msg_idx, addr_ptr, len_ptr) = MSG_POOL.with(|p| p.borrow_mut().alloc_accept());

    let (fixed, slot_id) = with_reactor_mut(|reactor| -> io::Result<_> {
        let (fixed, dest) = reactor.alloc_fixed_slot()?;
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Accept::new(
            io_uring::types::Fixed(listener.index()),
            addr_ptr,
            len_ptr,
        )
        .file_index(Some(dest))
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        Ok((fixed, slot_id))
    })?;

    let (result, _flags) = monterey_reactor::submit::YieldOnCompletion::new(slot_id).await;
    if let Err(e) = check_io_result(result) {
        // Accept failed — release the pre-allocated slot.
        with_reactor_mut(|reactor| {
            reactor.deregister_fixed_fd(fixed);
        });
        MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));
        return Err(e);
    }

    // The kernel filled the sockaddr via the Accept SQE — zero extra cost.
    let peer_sockaddr = MSG_POOL.with(|p| {
        let pool = p.borrow();
        parse_sockaddr(pool.addr(msg_idx), pool.addrlen(msg_idx))
    })?;

    MSG_POOL.with(|p| p.borrow_mut().release(msg_idx));
    Ok((fixed, LazySocketAddr::resolved(peer_sockaddr)))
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

/// A stream of incoming TCP connections from a multishot accept.
///
/// Uses `allocate_file_index(true)` so the kernel auto-allocates fixed file
/// table slots — no `register_files()` syscall per connection.
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop (handled by `MultiCompletion`).
pub struct AcceptStream {
    _listener: FixedFd,
    multi: MultiCompletion,
}

impl AcceptStream {
    /// Poll for the next accepted connection.
    ///
    /// Returns a [`LazySocketAddr`] without a resolved peer address.
    /// AcceptMulti with direct fd installation doesn't provide the peer
    /// address — use [`accept_once`] if you need it.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<(FixedFd, LazySocketAddr)>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(-raw.result))));
                }

                // With allocate_file_index(true), CQE result is the
                // kernel-allocated fixed file table slot index.
                let slot_index = raw.result as u32;

                // Sync our local tracking with the kernel's allocation.
                with_reactor_mut(|reactor| {
                    reactor.mark_slot_occupied(slot_index);
                });

                let fixed = FixedFd(slot_index);

                // AcceptMulti doesn't carry the peer address.
                Poll::Ready(Some(Ok((fixed, LazySocketAddr::deferred()))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}
