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
/// For multishot accept ([`AcceptStream`]), the address is not available —
/// direct fd installation bypasses the process fd table, so `getpeername(2)`
/// cannot be used. If the peer address is needed, use [`accept_once`] instead.
pub struct LazySocketAddr {
    addr: Cell<Option<SocketAddr>>,
}

impl LazySocketAddr {
    /// Create a pre-resolved address (kernel provided it for free).
    fn resolved(addr: SocketAddr) -> Self {
        Self { addr: Cell::new(Some(addr)) }
    }

    /// Create a deferred address (multishot accept — no address available).
    fn deferred() -> Self {
        Self { addr: Cell::new(None) }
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
        .allocate_file_index(true)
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
/// Uses direct fd installation — the accepted socket is installed directly
/// into the fixed file table. The peer address is filled by the kernel via
/// the Accept SQE's addr/addrlen parameters at zero extra cost.
pub async fn accept_once(listener: FixedFd) -> io::Result<(FixedFd, LazySocketAddr)> {
    let (msg_idx, addr_ptr, len_ptr) =
        MSG_POOL.with(|p| p.borrow_mut().alloc_accept());

    let (fixed, slot_id) = CURRENT_REACTOR.with(|r| -> io::Result<_> {
        let mut guard = r.borrow_mut();
        let reactor = guard.as_mut().expect("accept_once: reactor not initialized");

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
        CURRENT_REACTOR.with(|r| {
            r.borrow_mut().as_mut().unwrap().deregister_fixed_fd(fixed);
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
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct AcceptStream {
    _listener: FixedFd,
    user_data: u64,
    slot: Rc<MultiShotSlot>,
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
        match self.slot.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(
                        io::Error::from_raw_os_error(-raw.result),
                    )));
                }

                // With allocate_file_index(true), CQE result is the
                // kernel-allocated fixed file table slot index.
                let slot_index = raw.result as u32;

                // Sync our local tracking with the kernel's allocation.
                CURRENT_REACTOR.with(|r| {
                    r.borrow_mut()
                        .as_mut()
                        .unwrap()
                        .mark_slot_occupied(slot_index);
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
