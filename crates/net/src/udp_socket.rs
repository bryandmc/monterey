//! UDP socket wrapper with timeouts and socket options.

use std::cell::Cell;
use std::io;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use monterey_reactor::FixedFd;

use crate::tcp::close_fixed_fd_background;
use crate::udp::RecvMsgStream;

/// A UDP socket with optional read/write timeouts and full socket options.
///
/// Provides stdlib-equivalent functionality using io_uring under the hood.
/// All socket options use `SOCKET_URING_OP_SETSOCKOPT` /
/// `SOCKET_URING_OP_GETSOCKOPT` — fully async, no syscalls.
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use monterey_net::UdpSocket;
///
/// let sock = UdpSocket::bind("0.0.0.0:5353".parse().unwrap()).await?;
/// let mut buf = [0u8; 1500];
/// let (n, peer) = sock.recv_from(&mut buf).await?;
/// sock.send_to(&buf[..n], peer).await?;
/// # Ok(())
/// # }
/// ```
pub struct UdpSocket {
    fd: FixedFd,
    read_timeout: Cell<Option<Duration>>,
    write_timeout: Cell<Option<Duration>>,
}

impl UdpSocket {
    /// Create a UDP socket bound to the given address.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::udp::udp_bind(addr).await?;
        Ok(Self::from_fd(fd))
    }

    /// Create a UDP socket bound with `SO_REUSEPORT`.
    pub async fn bind_reuseport(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::udp::udp_bind_reuseport(addr).await?;
        Ok(Self::from_fd(fd))
    }

    /// Create a UDP socket bound with `SO_REUSEADDR`.
    pub async fn bind_reuseaddr(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::udp::udp_bind_reuseaddr(addr).await?;
        Ok(Self::from_fd(fd))
    }

    /// Wrap an existing fixed fd.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self {
            fd,
            read_timeout: Cell::new(None),
            write_timeout: Cell::new(None),
        }
    }

    /// Access the underlying fixed fd (escape hatch for raw APIs).
    pub fn fd(&self) -> FixedFd {
        self.fd
    }

    // ── Timeouts ────────────────────────────────────────────────────────────

    pub fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.read_timeout.set(timeout);
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) {
        self.write_timeout.set(timeout);
    }

    pub fn read_timeout(&self) -> Option<Duration> {
        self.read_timeout.get()
    }

    pub fn write_timeout(&self) -> Option<Duration> {
        self.write_timeout.get()
    }

    // ── Core I/O ────────────────────────────────────────────────────────────

    /// "Connect" to a remote address (sets default destination for send/recv).
    pub async fn connect(&self, addr: SocketAddr) -> io::Result<()> {
        crate::udp::udp_connect(self.fd, addr).await
    }

    /// Send a datagram to a specific address.
    pub async fn send_to(&self, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
        let fd = self.fd;
        if let Some(dur) = self.write_timeout.get() {
            match monterey_timer::timeout(dur, crate::udp::send_to(fd, data, addr)).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::udp::send_to(fd, data, addr).await
        }
    }

    /// Receive a datagram into a caller-provided buffer.
    pub async fn recv_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let fd = self.fd;
        if let Some(dur) = self.read_timeout.get() {
            match monterey_timer::timeout(dur, crate::udp::recv_from(fd, buf)).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::udp::recv_from(fd, buf).await
        }
    }

    /// Send on a connected socket.
    pub async fn send(&self, data: &[u8]) -> io::Result<usize> {
        let fd = self.fd;
        if let Some(dur) = self.write_timeout.get() {
            match monterey_timer::timeout(dur, crate::send::send(fd, data)).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::send::send(fd, data).await
        }
    }

    /// Receive on a connected socket.
    pub async fn recv(&self, buf: &mut [u8]) -> io::Result<usize> {
        let fd = self.fd;
        let timeout_dur = self.read_timeout.get();
        let provided = if let Some(dur) = timeout_dur {
            match monterey_timer::timeout(dur, crate::recv::recv_once(fd, 0)).await {
                Ok(r) => r?,
                Err(_) => return Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::recv::recv_once(fd, 0).await?
        };
        let n = provided.len().min(buf.len());
        buf[..n].copy_from_slice(&provided.as_slice()[..n]);
        Ok(n)
    }

    // ── Zero-copy send ──────────────────────────────────────────────────────

    /// Send a datagram to a specific address via zero-copy sendmsg.
    ///
    /// The kernel pins the data pages and DMA-transfers directly from them.
    pub async fn send_to_zc(&self, data: &[u8], addr: SocketAddr) -> io::Result<usize> {
        let fd = self.fd;
        if let Some(dur) = self.write_timeout.get() {
            match monterey_timer::timeout(dur, crate::udp::send_to_zc(fd, data, addr)).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::udp::send_to_zc(fd, data, addr).await
        }
    }

    // ── Peek ────────────────────────────────────────────────────────────────

    /// Peek at the next datagram without consuming it (`MSG_PEEK`).
    pub async fn peek_from(&self, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let fd = self.fd;
        if let Some(dur) = self.read_timeout.get() {
            match monterey_timer::timeout(dur, crate::udp::peek_from(fd, buf)).await {
                Ok(r) => r,
                Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
            }
        } else {
            crate::udp::peek_from(fd, buf).await
        }
    }

    /// Peek on a connected socket without consuming the datagram.
    pub async fn peek(&self, buf: &mut [u8]) -> io::Result<usize> {
        let (n, _) = self.peek_from(buf).await?;
        Ok(n)
    }

    // ── Multishot recv ──────────────────────────────────────────────────────

    /// Start a multishot recvmsg using the provided buffer ring.
    ///
    /// Returns a stream of [`crate::Datagram`]s with payload + sender address.
    /// One SQE handles many datagrams — much more efficient than per-datagram
    /// recv for high-throughput UDP servers.
    pub fn recv_msg_multi(&self, buf_group: u16) -> RecvMsgStream {
        crate::udp::recv_msg_multi(self.fd, buf_group)
    }

    // ── Broadcast ───────────────────────────────────────────────────────────

    /// Enable or disable `SO_BROADCAST`.
    pub async fn set_broadcast(&self, on: bool) -> io::Result<()> {
        set_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_BROADCAST, on as libc::c_int).await
    }

    /// Get the `SO_BROADCAST` setting.
    pub async fn broadcast(&self) -> io::Result<bool> {
        get_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_BROADCAST)
            .await
            .map(|v| v != 0)
    }

    // ── TTL ─────────────────────────────────────────────────────────────────

    /// Set the `IP_TTL` (time-to-live for unicast packets).
    pub async fn set_ttl(&self, ttl: u32) -> io::Result<()> {
        set_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_TTL, ttl as libc::c_int).await
    }

    /// Get the `IP_TTL`.
    pub async fn ttl(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_TTL)
            .await
            .map(|v| v as u32)
    }

    // ── Multicast TTL ───────────────────────────────────────────────────────

    /// Set the multicast TTL (`IP_MULTICAST_TTL`).
    pub async fn set_multicast_ttl_v4(&self, ttl: u32) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IP,
            libc::IP_MULTICAST_TTL,
            ttl as libc::c_int,
        )
        .await
    }

    /// Get the multicast TTL.
    pub async fn multicast_ttl_v4(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_MULTICAST_TTL)
            .await
            .map(|v| v as u32)
    }

    // ── Multicast loopback ──────────────────────────────────────────────────

    /// Enable or disable multicast loopback (`IP_MULTICAST_LOOP`).
    pub async fn set_multicast_loop_v4(&self, on: bool) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IP,
            libc::IP_MULTICAST_LOOP,
            on as libc::c_int,
        )
        .await
    }

    /// Get multicast loopback status.
    pub async fn multicast_loop_v4(&self) -> io::Result<bool> {
        get_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_MULTICAST_LOOP)
            .await
            .map(|v| v != 0)
    }

    /// Enable or disable IPv6 multicast loopback (`IPV6_MULTICAST_LOOP`).
    pub async fn set_multicast_loop_v6(&self, on: bool) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_MULTICAST_LOOP,
            on as libc::c_int,
        )
        .await
    }

    /// Get IPv6 multicast loopback status.
    pub async fn multicast_loop_v6(&self) -> io::Result<bool> {
        get_int_sockopt(self.fd, libc::IPPROTO_IPV6, libc::IPV6_MULTICAST_LOOP)
            .await
            .map(|v| v != 0)
    }

    // ── Multicast membership ────────────────────────────────────────────────

    /// Join an IPv4 multicast group.
    ///
    /// `multiaddr` is the multicast group address.
    /// `interface` is the local interface address (`Ipv4Addr::UNSPECIFIED`
    /// for the default interface).
    pub async fn join_multicast_v4(
        &self,
        multiaddr: Ipv4Addr,
        interface: Ipv4Addr,
    ) -> io::Result<()> {
        let mreq = libc::ip_mreq {
            imr_multiaddr: libc::in_addr {
                s_addr: u32::from(multiaddr).to_be(),
            },
            imr_interface: libc::in_addr {
                s_addr: u32::from(interface).to_be(),
            },
        };
        crate::setsockopt(
            self.fd,
            libc::IPPROTO_IP as u32,
            libc::IP_ADD_MEMBERSHIP as u32,
            &mreq as *const _ as *const libc::c_void,
            std::mem::size_of_val(&mreq) as u32,
        )
        .await
    }

    /// Leave an IPv4 multicast group.
    pub async fn leave_multicast_v4(
        &self,
        multiaddr: Ipv4Addr,
        interface: Ipv4Addr,
    ) -> io::Result<()> {
        let mreq = libc::ip_mreq {
            imr_multiaddr: libc::in_addr {
                s_addr: u32::from(multiaddr).to_be(),
            },
            imr_interface: libc::in_addr {
                s_addr: u32::from(interface).to_be(),
            },
        };
        crate::setsockopt(
            self.fd,
            libc::IPPROTO_IP as u32,
            libc::IP_DROP_MEMBERSHIP as u32,
            &mreq as *const _ as *const libc::c_void,
            std::mem::size_of_val(&mreq) as u32,
        )
        .await
    }

    /// Join an IPv6 multicast group.
    ///
    /// `interface` is the interface index (0 for default).
    pub async fn join_multicast_v6(
        &self,
        multiaddr: Ipv6Addr,
        interface: u32,
    ) -> io::Result<()> {
        let mreq = libc::ipv6_mreq {
            ipv6mr_multiaddr: libc::in6_addr {
                s6_addr: multiaddr.octets(),
            },
            ipv6mr_interface: interface,
        };
        crate::setsockopt(
            self.fd,
            libc::IPPROTO_IPV6 as u32,
            libc::IPV6_ADD_MEMBERSHIP as u32,
            &mreq as *const _ as *const libc::c_void,
            std::mem::size_of_val(&mreq) as u32,
        )
        .await
    }

    /// Leave an IPv6 multicast group.
    pub async fn leave_multicast_v6(
        &self,
        multiaddr: Ipv6Addr,
        interface: u32,
    ) -> io::Result<()> {
        let mreq = libc::ipv6_mreq {
            ipv6mr_multiaddr: libc::in6_addr {
                s6_addr: multiaddr.octets(),
            },
            ipv6mr_interface: interface,
        };
        crate::setsockopt(
            self.fd,
            libc::IPPROTO_IPV6 as u32,
            libc::IPV6_DROP_MEMBERSHIP as u32,
            &mreq as *const _ as *const libc::c_void,
            std::mem::size_of_val(&mreq) as u32,
        )
        .await
    }

    // ── Multicast interface ─────────────────────────────────────────────────

    /// Set the outgoing multicast interface (`IP_MULTICAST_IF`).
    pub async fn set_multicast_if_v4(&self, interface: Ipv4Addr) -> io::Result<()> {
        let addr = libc::in_addr {
            s_addr: u32::from(interface).to_be(),
        };
        crate::setsockopt(
            self.fd,
            libc::IPPROTO_IP as u32,
            libc::IP_MULTICAST_IF as u32,
            &addr as *const _ as *const libc::c_void,
            std::mem::size_of_val(&addr) as u32,
        )
        .await
    }

    /// Set the outgoing multicast interface for IPv6 (`IPV6_MULTICAST_IF`).
    pub async fn set_multicast_if_v6(&self, interface: u32) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_MULTICAST_IF,
            interface as libc::c_int,
        )
        .await
    }

    // ── Buffer sizes ────────────────────────────────────────────────────────

    /// Set the kernel receive buffer size (`SO_RCVBUF`).
    pub async fn set_rcvbuf(&self, size: usize) -> io::Result<()> {
        set_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_RCVBUF, size as libc::c_int).await
    }

    /// Get the kernel receive buffer size.
    pub async fn rcvbuf(&self) -> io::Result<usize> {
        get_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_RCVBUF)
            .await
            .map(|v| v as usize)
    }

    /// Set the kernel send buffer size (`SO_SNDBUF`).
    pub async fn set_sndbuf(&self, size: usize) -> io::Result<()> {
        set_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_SNDBUF, size as libc::c_int).await
    }

    /// Get the kernel send buffer size.
    pub async fn sndbuf(&self) -> io::Result<usize> {
        get_int_sockopt(self.fd, libc::SOL_SOCKET, libc::SO_SNDBUF)
            .await
            .map(|v| v as usize)
    }

    // ── Type of Service ─────────────────────────────────────────────────────

    /// Set `IP_TOS` (type of service / DSCP).
    pub async fn set_tos(&self, tos: u32) -> io::Result<()> {
        set_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_TOS, tos as libc::c_int).await
    }

    /// Get `IP_TOS`.
    pub async fn tos(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IP, libc::IP_TOS)
            .await
            .map(|v| v as u32)
    }

    /// Set IPv6 traffic class (`IPV6_TCLASS`).
    pub async fn set_tclass_v6(&self, tclass: u32) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_TCLASS,
            tclass as libc::c_int,
        )
        .await
    }

    /// Get IPv6 traffic class.
    pub async fn tclass_v6(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IPV6, libc::IPV6_TCLASS)
            .await
            .map(|v| v as u32)
    }

    // ── IPv6 only ───────────────────────────────────────────────────────────

    /// Set `IPV6_V6ONLY` — restrict to IPv6 connections only.
    pub async fn set_only_v6(&self, on: bool) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_V6ONLY,
            on as libc::c_int,
        )
        .await
    }

    /// Get `IPV6_V6ONLY`.
    pub async fn only_v6(&self) -> io::Result<bool> {
        get_int_sockopt(self.fd, libc::IPPROTO_IPV6, libc::IPV6_V6ONLY)
            .await
            .map(|v| v != 0)
    }

    // ── Multicast hops (IPv6) ───────────────────────────────────────────────

    /// Set IPv6 multicast hop limit (`IPV6_MULTICAST_HOPS`).
    pub async fn set_multicast_hops_v6(&self, hops: u32) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_MULTICAST_HOPS,
            hops as libc::c_int,
        )
        .await
    }

    /// Get IPv6 multicast hop limit.
    pub async fn multicast_hops_v6(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IPV6, libc::IPV6_MULTICAST_HOPS)
            .await
            .map(|v| v as u32)
    }

    /// Set IPv6 unicast hop limit (`IPV6_UNICAST_HOPS`).
    pub async fn set_unicast_hops_v6(&self, hops: u32) -> io::Result<()> {
        set_int_sockopt(
            self.fd,
            libc::IPPROTO_IPV6,
            libc::IPV6_UNICAST_HOPS,
            hops as libc::c_int,
        )
        .await
    }

    /// Get IPv6 unicast hop limit.
    pub async fn unicast_hops_v6(&self) -> io::Result<u32> {
        get_int_sockopt(self.fd, libc::IPPROTO_IPV6, libc::IPV6_UNICAST_HOPS)
            .await
            .map(|v| v as u32)
    }
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        close_fixed_fd_background(self.fd);
    }
}

// ── Helpers ─────────────────────────────────────────────────────────────────

/// Set an integer socket option via io_uring.
async fn set_int_sockopt(
    fd: FixedFd,
    level: i32,
    optname: i32,
    value: libc::c_int,
) -> io::Result<()> {
    crate::setsockopt(
        fd,
        level as u32,
        optname as u32,
        &value as *const _ as *const libc::c_void,
        std::mem::size_of_val(&value) as u32,
    )
    .await
}

/// Get an integer socket option via io_uring.
async fn get_int_sockopt(
    fd: FixedFd,
    level: i32,
    optname: i32,
) -> io::Result<libc::c_int> {
    let mut value: libc::c_int = 0;
    crate::getsockopt(
        fd,
        level as u32,
        optname as u32,
        &mut value as *mut _ as *mut libc::c_void,
        std::mem::size_of_val(&value) as u32,
    )
    .await?;
    Ok(value)
}
