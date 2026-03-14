//! UDP socket wrapper with timeouts.

use std::cell::Cell;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use monterey_reactor::FixedFd;

use crate::tcp::close_fixed_fd_background;

/// A UDP socket with optional read/write timeouts.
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
        Ok(Self {
            fd,
            read_timeout: Cell::new(None),
            write_timeout: Cell::new(None),
        })
    }

    /// Wrap an existing fixed fd.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self {
            fd,
            read_timeout: Cell::new(None),
            write_timeout: Cell::new(None),
        }
    }

    /// Access the underlying fixed fd.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.read_timeout.set(timeout);
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) {
        self.write_timeout.set(timeout);
    }

    /// "Connect" to a remote address (sets default destination).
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
}

impl Drop for UdpSocket {
    fn drop(&mut self) {
        close_fixed_fd_background(self.fd);
    }
}
