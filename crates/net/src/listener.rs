//! TCP listener wrapper.

use std::io;
use std::net::SocketAddr;

use monterey_reactor::FixedFd;

use crate::stream::TcpStream;
use crate::tcp::close_fixed_fd_background;

/// A TCP listener that accepts connections and wraps them in [`TcpStream`].
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use monterey_net::TcpListener;
///
/// let listener = TcpListener::bind("127.0.0.1:8080".parse().unwrap()).await?;
/// loop {
///     let (stream, peer) = listener.accept().await?;
///     monterey_executor::spawn(async move {
///         // handle connection with stream (AsyncRead + AsyncWrite)
///         let _ = peer;
///     });
/// }
/// # }
/// ```
pub struct TcpListener {
    fd: FixedFd,
}

impl TcpListener {
    /// Create a TCP listener bound to the given address.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::tcp::tcp_listen(addr, 1024).await?;
        Ok(Self { fd })
    }

    /// Create a TCP listener with `SO_REUSEPORT`.
    pub async fn bind_reuseport(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::tcp::tcp_listen_reuseport(addr, 1024).await?;
        Ok(Self { fd })
    }

    /// Wrap an existing listening fd.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self { fd }
    }

    /// Accept a single connection.
    ///
    /// Returns a [`TcpStream`] and the peer's socket address.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (fd, lazy_addr) = crate::accept_once(self.fd).await?;
        let addr = lazy_addr
            .get()
            .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
        Ok((TcpStream::from_fd(fd), addr))
    }

    /// Access the underlying fixed fd for raw multishot accept.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }
}

impl Drop for TcpListener {
    fn drop(&mut self) {
        close_fixed_fd_background(self.fd);
    }
}
