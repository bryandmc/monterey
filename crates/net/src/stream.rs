//! TCP stream wrapper with `AsyncRead` / `AsyncWrite`.
//!
//! This is the "slow path" — reads copy data from provided buffers into
//! caller-supplied `&mut [u8]`, and writes copy data into an owned `Vec`
//! for the SQE. For zero-copy I/O, use the raw [`send()`](crate::send) /
//! [`recv()`](crate::recv) functions with the underlying [`FixedFd`].

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use monterey_buffers::ProvidedBufRef;
use monterey_reactor::FixedFd;

use crate::recv::recv_once;
use crate::send::send;
use crate::tcp::close_fixed_fd_background;

// ── Shared async stream state machine ────────────────────────────────────────

enum ReadState {
    Idle,
    /// Leftover data from a previous recv that didn't fit in the caller's buffer.
    Buffered { data: ProvidedBufRef, offset: usize },
    /// In-flight recv_once future.
    Reading(Pin<Box<dyn Future<Output = io::Result<ProvidedBufRef>>>>),
}

enum WriteState {
    Idle,
    /// In-flight send future.
    Writing(Pin<Box<dyn Future<Output = io::Result<usize>>>>),
    /// In-flight shutdown(Write) future for poll_close.
    Closing(Pin<Box<dyn Future<Output = io::Result<()>>>>),
}

/// Shared state machine backing `AsyncRead` / `AsyncWrite` for both
/// [`TcpStream`] and [`UnixStream`](crate::UnixStream).
pub(crate) struct StreamInner {
    pub fd: FixedFd,
    closed: Cell<bool>,
    read_timeout: Cell<Option<Duration>>,
    write_timeout: Cell<Option<Duration>>,
    read_state: ReadState,
    write_state: WriteState,
}

impl StreamInner {
    pub fn new(fd: FixedFd) -> Self {
        Self {
            fd,
            closed: Cell::new(false),
            read_timeout: Cell::new(None),
            write_timeout: Cell::new(None),
            read_state: ReadState::Idle,
            write_state: WriteState::Idle,
        }
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.read_timeout.set(timeout);
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) {
        self.write_timeout.set(timeout);
    }

    pub fn mark_closed(&self) {
        self.closed.set(true);
    }

    // ── AsyncRead impl ───────────────────────────────────────────────────

    pub fn poll_read(
        &mut self,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            match &mut self.read_state {
                ReadState::Buffered { data, offset } => {
                    let remaining = &data.as_slice()[*offset..];
                    let n = remaining.len().min(buf.len());
                    buf[..n].copy_from_slice(&remaining[..n]);
                    *offset += n;
                    if *offset >= data.len() {
                        self.read_state = ReadState::Idle;
                    }
                    return Poll::Ready(Ok(n));
                }
                ReadState::Idle => {
                    let fd = self.fd;
                    let timeout_dur = self.read_timeout.get();
                    let fut: Pin<Box<dyn Future<Output = io::Result<ProvidedBufRef>>>> =
                        if let Some(dur) = timeout_dur {
                            Box::pin(async move {
                                match monterey_timer::timeout(dur, recv_once(fd, 0)).await {
                                    Ok(r) => r,
                                    Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
                                }
                            })
                        } else {
                            Box::pin(recv_once(fd, 0))
                        };
                    self.read_state = ReadState::Reading(fut);
                    // Fall through to poll the new future.
                }
                ReadState::Reading(fut) => {
                    return match fut.as_mut().poll(cx) {
                        Poll::Ready(Ok(provided_buf)) => {
                            let available = provided_buf.len();
                            let n = available.min(buf.len());
                            buf[..n].copy_from_slice(&provided_buf.as_slice()[..n]);
                            if n < available {
                                self.read_state = ReadState::Buffered {
                                    data: provided_buf,
                                    offset: n,
                                };
                            } else {
                                self.read_state = ReadState::Idle;
                            }
                            Poll::Ready(Ok(n))
                        }
                        Poll::Ready(Err(e)) => {
                            self.read_state = ReadState::Idle;
                            Poll::Ready(Err(e))
                        }
                        Poll::Pending => Poll::Pending,
                    };
                }
            }
        }
    }

    // ── AsyncWrite impl ──────────────────────────────────────────────────

    pub fn poll_write(
        &mut self,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if matches!(self.write_state, WriteState::Idle) {
            let fd = self.fd;
            let data = buf.to_vec();
            let timeout_dur = self.write_timeout.get();
            let fut: Pin<Box<dyn Future<Output = io::Result<usize>>>> =
                if let Some(dur) = timeout_dur {
                    Box::pin(async move {
                        match monterey_timer::timeout(dur, send(fd, &data)).await {
                            Ok(r) => r,
                            Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
                        }
                    })
                } else {
                    Box::pin(async move { send(fd, &data).await })
                };
            self.write_state = WriteState::Writing(fut);
        }

        match &mut self.write_state {
            WriteState::Writing(fut) => match fut.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    self.write_state = WriteState::Idle;
                    Poll::Ready(result)
                }
                Poll::Pending => Poll::Pending,
            },
            WriteState::Closing(_) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "stream is closing",
            ))),
            WriteState::Idle => unreachable!(),
        }
    }

    pub fn poll_flush(&mut self) -> Poll<io::Result<()>> {
        // TCP has no userspace buffer at our level.
        Poll::Ready(Ok(()))
    }

    pub fn poll_close(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !matches!(self.write_state, WriteState::Closing(_)) {
            let fd = self.fd;
            self.write_state = WriteState::Closing(Box::pin(async move {
                crate::shutdown::shutdown(fd, crate::Shutdown::Write).await
            }));
        }
        match &mut self.write_state {
            WriteState::Closing(fut) => match fut.as_mut().poll(cx) {
                Poll::Ready(result) => {
                    self.write_state = WriteState::Idle;
                    Poll::Ready(result)
                }
                Poll::Pending => Poll::Pending,
            },
            _ => unreachable!(),
        }
    }
}

impl Drop for StreamInner {
    fn drop(&mut self) {
        if !self.closed.get() {
            close_fixed_fd_background(self.fd);
        }
    }
}

// ── TcpStream ────────────────────────────────────────────────────────────────

/// A TCP stream with `AsyncRead` and `AsyncWrite` support.
///
/// This is the "slow path" wrapper — reads copy data from the provided buffer
/// ring into the caller's `&mut [u8]`, and writes copy data into a `Vec` for
/// the SQE. For zero-copy I/O, use [`fd()`](TcpStream::fd) to access the
/// underlying [`FixedFd`] and call the raw [`send()`](crate::send) /
/// [`recv()`](crate::recv) functions directly.
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use monterey_net::TcpStream;
/// use futures::io::{AsyncReadExt, AsyncWriteExt};
///
/// let mut stream = TcpStream::connect("127.0.0.1:8080".parse().unwrap()).await?;
/// stream.write_all(b"hello").await?;
/// let mut buf = [0u8; 1024];
/// let n = stream.read(&mut buf).await?;
/// # Ok(())
/// # }
/// ```
pub struct TcpStream {
    inner: StreamInner,
}

impl TcpStream {
    /// Connect to a remote TCP endpoint.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        let fd = crate::tcp::tcp_connect(addr).await?;
        Ok(Self::from_fd(fd))
    }

    /// Connect with a timeout.
    pub async fn connect_timeout(addr: SocketAddr, duration: Duration) -> io::Result<Self> {
        match monterey_timer::timeout(duration, crate::tcp::tcp_connect(addr)).await {
            Ok(result) => Ok(Self::from_fd(result?)),
            Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
        }
    }

    /// Wrap an existing fixed fd in a `TcpStream`.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self {
            inner: StreamInner::new(fd),
        }
    }

    /// Access the underlying fixed fd for fast-path APIs.
    pub fn fd(&self) -> FixedFd {
        self.inner.fd
    }

    /// Set the read timeout. `None` disables it.
    pub fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.inner.set_read_timeout(timeout);
    }

    /// Set the write timeout. `None` disables it.
    pub fn set_write_timeout(&self, timeout: Option<Duration>) {
        self.inner.set_write_timeout(timeout);
    }

    /// Set `TCP_NODELAY`.
    pub async fn set_nodelay(&self, nodelay: bool) -> io::Result<()> {
        let val: libc::c_int = if nodelay { 1 } else { 0 };
        crate::setsockopt(
            self.inner.fd,
            libc::IPPROTO_TCP as u32,
            libc::TCP_NODELAY as u32,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of_val(&val) as u32,
        )
        .await
    }

    /// Gracefully shut down the socket.
    pub async fn shutdown(&self, how: crate::Shutdown) -> io::Result<()> {
        crate::shutdown::shutdown(self.inner.fd, how).await
    }

    /// Close the socket and consume the stream.
    pub async fn close(self) -> io::Result<()> {
        self.inner.mark_closed();
        crate::shutdown::close(self.inner.fd).await
    }
}

impl futures::io::AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().inner.poll_read(cx, buf)
    }
}

impl futures::io::AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().inner.poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().inner.poll_flush()
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.get_mut().inner.poll_close(cx)
    }
}
