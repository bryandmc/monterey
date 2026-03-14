//! Unix domain sockets.
//!
//! Reuses the same infrastructure as TCP — `create_socket_direct()`,
//! `submit_bind()`, `submit_listen()` — with `AF_UNIX` and `sockaddr_un`.
//! All send/recv/close/shutdown functions work unchanged since they
//! operate on [`FixedFd`].

use std::io;
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use monterey_reactor::submit::{check_io_result, YieldOnCompletion};
use monterey_reactor::{with_reactor_mut, FixedFd};

use crate::stream::StreamInner;
use crate::tcp::{close_fixed_fd_background, create_socket_direct, submit_bind, submit_listen};

// ── sockaddr_un helper ───────────────────────────────────────────────────────

/// Write a filesystem path into a `sockaddr_storage` as `sockaddr_un`.
///
/// Truncates the path to 107 bytes + NUL (the `sun_path` limit).
/// Returns the address length for bind/connect.
fn write_sockaddr_un(
    storage: &mut libc::sockaddr_storage,
    path: &Path,
) -> libc::socklen_t {
    let sun = storage as *mut _ as *mut libc::sockaddr_un;
    // SAFETY: sockaddr_un is a plain-data struct; zeroed is valid.
    unsafe {
        (*sun) = std::mem::zeroed();
        (*sun).sun_family = libc::AF_UNIX as libc::sa_family_t;

        let path_bytes = path.as_os_str().as_encoded_bytes();
        let max_len = std::mem::size_of_val(&(*sun).sun_path) - 1; // leave room for NUL
        let copy_len = path_bytes.len().min(max_len);
        std::ptr::copy_nonoverlapping(
            path_bytes.as_ptr(),
            (*sun).sun_path.as_mut_ptr() as *mut u8,
            copy_len,
        );
        // NUL terminator (already zeroed, but be explicit).
        *((*sun).sun_path.as_mut_ptr().add(copy_len) as *mut u8) = 0;

        // Address length: offset of sun_path + actual path bytes + NUL.
        let offset = std::mem::offset_of!(libc::sockaddr_un, sun_path);
        (offset + copy_len + 1) as libc::socklen_t
    }
}

// ── Free functions (low-level) ───────────────────────────────────────────────

/// Create a Unix stream listener bound to the given path.
///
/// Internally: `socket(AF_UNIX, STREAM)` → `bind` → `listen`.
/// Uses direct fd installation.
pub async fn unix_listen(path: &Path, backlog: u32) -> io::Result<FixedFd> {
    let fixed = create_socket_direct(libc::AF_UNIX, libc::SOCK_STREAM).await?;

    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr_un(&mut storage, path);

    if let Err(e) = submit_bind(
        fixed,
        &storage as *const _ as *const libc::sockaddr,
        addrlen,
    )
    .await
    {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    if let Err(e) = submit_listen(fixed, backlog).await {
        close_fixed_fd_background(fixed);
        return Err(e);
    }

    Ok(fixed)
}

/// Connect to a Unix stream socket at the given path.
///
/// Internally: `socket(AF_UNIX, STREAM)` → `connect`.
/// Uses direct fd installation.
pub async fn unix_connect(path: &Path) -> io::Result<FixedFd> {
    let fixed = create_socket_direct(libc::AF_UNIX, libc::SOCK_STREAM).await?;

    let mut storage: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
    let addrlen = write_sockaddr_un(&mut storage, path);

    let slot_id = with_reactor_mut(|reactor| {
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
        close_fixed_fd_background(fixed);
        return Err(e);
    }
    Ok(fixed)
}

// ── UnixListener ─────────────────────────────────────────────────────────────

/// A Unix stream listener.
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use monterey_net::UnixListener;
///
/// let listener = UnixListener::bind("/tmp/my.sock").await?;
/// loop {
///     let stream = listener.accept().await?;
///     monterey_executor::spawn(async move {
///         // handle connection
///     });
/// }
/// # }
/// ```
pub struct UnixListener {
    fd: FixedFd,
}

impl UnixListener {
    /// Create a Unix listener bound to the given path.
    pub async fn bind(path: impl AsRef<Path>) -> io::Result<Self> {
        let fd = unix_listen(path.as_ref(), 1024).await?;
        Ok(Self { fd })
    }

    /// Wrap an existing listening fd.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self { fd }
    }

    /// Accept a single connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        let (fd, _addr) = crate::accept_once(self.fd).await?;
        Ok(UnixStream::from_fd(fd))
    }

    /// Access the underlying fixed fd.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }
}

impl Drop for UnixListener {
    fn drop(&mut self) {
        close_fixed_fd_background(self.fd);
    }
}

// ── UnixStream ───────────────────────────────────────────────────────────────

/// A Unix stream with `AsyncRead` and `AsyncWrite` support.
///
/// # Examples
///
/// ```no_run
/// # async fn example() -> std::io::Result<()> {
/// use monterey_net::UnixStream;
/// use futures::io::{AsyncReadExt, AsyncWriteExt};
///
/// let mut stream = UnixStream::connect("/tmp/my.sock").await?;
/// stream.write_all(b"hello").await?;
/// let mut buf = [0u8; 1024];
/// let n = stream.read(&mut buf).await?;
/// # Ok(())
/// # }
/// ```
pub struct UnixStream {
    inner: StreamInner,
}

impl UnixStream {
    /// Connect to a Unix stream socket at the given path.
    pub async fn connect(path: impl AsRef<Path>) -> io::Result<Self> {
        let fd = unix_connect(path.as_ref()).await?;
        Ok(Self::from_fd(fd))
    }

    /// Connect with a timeout.
    pub async fn connect_timeout(path: impl AsRef<Path>, duration: Duration) -> io::Result<Self> {
        let path = path.as_ref().to_owned();
        match monterey_timer::timeout(duration, unix_connect(&path)).await {
            Ok(result) => Ok(Self::from_fd(result?)),
            Err(_) => Err(io::Error::from(io::ErrorKind::TimedOut)),
        }
    }

    /// Wrap an existing fixed fd.
    pub fn from_fd(fd: FixedFd) -> Self {
        Self {
            inner: StreamInner::new(fd),
        }
    }

    /// Create a connected pair of Unix streams via `socketpair(2)`.
    ///
    /// Both fds are registered into the fixed file table.
    pub fn pair() -> io::Result<(Self, Self)> {
        let mut fds = [0i32; 2];
        let rc = unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_STREAM | libc::SOCK_NONBLOCK,
                0,
                fds.as_mut_ptr(),
            )
        };
        if rc < 0 {
            return Err(io::Error::last_os_error());
        }

        // Register both raw fds into the fixed file table.
        let fixed = with_reactor_mut(|reactor| reactor.register_files(&fds));
        // Close the raw fds — we only use the fixed fds from here.
        unsafe {
            libc::close(fds[0]);
            libc::close(fds[1]);
        }
        let fixed = fixed?;

        Ok((Self::from_fd(fixed[0]), Self::from_fd(fixed[1])))
    }

    /// Access the underlying fixed fd for fast-path APIs.
    pub fn fd(&self) -> FixedFd {
        self.inner.fd
    }

    pub fn set_read_timeout(&self, timeout: Option<Duration>) {
        self.inner.set_read_timeout(timeout);
    }

    pub fn set_write_timeout(&self, timeout: Option<Duration>) {
        self.inner.set_write_timeout(timeout);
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

impl futures::io::AsyncRead for UnixStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.get_mut().inner.poll_read(cx, buf)
    }
}

impl futures::io::AsyncWrite for UnixStream {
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
