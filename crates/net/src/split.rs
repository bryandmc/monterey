//! Split a socket fd into independent send and recv halves.
//!
//! Enables concurrent send and recv on the same socket from separate tasks
//! on the same core — the io_uring equivalent of tokio's `TcpStream::into_split()`.
//!
//! Both halves are `!Send` (single core) and share the underlying `FixedFd`.
//! The fd is closed automatically when **both** halves are dropped.
//!
//! # Examples
//!
//! ```no_run
//! # async fn example() -> std::io::Result<()> {
//! use monterey_net::{tcp_connect, split};
//!
//! let fd = tcp_connect("127.0.0.1:8080".parse().unwrap()).await?;
//! let (tx, rx) = split(fd);
//!
//! // Spawn recv drainer in its own task
//! monterey_executor::spawn(async move {
//!     while let Some(Ok(buf)) = rx.recv(0).await {
//!         // process incoming data
//!     }
//! });
//!
//! // Send from the current task
//! tx.send(b"hello").await?;
//! tx.send(b"world").await?;
//! tx.close().await?;
//! # Ok(())
//! # }
//! ```

use std::cell::Cell;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use monterey_buffers::{BufferRef, OwnedBuf, ProvidedBufRef};
use monterey_reactor::FixedFd;

use crate::recv::RecvStream;
use crate::send::ZcSendResult;

// ── Shared state ────────────────────────────────────────────────────────────

/// Tracks whether each half has been dropped so the last one closes the fd.
struct SplitState {
    /// Bit 0: send half alive. Bit 1: recv half alive.
    alive: Cell<u8>,
}

impl SplitState {
    fn new() -> Self {
        Self {
            alive: Cell::new(0b11), // both alive
        }
    }

    /// Clear a bit and return true if this was the last half.
    fn drop_half(&self, bit: u8) -> bool {
        let prev = self.alive.get();
        self.alive.set(prev & !bit);
        prev & !bit == 0
    }
}

// ── split() ─────────────────────────────────────────────────────────────────

/// Split a socket fd into independent send and recv halves.
///
/// Both halves can be moved into separate tasks on the same core.
/// The fd is closed when both halves are dropped.
pub fn split(fd: FixedFd) -> (SendHalf, RecvHalf) {
    let state = Rc::new(SplitState::new());
    (
        SendHalf {
            fd,
            state: state.clone(),
        },
        RecvHalf { fd, state },
    )
}

// ── SendHalf ────────────────────────────────────────────────────────────────

/// The sending half of a split socket.
///
/// Provides all send variants (plain, fixed-buffer, zero-copy).
/// `!Send` — must stay on the core where `split()` was called.
pub struct SendHalf {
    fd: FixedFd,
    state: Rc<SplitState>,
}

impl SendHalf {
    /// The underlying fixed fd.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }

    /// Send data via `IORING_OP_SEND`.
    pub async fn send(&self, data: &[u8]) -> io::Result<usize> {
        crate::send::send(self.fd, data).await
    }

    /// Send from a registered buffer (no `copy_from_user`).
    pub async fn send_fixed(&self, data: &BufferRef) -> io::Result<usize> {
        crate::send::send_fixed(self.fd, data).await
    }

    /// Zero-copy send. The buffer is held until the kernel is done with it.
    pub async fn send_zc(&self, data: OwnedBuf) -> io::Result<usize> {
        crate::send::send_zc(self.fd, data).await
    }

    /// Zero-copy send with usage reporting.
    pub async fn send_zc_report(&self, data: &OwnedBuf) -> io::Result<ZcSendResult> {
        crate::send::send_zc_report(self.fd, data).await
    }

    /// Send consecutive provided buffers via `IORING_OP_SEND_BUNDLE`.
    pub async fn send_bundle(&self, buf_group: u16, len: u32) -> io::Result<usize> {
        crate::send::send_bundle(self.fd, buf_group, len).await
    }

    /// Gracefully shut down the write side.
    pub async fn shutdown(&self) -> io::Result<()> {
        crate::shutdown::shutdown(self.fd, crate::shutdown::Shutdown::Write).await
    }

    /// Close the fd immediately (also closes the recv half).
    pub async fn close(self) -> io::Result<()> {
        // Drop will handle the state tracking, but we do an explicit close.
        // Mark the send half as gone before closing.
        let was_last = self.state.drop_half(0b01);
        let fd = self.fd;
        // Prevent the Drop impl from double-closing.
        std::mem::forget(self);
        if was_last {
            crate::shutdown::close(fd).await
        } else {
            // Recv half is still alive — it will close when dropped.
            // But we can shut down the write direction.
            crate::shutdown::shutdown(fd, crate::shutdown::Shutdown::Write).await
        }
    }
}

impl Drop for SendHalf {
    fn drop(&mut self) {
        if self.state.drop_half(0b01) {
            crate::tcp::close_fixed_fd_background(self.fd);
        }
    }
}

// ── RecvHalf ────────────────────────────────────────────────────────────────

/// The receiving half of a split socket.
///
/// Provides single-shot and multishot recv. The multishot `RecvStream` is
/// created lazily via [`recv`](RecvHalf::recv) and cancelled on drop.
///
/// `!Send` — must stay on the core where `split()` was called.
pub struct RecvHalf {
    fd: FixedFd,
    state: Rc<SplitState>,
}

impl RecvHalf {
    /// The underlying fixed fd.
    pub fn fd(&self) -> FixedFd {
        self.fd
    }

    /// Start a multishot recv stream using the provided buffer ring.
    ///
    /// Returns a [`RecvHalfStream`] that yields `ProvidedBufRef` per message.
    /// The stream auto-cancels when dropped.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example(rx: monterey_net::RecvHalf) {
    /// while let Some(Ok(buf)) = rx.recv(0).await {
    ///     let _data: &[u8] = buf.as_slice();
    /// }
    /// # }
    /// ```
    pub fn recv(&self, buf_group: u16) -> RecvHalfStream {
        RecvHalfStream {
            inner: crate::recv::recv(self.fd, buf_group),
        }
    }

    /// Receive exactly one message (not multishot).
    pub async fn recv_once(&self, buf_group: u16) -> io::Result<ProvidedBufRef> {
        crate::recv::recv_once(self.fd, buf_group).await
    }

    /// Gracefully shut down the read side.
    pub async fn shutdown(&self) -> io::Result<()> {
        crate::shutdown::shutdown(self.fd, crate::shutdown::Shutdown::Read).await
    }

    /// Close the fd immediately (also closes the send half).
    pub async fn close(self) -> io::Result<()> {
        let was_last = self.state.drop_half(0b10);
        let fd = self.fd;
        std::mem::forget(self);
        if was_last {
            crate::shutdown::close(fd).await
        } else {
            crate::shutdown::shutdown(fd, crate::shutdown::Shutdown::Read).await
        }
    }
}

impl Drop for RecvHalf {
    fn drop(&mut self) {
        if self.state.drop_half(0b10) {
            crate::tcp::close_fixed_fd_background(self.fd);
        }
    }
}

// ── RecvHalfStream ──────────────────────────────────────────────────────────

/// A multishot recv stream owned by a [`RecvHalf`].
///
/// Wraps [`RecvStream`] and provides an ergonomic async iteration API.
/// Auto-cancels when dropped.
pub struct RecvHalfStream {
    inner: RecvStream,
}

impl RecvHalfStream {
    /// Poll for the next received buffer.
    pub fn poll_next(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ProvidedBufRef>>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }

    /// Await the next received buffer.
    ///
    /// Returns `None` when the connection is closed.
    pub async fn next(&mut self) -> Option<io::Result<ProvidedBufRef>> {
        std::future::poll_fn(|cx| self.poll_next(cx)).await
    }
}
