//! High-level linked I/O chain builder.
//!
//! `IoChain` wraps `LinkedChain` to provide a clean API for chaining
//! ordered file I/O operations (write → fsync → write) without exposing
//! io_uring SQEs or reactor internals.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use monterey_buffers::OwnedBuf;
use monterey_reactor::{submit_linked_chain, ChainError, ChainFuture, FixedFd, LinkedChain};

/// Builder for linked I/O chains.
///
/// Operations are submitted atomically and executed in order by the kernel
/// via `IOSQE_IO_LINK`. If any operation fails, subsequent ones are cancelled.
///
/// # Example
///
/// ```no_run
/// # use monterey_reactor::FixedFd;
/// # use monterey_buffers::OwnedBuf;
/// # async fn example(wal_fd: FixedFd, data_fd: FixedFd, wal_buf: OwnedBuf, hdr_buf: OwnedBuf) -> std::io::Result<()> {
/// monterey_fs::IoChain::new()
///     .write_fixed(wal_fd, 0, &wal_buf, 4096)
///     .fdatasync(wal_fd)
///     .write_fixed(data_fd, 0, &hdr_buf, 512)
///     .submit()
///     .await?;
/// # Ok(())
/// # }
/// ```
pub struct IoChain {
    inner: LinkedChain,
}

impl IoChain {
    pub fn new() -> Self {
        Self {
            inner: LinkedChain::new(),
        }
    }

    /// Append a WRITE_FIXED operation to the chain.
    ///
    /// Writes `len` bytes from the registered buffer to `fd` at `offset`.
    pub fn write_fixed(self, fd: FixedFd, offset: u64, buf: &OwnedBuf, len: u32) -> Self {
        let sqe = io_uring::opcode::WriteFixed::new(
            io_uring::types::Fixed(fd.index()),
            buf.as_ptr(),
            len,
            buf.index(),
        )
        .offset(offset)
        .build();

        Self {
            inner: self.inner.push(sqe),
        }
    }

    /// Append a WRITE operation from a raw pointer to the chain.
    ///
    /// Writes `len` bytes from `ptr` to `fd` at `offset`.
    /// Caller must guarantee the data lives until `.submit().await` completes.
    pub fn write(self, fd: FixedFd, offset: u64, ptr: *const u8, len: u32) -> Self {
        let sqe = io_uring::opcode::Write::new(io_uring::types::Fixed(fd.index()), ptr, len)
            .offset(offset)
            .build();

        Self {
            inner: self.inner.push(sqe),
        }
    }

    /// Append an FDATASYNC operation to the chain.
    pub fn fdatasync(self, fd: FixedFd) -> Self {
        let sqe = io_uring::opcode::Fsync::new(io_uring::types::Fixed(fd.index()))
            .flags(io_uring::types::FsyncFlags::DATASYNC)
            .build();

        Self {
            inner: self.inner.push(sqe),
        }
    }

    /// Append an FSYNC operation to the chain.
    pub fn fsync(self, fd: FixedFd) -> Self {
        let sqe = io_uring::opcode::Fsync::new(io_uring::types::Fixed(fd.index())).build();

        Self {
            inner: self.inner.push(sqe),
        }
    }

    /// Append an FTRUNCATE operation to the chain.
    pub fn ftruncate(self, fd: FixedFd, len: u64) -> Self {
        let sqe = io_uring::opcode::Ftruncate::new(io_uring::types::Fixed(fd.index()), len).build();

        Self {
            inner: self.inner.push(sqe),
        }
    }

    /// Submit the chain and return a future that resolves when all operations complete.
    pub fn submit(self) -> IoChainFuture {
        IoChainFuture {
            inner: submit_linked_chain(self.inner),
        }
    }
}

impl Default for IoChain {
    fn default() -> Self {
        Self::new()
    }
}

/// Future returned by [`IoChain::submit()`].
///
/// Resolves to `Ok(())` if all operations succeeded, or the first error.
pub struct IoChainFuture {
    inner: ChainFuture,
}

impl Future for IoChainFuture {
    type Output = io::Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match Pin::new(&mut this.inner).poll(cx) {
            Poll::Ready(Ok(_)) => Poll::Ready(Ok(())),
            Poll::Ready(Err(ChainError { error, .. })) => Poll::Ready(Err(error)),
            Poll::Pending => Poll::Pending,
        }
    }
}
