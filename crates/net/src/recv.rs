//! Multishot recv stream using provided buffer rings.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use monterey_buffers::ProvidedBufRef;
use monterey_reactor::submit::{check_io_result, MultiCompletion, YieldOnCompletion};
use monterey_reactor::{with_reactor_mut, FixedFd};

/// CQE flag: the buffer still has space and will be reused by the kernel
/// for the next receive (incremental provided buffer mode).
const IORING_CQE_F_BUF_MORE: u32 = 1 << 4;

/// Start a multishot recv on a socket using the provided buffer ring.
///
/// Returns a stream that yields a `ProvidedBufRef` per incoming message.
/// Cancelled automatically when the `RecvStream` is dropped.
///
/// # Examples
///
/// ```ignore
/// let mut stream = recv(fd, 0);
/// while let Some(Ok(buf)) = futures::future::poll_fn(|cx| {
///     Pin::new(&mut stream).poll_next(cx)
/// }).await {
///     let data: &[u8] = buf.as_slice();
///     // buf recycled to provided ring on drop
/// }
/// ```
pub fn recv(fd: FixedFd, buf_group: u16) -> RecvStream {
    let (user_data, slot_id) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMulti::new(io_uring::types::Fixed(fd.index()), buf_group)
            .build()
            .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    RecvStream {
        _fd: fd,
        multi: MultiCompletion::new(slot_id, user_data),
        _buf_group: buf_group,
    }
}

/// Receive exactly one message (not multishot).
pub async fn recv_once(fd: FixedFd, buf_group: u16) -> io::Result<ProvidedBufRef> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::Recv::new(
            io_uring::types::Fixed(fd.index()),
            std::ptr::null_mut(),
            0,
        )
        .buf_group(buf_group)
        .build()
        .flags(io_uring::squeue::Flags::BUFFER_SELECT)
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, flags) = YieldOnCompletion::new(slot_id).await;
    let len = check_io_result(result)? as usize;

    // Extract the buffer ID and BUF_MORE flag from the CQE flags.
    let buf_id = (flags >> 16) as u16;
    let buf_more = flags & IORING_CQE_F_BUF_MORE != 0;

    let ring = monterey_reactor::current_provided_ring();
    Ok(ProvidedBufRef::from_cqe_inc(ring, len, buf_id, buf_more))
}

/// A stream of received messages from a multishot recv.
///
/// Cancelled via `IORING_OP_ASYNC_CANCEL` on drop (handled by `MultiCompletion`).
pub struct RecvStream {
    _fd: FixedFd,
    _buf_group: u16,
    multi: MultiCompletion,
}

impl RecvStream {
    /// Poll for the next received message.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<ProvidedBufRef>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(-raw.result))));
                }

                let len = raw.result as usize;
                // The kernel puts the selected buffer ID in CQE flags bits 31..16.
                let buf_id = (raw.flags >> 16) as u16;
                // BUF_MORE: kernel still holds this buffer (incremental mode).
                let buf_more = raw.flags & IORING_CQE_F_BUF_MORE != 0;

                let ring = monterey_reactor::current_provided_ring();
                Poll::Ready(Some(Ok(ProvidedBufRef::from_cqe_inc(
                    ring, len, buf_id, buf_more,
                ))))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

// ── Bundle recv ─────────────────────────────────────────────────────────────

/// Start a multishot bundle recv on a socket using the provided buffer ring.
///
/// Like [`recv`] but with bundle mode: each CQE may reference multiple
/// consecutive provided buffers. The first CQE always yields a single buffer;
/// subsequent CQEs may yield a bundle (multiple consecutive buffer IDs).
///
/// Returns a stream that yields `Vec<ProvidedBufRef>` per CQE.
/// Cancelled automatically when the `RecvBundleStream` is dropped.
pub fn recv_bundle(fd: FixedFd, buf_group: u16) -> RecvBundleStream {
    let (user_data, slot_id) = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_multi_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvMultiBundle::new(
            io_uring::types::Fixed(fd.index()),
            buf_group,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        (ud, slot_id)
    });

    RecvBundleStream {
        _fd: fd,
        multi: MultiCompletion::new(slot_id, user_data),
        _buf_group: buf_group,
    }
}

/// A stream of received message bundles from a multishot bundle recv.
///
/// Each poll yields a `Vec<ProvidedBufRef>` — one or more consecutive buffers
/// consumed by a single CQE. Cancelled via `IORING_OP_ASYNC_CANCEL` on drop.
pub struct RecvBundleStream {
    _fd: FixedFd,
    _buf_group: u16,
    multi: MultiCompletion,
}

impl RecvBundleStream {
    /// Poll for the next bundle of received buffers.
    ///
    /// Returns `Some(Ok(bufs))` where `bufs` contains 1 or more `ProvidedBufRef`s.
    /// The first buffer ID is in the CQE flags (bits 31..16); the total byte count
    /// is in `result`. Bundle buffers are consecutive IDs starting from `buf_id`.
    pub fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<io::Result<Vec<ProvidedBufRef>>>> {
        match self.multi.poll_next(cx) {
            Poll::Ready(Some(raw)) => {
                if raw.result < 0 {
                    return Poll::Ready(Some(Err(io::Error::from_raw_os_error(-raw.result))));
                }

                let total_len = raw.result as usize;
                let first_buf_id = (raw.flags >> 16) as u16;

                let ring = monterey_reactor::current_provided_ring();
                let buf_size = ring.buf_size();

                // Compute how many consecutive buffers this CQE consumed.
                let n_bufs = if total_len == 0 {
                    0
                } else {
                    (total_len + buf_size - 1) / buf_size
                };

                let mut bufs = Vec::with_capacity(n_bufs);
                let mut remaining = total_len;

                for i in 0..n_bufs {
                    let bid = first_buf_id.wrapping_add(i as u16);
                    let this_len = remaining.min(buf_size);
                    remaining -= this_len;
                    bufs.push(ProvidedBufRef::from_cqe(ring.clone(), this_len, bid));
                }

                Poll::Ready(Some(Ok(bufs)))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Receive a single bundle of buffers (not multishot).
///
/// Submits `RecvBundle` and returns a `Vec<ProvidedBufRef>` with one or more
/// consecutive provided buffers.
pub async fn recv_bundle_once(
    fd: FixedFd,
    buf_group: u16,
) -> io::Result<Vec<ProvidedBufRef>> {
    let slot_id = with_reactor_mut(|reactor| {
        let (ud, slot_id) = reactor.alloc_completion(monterey_reactor::OpType::Io);

        let sqe = io_uring::opcode::RecvBundle::new(
            io_uring::types::Fixed(fd.index()),
            buf_group,
        )
        .build()
        .user_data(ud);

        reactor.push_sqe(sqe);
        slot_id
    });

    let (result, flags) = YieldOnCompletion::new(slot_id).await;
    let total_len = check_io_result(result)? as usize;
    let first_buf_id = (flags >> 16) as u16;

    let ring = monterey_reactor::current_provided_ring();
    let buf_size = ring.buf_size();

    let n_bufs = if total_len == 0 {
        0
    } else {
        (total_len + buf_size - 1) / buf_size
    };

    let mut bufs = Vec::with_capacity(n_bufs);
    let mut remaining = total_len;

    for i in 0..n_bufs {
        let bid = first_buf_id.wrapping_add(i as u16);
        let this_len = remaining.min(buf_size);
        remaining -= this_len;
        bufs.push(ProvidedBufRef::from_cqe(ring.clone(), this_len, bid));
    }

    Ok(bufs)
}
