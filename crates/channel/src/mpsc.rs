//! Cross-core MPSC channel built as a fan-in over N SPSC rings.
//!
//! Each sender owns an independent [`SpscSender`] and is `Send` — move it to a
//! producer core via `spawn_on`. The receiver stays on the consuming core and
//! round-robin polls all underlying SPSC rings for fairness.
//!
//! ```ignore
//! let (senders, mut rx) = monterey::mpsc_channel::<u64>(4, 1024);
//! for (i, tx) in senders.into_iter().enumerate() {
//!     monterey::spawn_on(i, async move {
//!         tx.try_send(i as u64).unwrap();
//!     });
//! }
//! while let Some(val) = rx.recv().await {
//!     println!("got {val}");
//! }
//! ```

use std::cell::UnsafeCell;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use crate::spsc::{self, SpscReceiver, SpscSender};

// ── Shared wake state ───────────────────────────────────────────────────────

/// Shared between all senders and the receiver. When the receiver parks,
/// it stores its waker here. Any sender's `try_send` wakes it.
struct MpscWake {
    /// True when the receiver is parked (waiting for data).
    parked: AtomicBool,
    /// The receiver's waker. Only written by the receiver (single consumer),
    /// read by senders (only when parked==true).
    waker: UnsafeCell<Option<Waker>>,
}

// SAFETY: Same protocol as SPSC — parked flag guards waker access.
// Receiver sets waker then sets parked=true (Release).
// Sender loads parked (Acquire), if true takes waker and calls wake().
unsafe impl Send for MpscWake {}
unsafe impl Sync for MpscWake {}

impl MpscWake {
    fn new() -> Self {
        Self {
            parked: AtomicBool::new(false),
            waker: UnsafeCell::new(None),
        }
    }

    /// Called by senders after writing data. Wakes the receiver if parked.
    fn notify(&self) {
        if self.parked.load(Ordering::Acquire) {
            self.parked.store(false, Ordering::Relaxed);
            if let Some(waker) = unsafe { (*self.waker.get()).take() } {
                waker.wake();
            }
        }
    }

    /// Called by the receiver to park. Stores the waker and sets parked=true.
    fn park(&self, waker: &Waker) {
        unsafe { *self.waker.get() = Some(waker.clone()) };
        self.parked.store(true, Ordering::Release);
    }

    /// Called by the receiver to unpark (e.g., when data found on re-check).
    fn unpark(&self) {
        self.parked.store(false, Ordering::Relaxed);
    }
}

// ── Sender ───────────────────────────────────────────────────────────────────

/// Producer half of a cross-core MPSC channel.
///
/// `Send` — move to the producer core via `spawn_on`. Each sender wraps one
/// independent SPSC ring, so senders never contend with each other.
pub struct MpscSender<T: Send + 'static> {
    inner: SpscSender<T>,
    wake: Arc<MpscWake>,
}

// SAFETY: SpscSender is already Send.
unsafe impl<T: Send + 'static> Send for MpscSender<T> {}

impl<T: Send + 'static> MpscSender<T> {
    /// Try to enqueue a value. Wakes the receiver if it was parked.
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), spsc::TrySendError<T>> {
        let result = self.inner.try_send(value);
        if result.is_ok() {
            self.wake.notify();
        }
        result
    }

    /// Send a value, suspending if the ring is full. Wakes the receiver.
    pub fn send(&self, value: T) -> MpscSendFuture<'_, T>
    where
        T: Unpin,
    {
        MpscSendFuture {
            sender: self,
            value: Some(value),
            state: SendState::Init,
        }
    }

    /// Channel capacity (per-sender, always a power of two).
    pub fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    /// Returns true if the receiver has been dropped.
    pub fn is_closed(&self) -> bool {
        self.inner.is_closed()
    }
}

// ── MpscSendFuture ──────────────────────────────────────────────────────────

enum SendState {
    Init,
    Delegated,
}

/// Future returned by [`MpscSender::send`].
pub struct MpscSendFuture<'a, T: Send + Unpin + 'static> {
    sender: &'a MpscSender<T>,
    value: Option<T>,
    state: SendState,
}

impl<T: Send + Unpin + 'static> Future for MpscSendFuture<'_, T> {
    type Output = Result<(), T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), T>> {
        let this = self.get_mut();
        match this.state {
            SendState::Init => {
                let value = this.value.take().unwrap();
                match this.sender.inner.try_send(value) {
                    Ok(()) => {
                        this.sender.wake.notify();
                        Poll::Ready(Ok(()))
                    }
                    Err(spsc::TrySendError::Closed(v)) => Poll::Ready(Err(v)),
                    Err(spsc::TrySendError::Full(v)) => {
                        this.value = Some(v);
                        this.state = SendState::Delegated;
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }
            }
            SendState::Delegated => {
                let value = this.value.take().unwrap();
                match this.sender.inner.try_send(value) {
                    Ok(()) => {
                        this.sender.wake.notify();
                        Poll::Ready(Ok(()))
                    }
                    Err(spsc::TrySendError::Closed(v)) => Poll::Ready(Err(v)),
                    Err(spsc::TrySendError::Full(v)) => {
                        this.value = Some(v);
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    }
                }
            }
        }
    }
}

// ── Receiver ─────────────────────────────────────────────────────────────────

/// Consumer half of a cross-core MPSC channel.
///
/// `!Send` — stays on the consuming core. Internally holds one [`SpscReceiver`]
/// per sender and round-robin polls them.
pub struct MpscReceiver<T: Send + 'static> {
    receivers: Vec<SpscReceiver<T>>,
    wake: Arc<MpscWake>,
    /// Tracks which receivers have been permanently closed.
    closed: Vec<bool>,
    /// Next receiver index to poll (round-robin).
    next: usize,
}

impl<T: Send + 'static> MpscReceiver<T> {
    /// Receive the next value, suspending if all channels are empty.
    ///
    /// Returns `None` when **all** senders have been dropped and drained.
    pub fn recv(&mut self) -> MpscRecvFuture<'_, T> {
        MpscRecvFuture {
            receiver: self,
            yields: 0,
        }
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let len = self.receivers.len();
        for _ in 0..len {
            let idx = self.next % len;
            self.next = self.next.wrapping_add(1);

            if self.closed[idx] {
                continue;
            }

            match self.receivers[idx].try_recv() {
                Ok(val) => return Ok(val),
                Err(spsc::TryRecvError::Empty) => continue,
                Err(spsc::TryRecvError::Closed) => {
                    self.closed[idx] = true;
                    continue;
                }
            }
        }

        if self.closed.iter().all(|&c| c) {
            Err(TryRecvError::Closed)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    /// Number of underlying SPSC rings.
    pub fn sender_count(&self) -> usize {
        self.receivers.len()
    }

    /// Number of senders still alive.
    pub fn active_senders(&self) -> usize {
        self.closed.iter().filter(|&&c| !c).count()
    }
}

// ── MpscRecvFuture ──────────────────────────────────────────────────────────

/// Future returned by [`MpscReceiver::recv`].
pub struct MpscRecvFuture<'a, T: Send + 'static> {
    receiver: &'a mut MpscReceiver<T>,
    yields: u32,
}

const SPIN_YIELDS: u32 = 4;

impl<T: Send + 'static> Future for MpscRecvFuture<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();

        // Always unpark first (we're being polled, so we're awake).
        this.receiver.wake.unpark();

        // Try all receivers.
        match this.receiver.try_recv() {
            Ok(val) => {
                this.yields = 0;
                return Poll::Ready(Some(val));
            }
            Err(TryRecvError::Closed) => return Poll::Ready(None),
            Err(TryRecvError::Empty) => {}
        }

        // Spin phase.
        if this.yields < SPIN_YIELDS {
            this.yields += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        // Park: store waker on the shared MpscWake.
        // ANY sender's try_send() will call notify() → wake().
        this.yields = 0;
        this.receiver.wake.park(cx.waker());

        // Re-check to prevent lost wake (sender may have written between
        // our try_recv and the park).
        match this.receiver.try_recv() {
            Ok(val) => {
                this.receiver.wake.unpark();
                Poll::Ready(Some(val))
            }
            Err(TryRecvError::Closed) => {
                this.receiver.wake.unpark();
                Poll::Ready(None)
            }
            Err(TryRecvError::Empty) => Poll::Pending,
        }
    }
}

// ── Constructor ─────────────────────────────────────────────────────────────

/// Create a cross-core MPSC channel with `sender_count` independent SPSC rings.
///
/// Returns one sender per ring (move each to a producer core) and a single
/// receiver that round-robin polls all rings.
pub fn mpsc_channel<T: Send + 'static>(
    sender_count: usize,
    capacity: usize,
) -> (Vec<MpscSender<T>>, MpscReceiver<T>) {
    assert!(sender_count > 0, "mpsc_channel: sender_count must be > 0");

    let wake = Arc::new(MpscWake::new());
    let mut senders = Vec::with_capacity(sender_count);
    let mut receivers = Vec::with_capacity(sender_count);

    for _ in 0..sender_count {
        let (tx, rx) = crate::spsc::spsc_channel::<T>(capacity);
        senders.push(MpscSender {
            inner: tx,
            wake: wake.clone(),
        });
        receivers.push(rx);
    }

    let closed = vec![false; sender_count];
    let receiver = MpscReceiver {
        receivers,
        wake,
        closed,
        next: 0,
    };

    (senders, receiver)
}

// ── Error types ─────────────────────────────────────────────────────────────

/// Error returned by [`MpscReceiver::try_recv`].
#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    /// All channels are empty.
    Empty,
    /// All senders have been dropped and all channels are drained.
    Closed,
}

// ── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn noop_waker() -> Waker {
        use std::task::{RawWaker, RawWakerVTable};
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    fn poll_once<F: Future + Unpin>(f: &mut F) -> Poll<F::Output> {
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        Pin::new(f).poll(&mut cx)
    }

    #[test]
    fn basic_send_recv() {
        let (senders, mut rx) = mpsc_channel::<u64>(2, 16);
        senders[0].try_send(10).unwrap();
        senders[1].try_send(20).unwrap();

        let mut values = Vec::new();
        while let Ok(v) = rx.try_recv() {
            values.push(v);
        }
        values.sort();
        assert_eq!(values, vec![10, 20]);
    }

    #[test]
    fn recv_future_finds_data() {
        let (senders, mut rx) = mpsc_channel::<u64>(1, 16);
        senders[0].try_send(42).unwrap();

        let mut fut = rx.recv();
        match poll_once(&mut fut) {
            Poll::Ready(Some(42)) => {}
            other => panic!("expected Ready(Some(42)), got {other:?}"),
        }
    }

    #[test]
    fn recv_future_pending_then_ready() {
        let (senders, mut rx) = mpsc_channel::<u64>(1, 16);

        let mut fut = rx.recv();
        // First poll: empty → Pending
        assert!(matches!(poll_once(&mut fut), Poll::Pending));

        // Send data
        senders[0].try_send(99).unwrap();

        // Next poll: should find it (after spin yields)
        for _ in 0..10 {
            if let Poll::Ready(Some(99)) = poll_once(&mut fut) {
                return;
            }
        }
        panic!("didn't receive after 10 polls");
    }

    #[test]
    fn all_senders_dropped_returns_none() {
        let (senders, mut rx) = mpsc_channel::<u64>(2, 16);
        senders[0].try_send(1).unwrap();
        drop(senders);

        let mut fut = rx.recv();
        // Should get the value first
        match poll_once(&mut fut) {
            Poll::Ready(Some(1)) => {}
            other => panic!("expected value, got {other:?}"),
        }

        // Then None
        let mut fut = rx.recv();
        for _ in 0..20 {
            if let Poll::Ready(None) = poll_once(&mut fut) {
                return;
            }
        }
        panic!("didn't get None after all senders dropped");
    }

    #[test]
    fn round_robin_fairness() {
        let (senders, mut rx) = mpsc_channel::<u64>(3, 16);
        // Each sender sends its index
        for (i, tx) in senders.iter().enumerate() {
            tx.try_send(i as u64).unwrap();
        }

        let mut values = Vec::new();
        for _ in 0..3 {
            values.push(rx.try_recv().unwrap());
        }
        // Should see all three values (order depends on round-robin start)
        values.sort();
        assert_eq!(values, vec![0, 1, 2]);
    }

    #[test]
    fn notify_wakes_parked_receiver() {
        let wake = Arc::new(MpscWake::new());
        let waker = noop_waker();

        // Not parked → notify is no-op
        wake.notify();
        assert!(!wake.parked.load(Ordering::Relaxed));

        // Park → notify should clear parked and take waker
        wake.park(&waker);
        assert!(wake.parked.load(Ordering::Relaxed));
        wake.notify();
        assert!(!wake.parked.load(Ordering::Relaxed));
        assert!(unsafe { (*wake.waker.get()).is_none() });
    }
}
