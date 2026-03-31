//! Cross-core MPSC channel built as a fan-in over N SPSC rings.
//!
//! Each sender owns an independent [`SpscSender`] and is `Send` — move it to a
//! producer core via `spawn_on`. The receiver stays on the consuming core and
//! round-robin polls all underlying SPSC rings for fairness.
//!
//! ```ignore
//! let (senders, mut rx) = monterey::mpsc_channel::<u64>(4, 1024);
//! for (i, mut tx) in senders.into_iter().enumerate() {
//!     monterey::spawn_on(i, async move {
//!         tx.try_send(i as u64).unwrap();
//!     });
//! }
//! while let Some(val) = rx.recv().await {
//!     println!("got {val}");
//! }
//! ```

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::spsc::{self, SpscReceiver, SpscSender};

// ── Sender ───────────────────────────────────────────────────────────────────

/// Producer half of a cross-core MPSC channel.
///
/// `Send` — move to the producer core via `spawn_on`. Each sender wraps one
/// independent SPSC ring, so senders never contend with each other.
pub struct MpscSender<T: Send + 'static> {
    inner: SpscSender<T>,
}

// SAFETY: SpscSender is already Send. We re-state it here because the compiler
// cannot see through the wrapper automatically (SpscSender has an explicit
// `unsafe impl Send`).
unsafe impl<T: Send + 'static> Send for MpscSender<T> {}

impl<T: Send + 'static> MpscSender<T> {
    /// Try to enqueue a value. Returns the value back if the underlying ring is
    /// full or the receiver has been dropped.
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), spsc::TrySendError<T>> {
        self.inner.try_send(value)
    }

    /// Send a value, suspending if the ring is full.
    ///
    /// Returns `Err(value)` only if the receiver has been dropped.
    pub fn send(&self, value: T) -> spsc::SendFuture<'_, T>
    where
        T: Unpin,
    {
        self.inner.send(value)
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

// ── Receiver ─────────────────────────────────────────────────────────────────

/// Consumer half of a cross-core MPSC channel.
///
/// `!Send` — stays on the consuming core. Internally holds one [`SpscReceiver`]
/// per sender and round-robin polls them.
pub struct MpscReceiver<T: Send + 'static> {
    receivers: Vec<SpscReceiver<T>>,
    /// Tracks which receivers have been permanently closed (sender dropped +
    /// ring drained). Once all are closed, `recv()` returns `None`.
    closed: Vec<bool>,
    /// Next receiver index to poll (round-robin).
    next: usize,
}

impl<T: Send + 'static> MpscReceiver<T> {
    /// Receive the next value, suspending if all channels are empty.
    ///
    /// Returns `None` when **all** senders have been dropped and their rings
    /// are fully drained.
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

    /// Number of underlying SPSC rings (equal to the sender count at creation).
    pub fn sender_count(&self) -> usize {
        self.receivers.len()
    }

    /// Number of senders still alive (not yet dropped).
    pub fn active_senders(&self) -> usize {
        self.closed.iter().filter(|&&c| !c).count()
    }
}

// ── RecvFuture ───────────────────────────────────────────────────────────────

/// Future returned by [`MpscReceiver::recv`].
pub struct MpscRecvFuture<'a, T: Send + 'static> {
    receiver: &'a mut MpscReceiver<T>,
    /// Number of consecutive polls that found no data. After [`SPIN_YIELDS`]
    /// attempts we keep re-scheduling but at the executor's natural rate rather
    /// than with an immediate wake.
    yields: u32,
}

/// Number of yield-and-repoll attempts before falling back to waker-based wake.
/// Matches the SPSC spin count so latency characteristics are similar under
/// light load.
const SPIN_YIELDS: u32 = 4;

impl<T: Send + 'static> Future for MpscRecvFuture<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();

        // Try all receivers via round-robin. If we find data, unpark any
        // receivers that were parked from a previous poll cycle.
        match this.receiver.try_recv() {
            Ok(val) => {
                this.yields = 0;
                // Unpark all receivers (we may have parked them last poll).
                for i in 0..this.receiver.receivers.len() {
                    if !this.receiver.closed[i] {
                        this.receiver.receivers[i].unpark();
                    }
                }
                return Poll::Ready(Some(val));
            }
            Err(TryRecvError::Closed) => return Poll::Ready(None),
            Err(TryRecvError::Empty) => {}
        }

        // Spin phase: immediate re-schedule for low latency.
        if this.yields < SPIN_YIELDS {
            this.yields += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        // After spinning, park on ALL live SPSC receivers so ANY sender's
        // wake() triggers our eventfd. Without this, the sender sees parked=false
        // and never signals the eventfd — the receiver core sleeps forever.
        this.yields = 0;
        let len = this.receiver.receivers.len();
        for i in 0..len {
            if this.receiver.closed[i] {
                continue;
            }
            // Park returns Some(value) if data arrived between try_recv and park.
            if let Some(value) = this.receiver.receivers[i].park(cx.waker()) {
                // Unpark all receivers we already parked.
                for j in 0..i {
                    if !this.receiver.closed[j] {
                        this.receiver.receivers[j].unpark();
                    }
                }
                return Poll::Ready(Some(value));
            }
        }

        // All receivers parked. Any sender's try_send() will now see parked=true
        // and call waker.wake() → eventfd → event loop → re-poll this future.
        Poll::Pending
    }
}

// ── Constructor ──────────────────────────────────────────────────────────────

/// Create a cross-core MPSC channel with `sender_count` senders.
///
/// Returns a `Vec` of senders (one per producing core, each is `Send`) and a
/// single receiver (`!Send`, stays on the consuming core).
///
/// Internally creates `sender_count` independent SPSC rings, each with the
/// given `capacity` (rounded up to a power of two). The receiver round-robin
/// polls all of them for fairness.
///
/// # Panics
///
/// Panics if `sender_count == 0` or `capacity == 0`.
pub fn mpsc_channel<T: Send + 'static>(
    sender_count: usize,
    capacity: usize,
) -> (Vec<MpscSender<T>>, MpscReceiver<T>) {
    assert!(sender_count > 0, "mpsc_channel sender_count must be > 0");
    assert!(capacity > 0, "mpsc_channel capacity must be > 0");

    let mut senders = Vec::with_capacity(sender_count);
    let mut receivers = Vec::with_capacity(sender_count);

    for _ in 0..sender_count {
        let (tx, rx) = spsc::spsc_channel(capacity);
        senders.push(MpscSender { inner: tx });
        receivers.push(rx);
    }

    let closed = vec![false; sender_count];
    let receiver = MpscReceiver {
        receivers,
        closed,
        next: 0,
    };

    (senders, receiver)
}

// ── Error types ──────────────────────────────────────────────────────────────

/// Error returned by [`MpscReceiver::try_recv`].
#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    /// No data available on any sender's ring.
    Empty,
    /// All senders have been dropped and all rings are drained.
    Closed,
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{RawWaker, RawWakerVTable, Waker};

    fn noop_waker() -> Waker {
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
        let (mut senders, mut rx) = mpsc_channel::<u64>(3, 4);
        senders[0].try_send(10).unwrap();
        senders[1].try_send(20).unwrap();
        senders[2].try_send(30).unwrap();

        let mut values = vec![];
        for _ in 0..3 {
            values.push(rx.try_recv().unwrap());
        }
        values.sort();
        assert_eq!(values, vec![10, 20, 30]);
    }

    #[test]
    fn round_robin_fairness() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(2, 4);
        // Fill both rings with known values.
        senders[0].try_send(100).unwrap();
        senders[0].try_send(101).unwrap();
        senders[1].try_send(200).unwrap();
        senders[1].try_send(201).unwrap();

        // The receiver round-robins, so we should alternate between rings.
        let a = rx.try_recv().unwrap();
        let b = rx.try_recv().unwrap();
        // First poll starts at index 0, second at index 1.
        assert_eq!(a, 100);
        assert_eq!(b, 200);
        // Next two continue round-robin.
        let c = rx.try_recv().unwrap();
        let d = rx.try_recv().unwrap();
        assert_eq!(c, 101);
        assert_eq!(d, 201);
    }

    #[test]
    fn empty_returns_empty() {
        let (_senders, mut rx) = mpsc_channel::<u64>(2, 4);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn all_senders_dropped_returns_closed() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(2, 4);
        senders[0].try_send(1).unwrap();
        drop(senders);
        // Drain remaining value.
        assert_eq!(rx.try_recv().unwrap(), 1);
        // Now all closed.
        assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn partial_close() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(3, 4);
        senders[0].try_send(10).unwrap();
        // Drop sender 0 — but senders 1 and 2 are still alive.
        let tx1 = senders.remove(0);
        drop(tx1);

        // Can still receive the value from the now-closed ring.
        let val = rx.try_recv().unwrap();
        assert_eq!(val, 10);

        // Channel is not fully closed — two senders remain.
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn recv_future_with_data() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(2, 4);
        senders[0].try_send(42).unwrap();

        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(Some(42)));
    }

    #[test]
    fn recv_future_pends_when_empty() {
        let (_senders, mut rx) = mpsc_channel::<u64>(2, 4);
        let mut fut = rx.recv();
        // Should return Pending (no data yet).
        assert_eq!(poll_once(&mut fut), Poll::Pending);
    }

    #[test]
    fn recv_future_returns_none_when_all_closed() {
        let (senders, mut rx) = mpsc_channel::<u64>(2, 4);
        drop(senders);

        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(None));
    }

    #[test]
    fn recv_future_drains_then_closes() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(1, 4);
        senders[0].try_send(99).unwrap();
        drop(senders);

        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(Some(99)));
        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Ready(None));
    }

    #[test]
    fn sender_capacity() {
        let (senders, _rx) = mpsc_channel::<u64>(3, 5);
        // Capacity is rounded up to next power of two.
        assert_eq!(senders[0].capacity(), 8);
        assert_eq!(senders[1].capacity(), 8);
        assert_eq!(senders[2].capacity(), 8);
    }

    #[test]
    fn sender_is_closed_after_receiver_drop() {
        let (senders, rx) = mpsc_channel::<u64>(2, 4);
        assert!(!senders[0].is_closed());
        drop(rx);
        assert!(senders[0].is_closed());
        assert!(senders[1].is_closed());
    }

    #[test]
    fn active_senders_count() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(3, 4);
        assert_eq!(rx.active_senders(), 3);

        // Drop one sender and drain its ring to mark it closed.
        let tx0 = senders.remove(0);
        drop(tx0);
        // Need to attempt a recv to discover the close.
        let _ = rx.try_recv();
        assert_eq!(rx.active_senders(), 2);
    }

    #[test]
    #[should_panic(expected = "sender_count must be > 0")]
    fn zero_senders_panics() {
        let _ = mpsc_channel::<u64>(0, 4);
    }

    #[test]
    #[should_panic(expected = "capacity must be > 0")]
    fn zero_capacity_panics() {
        let _ = mpsc_channel::<u64>(2, 0);
    }

    #[test]
    fn non_copy_types() {
        let (mut senders, mut rx) = mpsc_channel::<Box<String>>(2, 4);
        senders[0].try_send(Box::new("hello".into())).unwrap();
        senders[1].try_send(Box::new("world".into())).unwrap();

        let mut values: Vec<String> = vec![];
        for _ in 0..2 {
            values.push(*rx.try_recv().unwrap());
        }
        values.sort();
        assert_eq!(values, vec!["hello", "world"]);
    }

    #[test]
    fn high_throughput() {
        let (mut senders, mut rx) = mpsc_channel::<u64>(4, 128);
        let per_sender = 100;
        for (i, tx) in senders.iter_mut().enumerate() {
            let base = (i as u64) * per_sender;
            for j in 0..per_sender {
                tx.try_send(base + j).unwrap();
            }
        }

        let mut count = 0u64;
        loop {
            match rx.try_recv() {
                Ok(_) => count += 1,
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Closed) => break,
            }
        }
        assert_eq!(count, 4 * per_sender);
    }
}
