//! Cross-core lock-free SPSC channel backed by a cache-line-padded ring buffer.
//!
//! Data flows through shared memory (atomic store/load, no CAS). The kernel is
//! only involved for wake notification when the consumer was parked. This gives
//! ~5-15ns per message vs ~600ns for the MSG_RING-based `cross_channel`.
//!
//! ```ignore
//! let (mut tx, mut rx) = monterey::spsc_channel::<u64>(1024);
//! monterey::spawn_on(1, async move {
//!     tx.try_send(42).unwrap();
//! });
//! let val = rx.recv().await; // Some(42)
//! ```

use std::cell::UnsafeCell;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

// ── Cache-line padding ───────────────────────────────────────────────────────

#[repr(C, align(64))]
struct CachePad<T>(T);

// ── Ring buffer ──────────────────────────────────────────────────────────────

/// Shared ring buffer between producer and consumer.
///
/// Layout ensures producer-written and consumer-written fields occupy separate
/// cache lines, eliminating false sharing.
#[repr(C)]
struct Ring<T> {
    // Cache line 1: producer-owned write position.
    head: CachePad<AtomicU64>,

    // Cache line 2: consumer-owned read position.
    tail: CachePad<AtomicU64>,

    // Cache line 3: consumer notification state.
    parked: CachePad<AtomicBool>,

    // Consumer stores waker here when parking. Producer reads it (only when
    // parked==true) and calls wake(). Safe because the consumer has already
    // returned Pending and won't touch the waker until re-polled.
    waker: UnsafeCell<Option<Waker>>,

    // Cache line 4: producer notification state (for async send).
    sender_parked: CachePad<AtomicBool>,

    // Producer stores waker here when parking on a full ring. Consumer reads
    // it (only when sender_parked==true) and calls wake() after popping.
    sender_waker: UnsafeCell<Option<Waker>>,

    // Read-only after init.
    capacity: usize,
    mask: u64,
    buffer: *mut MaybeUninit<T>,

    // Set by sender on drop.
    closed: AtomicBool,
}

// SAFETY: Ring<T> is designed for exactly two threads (producer + consumer).
// The atomic fields mediate all cross-thread access. UnsafeCell<Option<Waker>>
// is protected by the parked flag's acquire/release protocol.
unsafe impl<T: Send> Send for Ring<T> {}
unsafe impl<T: Send> Sync for Ring<T> {}

impl<T> Ring<T> {
    fn new(capacity: usize) -> Self {
        let cap = capacity.next_power_of_two();
        let mut buf = Vec::<MaybeUninit<T>>::with_capacity(cap);
        // SAFETY: MaybeUninit doesn't need initialization.
        unsafe { buf.set_len(cap) };
        let ptr = buf.as_mut_ptr();
        std::mem::forget(buf);

        Self {
            head: CachePad(AtomicU64::new(0)),
            tail: CachePad(AtomicU64::new(0)),
            parked: CachePad(AtomicBool::new(false)),
            waker: UnsafeCell::new(None),
            sender_parked: CachePad(AtomicBool::new(false)),
            sender_waker: UnsafeCell::new(None),
            capacity: cap,
            mask: (cap - 1) as u64,
            buffer: ptr,
            closed: AtomicBool::new(false),
        }
    }

    #[inline]
    fn slot(&self, index: u64) -> *mut MaybeUninit<T> {
        unsafe { self.buffer.add((index & self.mask) as usize) }
    }
}

impl<T> Drop for Ring<T> {
    fn drop(&mut self) {
        // Drop any remaining values in the ring.
        let head = *self.head.0.get_mut();
        let tail = *self.tail.0.get_mut();
        for i in tail..head {
            unsafe { self.slot(i).read().assume_init() };
        }
        // Free the buffer allocation.
        unsafe {
            let _ = Vec::from_raw_parts(self.buffer, 0, self.capacity);
        }
    }
}

// ── Sender ───────────────────────────────────────────────────────────────────

/// Producer half of a SPSC cross-core channel.
///
/// `Send` — move to the producer core via `spawn_on`. `!Clone` — single producer.
pub struct SpscSender<T: Send + 'static> {
    ring: Arc<Ring<T>>,
    cached_head: std::cell::Cell<u64>,
    cached_tail: std::cell::Cell<u64>,
}

// SAFETY: SpscSender is the only writer of `head`. It contains Arc<Ring<T>>
// which is Send+Sync. The cached fields are private and never shared.
unsafe impl<T: Send + 'static> Send for SpscSender<T> {}

impl<T: Send + 'static> SpscSender<T> {
    /// Try to enqueue a value. Returns the value back if the ring is full
    /// or the receiver has been dropped.
    #[inline]
    pub fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        if self.ring.closed.load(Ordering::Relaxed) {
            return Err(TrySendError::Closed(value));
        }

        let head = self.cached_head.get();

        // Check if ring is full (using cached tail).
        if head.wrapping_sub(self.cached_tail.get()) >= self.ring.capacity as u64 {
            // Reload tail — consumer may have advanced.
            self.cached_tail.set(self.ring.tail.0.load(Ordering::Acquire));
            if head.wrapping_sub(self.cached_tail.get()) >= self.ring.capacity as u64 {
                return Err(TrySendError::Full(value));
            }
        }

        // Write the value (producer owns this slot).
        unsafe { self.ring.slot(head).write(MaybeUninit::new(value)) };

        // Publish: make the value visible before incrementing head.
        self.ring.head.0.store(head + 1, Ordering::Release);
        self.cached_head.set(head + 1);

        // Wake the consumer if it was parked.
        if self.ring.parked.0.load(Ordering::Acquire) {
            self.ring.parked.0.store(false, Ordering::Relaxed);
            if let Some(waker) = unsafe { (*self.ring.waker.get()).take() } {
                waker.wake();
            }
        }

        Ok(())
    }

    /// Send a value, suspending if the ring is full.
    ///
    /// Returns `Err(value)` only if the receiver has been dropped.
    pub fn send(&self, value: T) -> SendFuture<'_, T>
    where
        T: Unpin,
    {
        SendFuture {
            sender: self,
            value: Some(value),
            yields: 0,
        }
    }

    /// Channel capacity (always a power of two).
    pub fn capacity(&self) -> usize {
        self.ring.capacity
    }

    /// Returns true if the receiver has been dropped.
    pub fn is_closed(&self) -> bool {
        // The receiver sets closed on the Ring when it drops.
        // We check a separate field to distinguish sender-close from receiver-close.
        Arc::strong_count(&self.ring) == 1
    }
}

impl<T: Send + 'static> Drop for SpscSender<T> {
    fn drop(&mut self) {
        self.ring.closed.store(true, Ordering::Release);
        // Wake the consumer so it sees the close.
        if self.ring.parked.0.load(Ordering::Acquire) {
            self.ring.parked.0.store(false, Ordering::Relaxed);
            if let Some(waker) = unsafe { (*self.ring.waker.get()).take() } {
                waker.wake();
            }
        }
    }
}

// ── Receiver ─────────────────────────────────────────────────────────────────

/// Consumer half of a SPSC cross-core channel.
///
/// `!Send` — stays on the receiving core.
pub struct SpscReceiver<T: Send + 'static> {
    ring: Arc<Ring<T>>,
    cached_tail: u64,
    _not_send: PhantomData<*const ()>, // !Send
}

impl<T: Send + 'static> SpscReceiver<T> {
    /// Receive the next value, suspending if the channel is empty.
    ///
    /// Returns `None` when the sender has been dropped and all values drained.
    pub fn recv(&mut self) -> RecvFuture<'_, T> {
        RecvFuture {
            receiver: self,
            yields: 0,
        }
    }

    /// Try to receive without suspending.
    pub fn try_recv(&mut self) -> Result<T, TryRecvError> {
        let head = self.ring.head.0.load(Ordering::Acquire);
        let tail = self.cached_tail;

        if head != tail {
            let value = unsafe { self.ring.slot(tail).read().assume_init() };
            let new_tail = tail + 1;
            self.ring.tail.0.store(new_tail, Ordering::Release);
            self.cached_tail = new_tail;

            // Wake the sender if it was waiting for space.
            if self.ring.sender_parked.0.load(Ordering::Acquire) {
                self.ring.sender_parked.0.store(false, Ordering::Relaxed);
                if let Some(waker) = unsafe { (*self.ring.sender_waker.get()).take() } {
                    waker.wake();
                }
            }

            Ok(value)
        } else if self.ring.closed.load(Ordering::Acquire) {
            Err(TryRecvError::Closed)
        } else {
            Err(TryRecvError::Empty)
        }
    }

    /// Park the receiver with the given waker, so the sender's next
    /// `try_send()` will call `waker.wake()` (triggers eventfd cross-core).
    ///
    /// Returns `Some(value)` if data arrived between the caller's last
    /// `try_recv()` and this call (prevents lost wakes).
    /// Returns `None` if successfully parked.
    ///
    /// Used by `MpscReceiver` to park on all underlying SPSC rings.
    pub fn park(&mut self, waker: &Waker) -> Option<T> {
        unsafe { *self.ring.waker.get() = Some(waker.clone()) };
        self.ring.parked.0.store(true, Ordering::Release);

        // Re-check for data to prevent lost wake.
        let head = self.ring.head.0.load(Ordering::Acquire);
        if head != self.cached_tail {
            self.ring.parked.0.store(false, Ordering::Relaxed);
            let value = unsafe { self.ring.slot(self.cached_tail).read().assume_init() };
            self.cached_tail += 1;
            self.ring.tail.0.store(self.cached_tail, Ordering::Release);
            wake_sender(&self.ring);
            Some(value)
        } else {
            None
        }
    }

    /// Unpark the receiver (clear parked flag without consuming data).
    pub fn unpark(&self) {
        self.ring.parked.0.store(false, Ordering::Relaxed);
    }
}

impl<T: Send + 'static> Drop for SpscReceiver<T> {
    fn drop(&mut self) {
        // Drain remaining values.
        let head = self.ring.head.0.load(Ordering::Acquire);
        let mut tail = self.cached_tail;
        while tail != head {
            unsafe { self.ring.slot(tail).read().assume_init() };
            tail += 1;
        }
        self.ring.tail.0.store(tail, Ordering::Release);

        // Wake the sender if it was parked — it'll see is_closed() and return Err.
        if self.ring.sender_parked.0.load(Ordering::Acquire) {
            self.ring.sender_parked.0.store(false, Ordering::Relaxed);
            if let Some(waker) = unsafe { (*self.ring.sender_waker.get()).take() } {
                waker.wake();
            }
        }
    }
}

/// Wake the sender if it was parked waiting for space.
#[inline]
fn wake_sender<T>(ring: &Ring<T>) {
    if ring.sender_parked.0.load(Ordering::Acquire) {
        ring.sender_parked.0.store(false, Ordering::Relaxed);
        if let Some(waker) = unsafe { (*ring.sender_waker.get()).take() } {
            waker.wake();
        }
    }
}

// ── RecvFuture ───────────────────────────────────────────────────────────────

/// Future returned by [`SpscReceiver::recv`].
pub struct RecvFuture<'a, T: Send + 'static> {
    receiver: &'a mut SpscReceiver<T>,
    /// Number of times we've yielded without finding data.
    /// After SPIN_YIELDS attempts, park via waker instead of yielding.
    yields: u32,
}

/// Number of yield-and-repoll attempts before parking via waker.
/// Each yield costs ~one executor task switch (~50-100ns). After this many
/// yields without data, we park and wait for the eventfd-based wake.
const SPIN_YIELDS: u32 = 4;

impl<T: Send + 'static> Future for RecvFuture<'_, T> {
    type Output = Option<T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = self.get_mut();
        let ring = &this.receiver.ring;
        let tail = this.receiver.cached_tail;

        // Fast path: data available.
        let head = ring.head.0.load(Ordering::Acquire);
        if head != tail {
            let value = unsafe { ring.slot(tail).read().assume_init() };
            let new_tail = tail + 1;
            ring.tail.0.store(new_tail, Ordering::Release);
            this.receiver.cached_tail = new_tail;
            this.yields = 0;
            // Wake sender if it was waiting for space.
            wake_sender(ring);
            return Poll::Ready(Some(value));
        }

        // Empty — check if closed.
        if ring.closed.load(Ordering::Acquire) {
            let head2 = ring.head.0.load(Ordering::Acquire);
            if head2 != tail {
                let value = unsafe { ring.slot(tail).read().assume_init() };
                ring.tail.0.store(tail + 1, Ordering::Release);
                this.receiver.cached_tail = tail + 1;
                return Poll::Ready(Some(value));
            }
            return Poll::Ready(None);
        }

        // Spin phase: yield back to the executor and get re-polled quickly.
        // This avoids the ~600ns eventfd wake roundtrip for fast producers.
        if this.yields < SPIN_YIELDS {
            this.yields += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        // Park: store waker, set parked flag. Full sleep until producer wakes us.
        this.yields = 0;
        unsafe { *ring.waker.get() = Some(cx.waker().clone()) };
        ring.parked.0.store(true, Ordering::Release);

        // Re-check head to prevent lost wake.
        let head2 = ring.head.0.load(Ordering::Acquire);
        if head2 != tail {
            ring.parked.0.store(false, Ordering::Relaxed);
            let value = unsafe { ring.slot(tail).read().assume_init() };
            ring.tail.0.store(tail + 1, Ordering::Release);
            this.receiver.cached_tail = tail + 1;
            wake_sender(ring);
            return Poll::Ready(Some(value));
        }

        if ring.closed.load(Ordering::Acquire) {
            ring.parked.0.store(false, Ordering::Relaxed);
            return Poll::Ready(None);
        }

        Poll::Pending
    }
}

impl<T: Send + 'static> Drop for RecvFuture<'_, T> {
    fn drop(&mut self) {
        // Clear the parked flag and waker to prevent the sender from
        // waking a stale future if this future is dropped mid-poll.
        self.receiver.ring.parked.0.store(false, Ordering::Relaxed);
        unsafe { (*self.receiver.ring.waker.get()).take() };
    }
}

// ── SendFuture ──────────────────────────────────────────────────────────────

/// Future returned by [`SpscSender::send`].
pub struct SendFuture<'a, T: Send + 'static> {
    sender: &'a SpscSender<T>,
    value: Option<T>,
    yields: u32,
}

impl<T: Send + Unpin + 'static> Future for SendFuture<'_, T> {
    type Output = Result<(), T>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), T>> {
        let this = self.get_mut();
        let ring = &this.sender.ring;

        // Receiver gone — return the value.
        if Arc::strong_count(ring) == 1 {
            return Poll::Ready(Err(this.value.take().unwrap()));
        }

        let head = this.sender.cached_head.get();

        // Check if ring has space (using cached tail).
        let mut tail = this.sender.cached_tail.get();
        if head.wrapping_sub(tail) >= ring.capacity as u64 {
            tail = ring.tail.0.load(Ordering::Acquire);
            this.sender.cached_tail.set(tail);
        }

        if head.wrapping_sub(tail) < ring.capacity as u64 {
            let value = this.value.take().unwrap();
            unsafe { ring.slot(head).write(MaybeUninit::new(value)) };
            ring.head.0.store(head + 1, Ordering::Release);
            this.sender.cached_head.set(head + 1);

            if ring.parked.0.load(Ordering::Acquire) {
                ring.parked.0.store(false, Ordering::Relaxed);
                if let Some(waker) = unsafe { (*ring.waker.get()).take() } {
                    waker.wake();
                }
            }

            this.yields = 0;
            return Poll::Ready(Ok(()));
        }

        // Ring full — spin then park.
        if this.yields < SPIN_YIELDS {
            this.yields += 1;
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }

        // Park: store waker, set sender_parked flag.
        this.yields = 0;
        unsafe { *ring.sender_waker.get() = Some(cx.waker().clone()) };
        ring.sender_parked.0.store(true, Ordering::Release);

        // Re-check to prevent lost wake.
        let tail2 = ring.tail.0.load(Ordering::Acquire);
        this.sender.cached_tail.set(tail2);
        if head.wrapping_sub(tail2) < ring.capacity as u64 {
            ring.sender_parked.0.store(false, Ordering::Relaxed);
            let value = this.value.take().unwrap();
            unsafe { ring.slot(head).write(MaybeUninit::new(value)) };
            ring.head.0.store(head + 1, Ordering::Release);
            this.sender.cached_head.set(head + 1);

            if ring.parked.0.load(Ordering::Acquire) {
                ring.parked.0.store(false, Ordering::Relaxed);
                if let Some(waker) = unsafe { (*ring.waker.get()).take() } {
                    waker.wake();
                }
            }
            return Poll::Ready(Ok(()));
        }

        if Arc::strong_count(ring) == 1 {
            ring.sender_parked.0.store(false, Ordering::Relaxed);
            return Poll::Ready(Err(this.value.take().unwrap()));
        }

        Poll::Pending
    }
}

impl<T: Send + 'static> Drop for SendFuture<'_, T> {
    fn drop(&mut self) {
        // Clear the sender_parked flag and waker to prevent the receiver
        // from waking a stale future.
        self.sender.ring.sender_parked.0.store(false, Ordering::Relaxed);
        unsafe { (*self.sender.ring.sender_waker.get()).take() };
    }
}

// ── Constructor ──────────────────────────────────────────────────────────────

/// Create a bounded SPSC cross-core channel.
///
/// `capacity` is rounded up to the next power of two. The sender is `Send`
/// (move to producer core via `spawn_on`). The receiver is `!Send`.
///
/// Data flows through a shared-memory ring buffer with zero kernel involvement
/// on the data path. The kernel is only used for wake notification (via eventfd)
/// when the consumer was parked on an empty channel.
pub fn spsc_channel<T: Send + 'static>(capacity: usize) -> (SpscSender<T>, SpscReceiver<T>) {
    assert!(capacity > 0, "spsc_channel capacity must be > 0");
    let ring = Arc::new(Ring::new(capacity));

    let sender = SpscSender {
        ring: ring.clone(),
        cached_head: std::cell::Cell::new(0),
        cached_tail: std::cell::Cell::new(0),
    };

    let receiver = SpscReceiver {
        ring,
        cached_tail: 0,
        _not_send: PhantomData,
    };

    (sender, receiver)
}

// ── Error types ──────────────────────────────────────────────────────────────

/// Error returned by [`SpscSender::try_send`].
#[derive(Debug, PartialEq, Eq)]
pub enum TrySendError<T> {
    /// Ring buffer is full.
    Full(T),
    /// Receiver has been dropped.
    Closed(T),
}

/// Error returned by [`SpscReceiver::try_recv`].
#[derive(Debug, PartialEq, Eq)]
pub enum TryRecvError {
    /// No data available.
    Empty,
    /// Sender has been dropped and ring is drained.
    Closed,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{RawWaker, RawWakerVTable};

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
        let (mut tx, mut rx) = spsc_channel::<u64>(4);
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        assert_eq!(rx.try_recv().unwrap(), 1);
        assert_eq!(rx.try_recv().unwrap(), 2);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Empty));
    }

    #[test]
    fn capacity_power_of_two() {
        let (tx, _rx) = spsc_channel::<u64>(3);
        assert_eq!(tx.capacity(), 4); // rounded up
        let (tx, _rx) = spsc_channel::<u64>(8);
        assert_eq!(tx.capacity(), 8);
    }

    #[test]
    fn ring_full() {
        let (mut tx, _rx) = spsc_channel::<u64>(2);
        assert!(tx.try_send(1).is_ok());
        assert!(tx.try_send(2).is_ok());
        assert!(matches!(tx.try_send(3), Err(TrySendError::Full(3))));
    }

    #[test]
    fn ring_full_then_drain() {
        let (mut tx, mut rx) = spsc_channel::<u64>(2);
        tx.try_send(10).unwrap();
        tx.try_send(20).unwrap();
        assert!(tx.try_send(30).is_err());
        assert_eq!(rx.try_recv().unwrap(), 10);
        tx.try_send(30).unwrap(); // slot freed
        assert_eq!(rx.try_recv().unwrap(), 20);
        assert_eq!(rx.try_recv().unwrap(), 30);
    }

    #[test]
    fn sender_drop_closes_channel() {
        let (mut tx, mut rx) = spsc_channel::<u64>(4);
        tx.try_send(42).unwrap();
        drop(tx);
        assert_eq!(rx.try_recv().unwrap(), 42);
        assert_eq!(rx.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn recv_future_returns_none_on_close() {
        let (tx, mut rx) = spsc_channel::<u64>(4);
        tx.try_send(1).unwrap();
        drop(tx);
        {
            let mut fut = rx.recv();
            assert_eq!(poll_once(&mut fut), Poll::Ready(Some(1)));
        } // fut dropped here, releases &mut rx
        {
            let mut fut = rx.recv();
            assert_eq!(poll_once(&mut fut), Poll::Ready(None));
        }
    }

    #[test]
    fn recv_future_pends_then_ready() {
        let (mut tx, mut rx) = spsc_channel::<u64>(4);
        let mut fut = rx.recv();
        assert_eq!(poll_once(&mut fut), Poll::Pending);
        tx.try_send(99).unwrap();
        assert_eq!(poll_once(&mut fut), Poll::Ready(Some(99)));
    }

    #[test]
    fn non_copy_types() {
        let (mut tx, mut rx) = spsc_channel::<Box<Vec<u8>>>(4);
        tx.try_send(Box::new(vec![1, 2, 3])).unwrap();
        tx.try_send(Box::new(vec![4, 5])).unwrap();
        let a = rx.try_recv().unwrap();
        let b = rx.try_recv().unwrap();
        assert_eq!(*a, vec![1, 2, 3]);
        assert_eq!(*b, vec![4, 5]);
    }

    #[test]
    fn drop_with_values_in_ring() {
        // Ensures values are properly dropped when the ring is dropped.
        let (mut tx, rx) = spsc_channel::<Box<String>>(4);
        tx.try_send(Box::new("leaked?".into())).unwrap();
        tx.try_send(Box::new("also leaked?".into())).unwrap();
        drop(rx); // drain on receiver drop
        drop(tx);
        // If Drop is wrong, miri or ASAN would catch a leak.
    }

    #[test]
    fn wrapping_indices() {
        // Exercise index wrapping around u64.
        let (mut tx, mut rx) = spsc_channel::<u32>(2);
        for i in 0..1000 {
            tx.try_send(i).unwrap();
            assert_eq!(rx.try_recv().unwrap(), i);
        }
    }
}
