//! Per-core MPSC lock-free return inbox for leased buffers.
//!
//! Any core can push a buffer index back to the owning core's inbox.
//! The owning core drains the inbox each event loop tick (single atomic
//! load when empty — zero overhead on the hot path).
//!
//! Bounded at a power-of-2 capacity. Multiple producers use CAS on the
//! head; the single consumer (owning core) advances the tail without
//! contention.

use std::sync::atomic::{AtomicU32, Ordering};

/// Cache line size for padding to prevent false sharing.
const CACHE_LINE: usize = 64;

/// Pad a value to fill an entire cache line.
#[repr(C)]
struct CachePadded<T> {
    value: T,
    _pad: [u8; CACHE_LINE - std::mem::size_of::<AtomicU32>()],
}

impl<T> CachePadded<T> {
    fn new(value: T) -> Self {
        Self {
            value,
            _pad: [0u8; CACHE_LINE - std::mem::size_of::<AtomicU32>()],
        }
    }
}

/// Sentinel value indicating an empty slot (u16 indices never reach this).
const EMPTY: u32 = u32::MAX;

/// MPSC lock-free bounded ring buffer for returning buffer indices.
///
/// - **Producers** (any core): `push()` uses CAS on `head` to claim a slot,
///   then stores the index.
/// - **Consumer** (owning core): `drain_batch()` reads from `tail` to `head`,
///   collecting all returned indices. Single atomic load when empty.
///
/// `Send + Sync` — the whole point is cross-core access.
pub struct ReturnInbox {
    /// Ring buffer of buffer indices. Power-of-2 length.
    slots: Box<[AtomicU32]>,
    /// Mask for wrapping indices (capacity - 1).
    mask: u32,
    /// Producer head — CAS'd by multiple cores.
    head: CachePadded<AtomicU32>,
    /// Consumer tail — only read/written by the owning core.
    tail: CachePadded<AtomicU32>,
}

// SAFETY: ReturnInbox is designed for cross-core access.
// Producers use CAS on head; consumer owns tail. Slots use atomic stores.
unsafe impl Send for ReturnInbox {}
unsafe impl Sync for ReturnInbox {}

impl ReturnInbox {
    /// Create a new return inbox with the given capacity (rounded up to power of 2).
    ///
    /// `capacity` should be >= the total number of buffers that can be leased
    /// from this core (i.e., the buffer pool capacity).
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.next_power_of_two().max(16);
        let slots: Vec<AtomicU32> = (0..capacity).map(|_| AtomicU32::new(EMPTY)).collect();
        Self {
            slots: slots.into_boxed_slice(),
            mask: (capacity - 1) as u32,
            head: CachePadded::new(AtomicU32::new(0)),
            tail: CachePadded::new(AtomicU32::new(0)),
        }
    }

    /// Push a buffer index into the inbox. Called from any core.
    ///
    /// Returns `true` if the push succeeded, `false` if the inbox is full
    /// (should never happen in practice — capacity >= buffer pool size).
    pub fn push(&self, index: u16) -> bool {
        loop {
            let head = self.head.value.load(Ordering::Relaxed);
            let tail = self.tail.value.load(Ordering::Acquire);

            // Full check: head has lapped tail by a full capacity.
            if head.wrapping_sub(tail) >= (self.mask + 1) {
                tracing::warn!(
                    index,
                    "return inbox full — buffer index dropped (should not happen)"
                );
                return false;
            }

            // CAS to claim the slot at `head`.
            if self
                .head
                .value
                .compare_exchange_weak(
                    head,
                    head.wrapping_add(1),
                    Ordering::AcqRel,
                    Ordering::Relaxed,
                )
                .is_ok()
            {
                // Write the index into the claimed slot.
                let slot_idx = (head & self.mask) as usize;
                self.slots[slot_idx].store(index as u32, Ordering::Release);
                return true;
            }
            // CAS failed — another producer raced us. Retry.
        }
    }

    /// Drain all available entries into the output buffer. Called only by the
    /// owning core (single consumer).
    ///
    /// When empty, this is a single atomic load of `head` — zero overhead.
    pub fn drain_batch(&self, out: &mut Vec<u16>) {
        let tail = self.tail.value.load(Ordering::Relaxed);
        let head = self.head.value.load(Ordering::Acquire);

        if tail == head {
            return; // Empty — fast path.
        }

        let mut current = tail;
        while current != head {
            let slot_idx = (current & self.mask) as usize;

            // Spin-wait for the producer to finish writing the slot.
            // This only happens if we race with a producer between its CAS
            // and its store — extremely rare, typically 0-1 iterations.
            let mut value = self.slots[slot_idx].load(Ordering::Acquire);
            while value == EMPTY {
                std::hint::spin_loop();
                value = self.slots[slot_idx].load(Ordering::Acquire);
            }

            out.push(value as u16);

            // Clear the slot for reuse.
            self.slots[slot_idx].store(EMPTY, Ordering::Relaxed);
            current = current.wrapping_add(1);
        }

        // Advance the tail past all consumed entries.
        self.tail.value.store(current, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn push_and_drain_single() {
        let inbox = ReturnInbox::new(16);
        let mut out = Vec::new();

        assert!(inbox.push(42));
        inbox.drain_batch(&mut out);
        assert_eq!(out, vec![42]);
    }

    #[test]
    fn drain_empty_is_noop() {
        let inbox = ReturnInbox::new(16);
        let mut out = Vec::new();
        inbox.drain_batch(&mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn push_and_drain_multiple() {
        let inbox = ReturnInbox::new(16);
        let mut out = Vec::new();

        for i in 0..8u16 {
            assert!(inbox.push(i));
        }
        inbox.drain_batch(&mut out);
        assert_eq!(out, (0..8).collect::<Vec<u16>>());
    }

    #[test]
    fn push_drain_interleaved() {
        let inbox = ReturnInbox::new(16);
        let mut out = Vec::new();

        inbox.push(1);
        inbox.push(2);
        inbox.drain_batch(&mut out);
        assert_eq!(out, vec![1, 2]);

        out.clear();
        inbox.push(3);
        inbox.drain_batch(&mut out);
        assert_eq!(out, vec![3]);
    }

    #[test]
    fn wraps_around() {
        let inbox = ReturnInbox::new(4); // capacity = 4
        let mut out = Vec::new();

        // Fill and drain twice to force wrap-around.
        for round in 0..3 {
            for i in 0..4u16 {
                assert!(inbox.push(round * 10 + i));
            }
            inbox.drain_batch(&mut out);
            assert_eq!(out.len(), 4);
            out.clear();
        }
    }

    #[test]
    fn concurrent_push_single_drain() {
        use std::sync::Arc;

        let inbox = Arc::new(ReturnInbox::new(1024));
        let num_producers = 4;
        let items_per_producer = 100;

        let handles: Vec<_> = (0..num_producers)
            .map(|p| {
                let inbox = inbox.clone();
                std::thread::spawn(move || {
                    for i in 0..items_per_producer {
                        let idx = (p * items_per_producer + i) as u16;
                        assert!(inbox.push(idx));
                    }
                })
            })
            .collect();

        for h in handles {
            h.join().unwrap();
        }

        let mut out = Vec::new();
        inbox.drain_batch(&mut out);
        out.sort();
        let expected: Vec<u16> = (0..(num_producers * items_per_producer) as u16).collect();
        assert_eq!(out, expected);
    }
}
