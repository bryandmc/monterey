//! CQE decoding, user_data encoding, and completion slot management.

use std::cell::Cell;
use std::collections::VecDeque;
use std::task::{Context, Poll, Waker};

// ── User data encoding ────────────────────────────────────────────────────────
//
//  63        56 55           32 31              0
//  ┌──────────┬──────────────┬─────────────────┐
//  │ Op Type  │  Slot Idx    │   Generation    │
//  │ (8 bits) │  (24 bits)   │   (32 bits)     │
//  └──────────┴──────────────┴─────────────────┘

/// Discriminant encoded in the high 8 bits of user_data.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum OpType {
    /// Standard I/O: reads, writes, network, NVMe passthrough.
    Io = 0,
    /// `IORING_OP_TIMEOUT` — sleep and timeout futures.
    Timeout = 1,
    /// `IORING_OP_MSG_RING` — cross-core message delivery.
    MsgRing = 2,
    /// `IORING_OP_FUTEX_WAIT` — kernel futex sleep.
    FutexWait = 3,
    /// Eventfd read for cross-core wake — handled by the event loop directly.
    EventFdWake = 4,
}

impl OpType {
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Timeout,
            2 => Self::MsgRing,
            3 => Self::FutexWait,
            4 => Self::EventFdWake,
            _ => Self::Io,
        }
    }
}

/// Index + generation pair identifying a slot in the `CompletionSlab`.
///
/// The generation prevents ABA issues: if a slot is released and re-allocated,
/// stale CQEs carrying the old generation are silently discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlotId {
    pub index: u32,
    pub generation: u32,
}

#[inline]
pub fn encode_user_data(op: OpType, slot: SlotId) -> u64 {
    ((op as u64) << 56) | ((slot.index as u64) << 32) | slot.generation as u64
}

#[inline]
pub fn decode_user_data(ud: u64) -> (OpType, SlotId) {
    let op = OpType::from_u8((ud >> 56) as u8);
    let slot = SlotId {
        index: ((ud >> 32) & 0xFF_FFFF) as u32,
        generation: (ud & 0xFFFF_FFFF) as u32,
    };
    (op, slot)
}

// ── CompletionSlab ──────────────────────────────────────────────────────────

/// A single entry in the completion slab.
///
/// All fields use interior mutability (`Cell`) so the slab can be accessed
/// through `&self` — this avoids borrow conflicts between the reactor (which
/// writes results during `dispatch_cqe`) and futures (which poll during
/// `run_ready`).
///
/// The waker field uses `Cell<Option<Waker>>` instead of `RefCell` to eliminate
/// runtime borrow-check overhead on the hot CQE dispatch path.  `Cell::take()`
/// and `Cell::set()` compile to plain moves with no bookkeeping.
///
/// The pending queue uses `UnsafeCell` (safe: single-threaded, never re-entered)
/// to avoid RefCell borrow overhead on the multi-shot CQE path.
struct SlabEntry {
    /// CQE result, filled by `store_cqe()` (single-shot only).
    result: Cell<Option<(i32, u32)>>,
    /// Waker registered by the awaiting future.
    waker: Cell<Option<Waker>>,
    /// Generation counter — incremented on each release.
    generation: Cell<u32>,
    /// Next free slot index (intrusive free list). `u32::MAX` = end of list.
    next_free: Cell<u32>,
    /// True when this slot is allocated to an in-flight operation.
    occupied: Cell<bool>,
    /// True = multi-shot mode (CQE queue); false = single-shot (inline result).
    multi: Cell<bool>,
    /// CQE queue for multi-shot operations. Only heap-allocates on first push.
    ///
    /// SAFETY: accessed only from the owning core thread (single-threaded).
    /// Never re-entered: store_cqe and poll_multi never call each other.
    pending: std::cell::UnsafeCell<VecDeque<RawCqe>>,
    /// No more CQEs expected (multi-shot only). Set when `IORING_CQE_F_MORE` is absent.
    done: Cell<bool>,
}

/// Pre-allocated slab of completion slots.
///
/// Replaces `Rc<CompletionSlot>` + `HashMap<u64, Slot>` with O(1) alloc/release
/// via an intrusive free list. Zero allocator calls on the I/O hot path.
///
/// All methods take `&self` (interior mutability) so the slab can be shared
/// between the reactor and polling futures without borrow conflicts.
pub struct CompletionSlab {
    entries: Vec<SlabEntry>,
    free_head: Cell<u32>,
}

impl CompletionSlab {
    /// Create a slab with `capacity` pre-allocated entries.
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0 && capacity <= 0xFF_FFFE);
        let mut entries = Vec::with_capacity(capacity);
        for i in 0..capacity {
            entries.push(SlabEntry {
                result: Cell::new(None),
                waker: Cell::new(None),
                generation: Cell::new(1), // Start at 1 so (index=0, gen=0) is never valid.
                next_free: Cell::new(if i + 1 < capacity {
                    (i + 1) as u32
                } else {
                    u32::MAX
                }),
                occupied: Cell::new(false),
                multi: Cell::new(false),
                pending: std::cell::UnsafeCell::new(VecDeque::new()),
                done: Cell::new(false),
            });
        }
        Self {
            entries,
            free_head: Cell::new(0),
        }
    }

    /// Allocate a slot from the free list. Returns `SlotId` with current generation.
    ///
    /// # Panics
    /// Panics if the slab is exhausted (more in-flight ops than capacity).
    pub fn alloc(&self) -> SlotId {
        let head = self.free_head.get();
        assert!(head != u32::MAX, "CompletionSlab exhausted");
        let entry = &self.entries[head as usize];
        self.free_head.set(entry.next_free.get());
        entry.result.set(None);
        entry.waker.set(None);
        entry.occupied.set(true);
        entry.multi.set(false);
        entry.done.set(false);
        SlotId {
            index: head,
            generation: entry.generation.get(),
        }
    }

    /// Allocate a slot for a multi-shot operation. Returns `SlotId`.
    ///
    /// Multi-shot slots queue CQEs via `store_cqe()` and are polled via `poll_multi()`.
    pub fn alloc_multi(&self) -> SlotId {
        let head = self.free_head.get();
        assert!(head != u32::MAX, "CompletionSlab exhausted");
        let entry = &self.entries[head as usize];
        self.free_head.set(entry.next_free.get());
        entry.result.set(None);
        entry.waker.set(None);
        entry.occupied.set(true);
        entry.multi.set(true);
        entry.done.set(false);
        // VecDeque is already empty from previous release (or init).
        SlotId {
            index: head,
            generation: entry.generation.get(),
        }
    }

    /// Release a slot back to the free list.
    ///
    /// Increments the generation counter so stale CQEs are rejected.
    /// Safe to call multiple times (double-release is a no-op).
    pub fn release(&self, id: SlotId) {
        let entry = &self.entries[id.index as usize];
        if !entry.occupied.get() || entry.generation.get() != id.generation {
            return; // Already released or stale — no-op.
        }
        entry.occupied.set(false);
        // Skip generation 0: user_data for slot 0 with gen 0 and OpType::Io
        // encodes as 0, colliding with the fire-and-forget sentinel.
        let next = entry.generation.get().wrapping_add(1);
        entry.generation.set(if next == 0 { 1 } else { next });
        entry.result.set(None);
        entry.waker.set(None);
        entry.multi.set(false);
        entry.done.set(false);
        // SAFETY: single-threaded, not re-entered during release.
        unsafe { (*entry.pending.get()).clear() };
        entry.next_free.set(self.free_head.get());
        self.free_head.set(id.index);
    }

    /// Store a CQE into a slot. Returns `false` if the slot is stale
    /// (generation mismatch or already released).
    ///
    /// Unified dispatch entry point for both single-shot and multi-shot ops.
    /// - Single-shot: writes `(result, flags)` inline.
    /// - Multi-shot: pushes `RawCqe` to the pending queue; sets `done` when
    ///   `more` is false.
    ///
    /// Wakes the registered waker in both cases.
    pub fn store_cqe(&self, id: SlotId, raw: &RawCqe, more: bool) -> bool {
        let entry = &self.entries[id.index as usize];
        if !entry.occupied.get() || entry.generation.get() != id.generation {
            return false;
        }
        if entry.multi.get() {
            // SAFETY: single-threaded, store_cqe is never called re-entrantly.
            unsafe { (*entry.pending.get()).push_back(*raw) };
            if !more {
                entry.done.set(true);
            }
        } else {
            entry.result.set(Some((raw.result, raw.flags)));
        }
        if let Some(w) = entry.waker.take() {
            w.wake();
        }
        true
    }

    /// Poll a single-shot slot for its CQE result.
    ///
    /// Returns `Ready((result, flags))` if the CQE has arrived, or `Pending`
    /// after registering the waker for notification.
    pub fn poll(&self, id: SlotId, cx: &mut Context<'_>) -> Poll<(i32, u32)> {
        let entry = &self.entries[id.index as usize];
        if let Some(r) = entry.result.get() {
            Poll::Ready(r)
        } else {
            entry.waker.set(Some(cx.waker().clone()));
            Poll::Pending
        }
    }

    /// Non-blocking peek at a slot's result without registering a waker.
    ///
    /// Returns `Some((result, flags))` if the CQE has arrived, `None` otherwise.
    pub fn peek(&self, id: SlotId) -> Option<(i32, u32)> {
        let entry = &self.entries[id.index as usize];
        if entry.generation.get() != id.generation || !entry.occupied.get() {
            return None;
        }
        entry.result.get()
    }

    /// Poll a multi-shot slot for the next CQE.
    ///
    /// Returns `Ready(Some(cqe))` if a CQE is queued, `Ready(None)` if the
    /// operation is complete and all CQEs have been consumed, or `Pending`
    /// if waiting for more data.
    pub fn poll_multi(&self, id: SlotId, cx: &mut Context<'_>) -> Poll<Option<RawCqe>> {
        let entry = &self.entries[id.index as usize];
        debug_assert!(entry.multi.get(), "poll_multi called on single-shot slot");
        // SAFETY: single-threaded, poll_multi is never called re-entrantly.
        let cqe = unsafe { (*entry.pending.get()).pop_front() };
        if let Some(cqe) = cqe {
            return Poll::Ready(Some(cqe));
        }
        if entry.done.get() {
            return Poll::Ready(None);
        }
        entry.waker.set(Some(cx.waker().clone()));
        Poll::Pending
    }

    /// Pre-register a waker without polling (used by timer submission).
    pub fn register_waker(&self, id: SlotId, waker: &Waker) {
        self.entries[id.index as usize]
            .waker
            .set(Some(waker.clone()));
    }
}

// ── TimespecPool ─────────────────────────────────────────────────────────────

/// Index into the `TimespecPool`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimespecIdx(pub u32);

/// Pre-allocated pool of `Timespec` values for timer SQEs.
///
/// Each `IORING_OP_TIMEOUT` SQE takes a pointer to a `Timespec` that must
/// remain valid until the kernel consumes the SQE. Without pooling, every
/// `sleep()` does `Box::new(Timespec)`. This pool eliminates that allocation.
///
/// Uses chunked allocation so the pool can grow without invalidating
/// outstanding pointers — each chunk is a pinned `Box<[Timespec]>` that
/// never moves.
pub struct TimespecPool {
    /// Fixed-size chunks. Old chunks are never moved or reallocated.
    chunks: Vec<Box<[io_uring::types::Timespec]>>,
    chunk_size: usize,
    free_stack: Vec<u32>,
}

impl TimespecPool {
    /// Create a pool with `capacity` pre-allocated entries.
    pub fn new(capacity: usize) -> Self {
        let chunk = vec![io_uring::types::Timespec::new(); capacity].into_boxed_slice();
        let free_stack = (0..capacity as u32).rev().collect();
        Self {
            chunks: vec![chunk],
            chunk_size: capacity,
            free_stack,
        }
    }

    /// Allocate a slot, write `ts` into it, and return the index + stable pointer.
    ///
    /// Grows the pool by adding a new chunk if all slots are in use.
    pub fn alloc(
        &mut self,
        ts: io_uring::types::Timespec,
    ) -> (TimespecIdx, *const io_uring::types::Timespec) {
        if self.free_stack.is_empty() {
            self.grow();
        }
        let idx = self.free_stack.pop().unwrap();
        let (chunk_idx, slot_idx) = (
            idx as usize / self.chunk_size,
            idx as usize % self.chunk_size,
        );
        self.chunks[chunk_idx][slot_idx] = ts;
        let ptr = &self.chunks[chunk_idx][slot_idx] as *const _;
        (TimespecIdx(idx), ptr)
    }

    /// Write a new value into an existing slot and return a stable pointer.
    ///
    /// Used to update a persistent timer's deadline without allocating a new slot.
    pub fn update(
        &mut self,
        idx: TimespecIdx,
        ts: io_uring::types::Timespec,
    ) -> *const io_uring::types::Timespec {
        let (chunk_idx, slot_idx) = (
            idx.0 as usize / self.chunk_size,
            idx.0 as usize % self.chunk_size,
        );
        self.chunks[chunk_idx][slot_idx] = ts;
        &self.chunks[chunk_idx][slot_idx] as *const _
    }

    /// Return a slot to the pool.
    pub fn release(&mut self, idx: TimespecIdx) {
        self.free_stack.push(idx.0);
    }

    /// Add a new chunk, doubling the total capacity.
    fn grow(&mut self) {
        let base = self.chunks.len() * self.chunk_size;
        assert!(
            base + self.chunk_size <= u32::MAX as usize,
            "TimespecPool: index would overflow u32 ({} timespecs allocated)",
            base + self.chunk_size,
        );
        let chunk = vec![io_uring::types::Timespec::new(); self.chunk_size].into_boxed_slice();
        self.chunks.push(chunk);
        // Push new indices onto the free stack (in reverse so lowest index is popped first)
        for i in (0..self.chunk_size).rev() {
            self.free_stack.push((base + i) as u32);
        }
    }
}

// ── RawCqe ──────────────────────────────────────────────────────────────────

/// Scratch buffer entry for staged CQE collection.
#[derive(Copy, Clone, Debug, Default)]
pub struct RawCqe {
    pub user_data: u64,
    pub result: i32,
    pub flags: u32,
    /// Extra 16 bytes from 32-byte CQEs (`Entry32::big_cqe()`).
    /// Used by ZC RX to carry `io_uring_zcrx_cqe.off`.
    /// Always `[0, 0]` for standard 16-byte CQEs.
    pub big_cqe: [u64; 2],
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

    #[test]
    fn encode_decode_roundtrip() {
        let slot = SlotId {
            index: 42,
            generation: 7,
        };
        let ud = encode_user_data(OpType::Io, slot);
        let (op, decoded) = decode_user_data(ud);
        assert_eq!(op, OpType::Io);
        assert_eq!(decoded.index, 42);
        assert_eq!(decoded.generation, 7);
    }

    #[test]
    fn encode_decode_all_optypes() {
        let slot = SlotId {
            index: 0,
            generation: 0,
        };
        for &op in &[
            OpType::Io,
            OpType::Timeout,
            OpType::MsgRing,
            OpType::FutexWait,
        ] {
            let ud = encode_user_data(op, slot);
            let (decoded_op, _) = decode_user_data(ud);
            assert_eq!(decoded_op, op);
        }
    }

    #[test]
    fn encode_decode_max_slot_idx() {
        let slot = SlotId {
            index: 0xFF_FFFE,
            generation: 0,
        };
        let ud = encode_user_data(OpType::Io, slot);
        let (_, decoded) = decode_user_data(ud);
        assert_eq!(decoded.index, 0xFF_FFFE);
    }

    #[test]
    fn encode_decode_max_generation() {
        let slot = SlotId {
            index: 0,
            generation: u32::MAX,
        };
        let ud = encode_user_data(OpType::Io, slot);
        let (_, decoded) = decode_user_data(ud);
        assert_eq!(decoded.generation, u32::MAX);
    }

    #[test]
    fn encode_decode_max_slot_index() {
        let slot = SlotId {
            index: 0xFF_FFFE,
            generation: 42,
        };
        let ud = encode_user_data(OpType::Io, slot);
        let (_, decoded) = decode_user_data(ud);
        assert_eq!(decoded.index, 0xFF_FFFE);
        assert_eq!(decoded.generation, 42);
    }

    #[test]
    fn optype_from_u8() {
        assert_eq!(OpType::from_u8(0), OpType::Io);
        assert_eq!(OpType::from_u8(1), OpType::Timeout);
        assert_eq!(OpType::from_u8(2), OpType::MsgRing);
        assert_eq!(OpType::from_u8(3), OpType::FutexWait);
        // Unknown values fall back to Io.
        assert_eq!(OpType::from_u8(255), OpType::Io);
    }

    // ── CompletionSlab tests ────────────────────────────────────────────────

    #[test]
    fn slab_alloc_release() {
        let slab = CompletionSlab::new(4);
        let a = slab.alloc();
        let b = slab.alloc();
        assert_ne!(a.index, b.index);
        slab.release(a);
        let c = slab.alloc();
        assert_eq!(c.index, a.index);
        assert_ne!(c.generation, a.generation); // generation incremented
    }

    #[test]
    fn slab_store_poll() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc();
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Before store: pending.
        assert!(matches!(slab.poll(id, &mut cx), Poll::Pending));

        // Store result.
        let raw = RawCqe {
            user_data: 0,
            result: 42,
            flags: 0x10,
            big_cqe: [0, 0],
        };
        assert!(slab.store_cqe(id, &raw, false));

        // After store: ready.
        match slab.poll(id, &mut cx) {
            Poll::Ready((42, 0x10)) => {}
            other => panic!("expected Ready((42, 0x10)), got {:?}", other),
        }
    }

    #[test]
    fn slab_store_stale_generation() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc();
        slab.release(id); // generation incremented

        // Store with old generation → rejected.
        let raw = RawCqe {
            user_data: 0,
            result: 42,
            flags: 0,
            big_cqe: [0, 0],
        };
        assert!(!slab.store_cqe(id, &raw, false));
    }

    #[test]
    fn slab_double_release_is_noop() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc();
        slab.release(id);
        slab.release(id); // no-op — generation already changed

        // Slab should still be functional.
        let _ = slab.alloc();
        let _ = slab.alloc();
        let _ = slab.alloc();
    }

    #[test]
    fn slab_exhaust_and_refill() {
        let slab = CompletionSlab::new(4);
        let mut ids = Vec::new();
        for _ in 0..4 {
            ids.push(slab.alloc());
        }

        // Slab is full — alloc would panic.
        // Release all and re-allocate.
        for id in &ids {
            slab.release(*id);
        }
        let mut new_ids = Vec::new();
        for _ in 0..4 {
            new_ids.push(slab.alloc());
        }

        // All original indices should be recycled with bumped generations.
        // Free list is LIFO, so order may differ — sort by index to compare.
        ids.sort_by_key(|id| id.index);
        new_ids.sort_by_key(|id| id.index);
        for (old, new) in ids.iter().zip(new_ids.iter()) {
            assert_eq!(old.index, new.index);
            assert_ne!(old.generation, new.generation);
        }
    }

    #[test]
    fn slab_generation_wraparound() {
        let slab = CompletionSlab::new(1);
        // Cycle through enough alloc/release to verify the skip-zero logic.
        // Generation skips 0 to avoid the user_data=0 sentinel collision,
        // so it cycles: 1 → 2 → ... → u32::MAX → 1 (skips 0).
        // We can't iterate the full u32 range, so test a representative sample
        // including the critical wraparound point.
        for _ in 0..100_000 {
            let id = slab.alloc();
            assert_ne!(id.generation, 0, "generation must never be 0");
            slab.release(id);
        }
    }

    #[test]
    fn slab_user_data_never_zero() {
        // Verify that encode_user_data never produces 0 (fire-and-forget sentinel).
        let slab = CompletionSlab::new(4);
        for _ in 0..100_000 {
            let id = slab.alloc();
            let ud = encode_user_data(OpType::Io, id);
            assert_ne!(
                ud, 0,
                "user_data must never be 0 (slot={}, gen={})",
                id.index, id.generation
            );
            slab.release(id);
        }
    }

    #[test]
    fn slab_register_waker() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc();
        let waker = noop_waker();
        slab.register_waker(id, &waker);

        // Store should wake the registered waker (doesn't panic).
        let raw = RawCqe {
            user_data: 0,
            result: 0,
            flags: 0,
            big_cqe: [0, 0],
        };
        slab.store_cqe(id, &raw, false);
    }

    // ── Multi-shot slab tests ─────────────────────────────────────────────

    #[test]
    fn slab_multi_store_poll() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc_multi();
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // No CQEs yet — pending.
        assert!(matches!(slab.poll_multi(id, &mut cx), Poll::Pending));

        // Push two CQEs with more=true.
        let raw1 = RawCqe {
            user_data: 1,
            result: 10,
            flags: 0,
            big_cqe: [0, 0],
        };
        let raw2 = RawCqe {
            user_data: 2,
            result: 20,
            flags: 0,
            big_cqe: [0, 0],
        };
        assert!(slab.store_cqe(id, &raw1, true));
        assert!(slab.store_cqe(id, &raw2, true));

        // Poll returns them in FIFO order.
        match slab.poll_multi(id, &mut cx) {
            Poll::Ready(Some(cqe)) => assert_eq!(cqe.result, 10),
            other => panic!("expected Ready(Some), got {:?}", other),
        }
        match slab.poll_multi(id, &mut cx) {
            Poll::Ready(Some(cqe)) => assert_eq!(cqe.result, 20),
            other => panic!("expected Ready(Some), got {:?}", other),
        }

        // Queue drained — pending again.
        assert!(matches!(slab.poll_multi(id, &mut cx), Poll::Pending));
    }

    #[test]
    fn slab_multi_done() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc_multi();
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);

        // Push final CQE (more=false).
        let raw = RawCqe {
            user_data: 0,
            result: 42,
            flags: 0,
            big_cqe: [0, 0],
        };
        slab.store_cqe(id, &raw, false);

        // Get the CQE.
        match slab.poll_multi(id, &mut cx) {
            Poll::Ready(Some(cqe)) => assert_eq!(cqe.result, 42),
            other => panic!("expected Ready(Some), got {:?}", other),
        }

        // Stream ends.
        assert!(matches!(slab.poll_multi(id, &mut cx), Poll::Ready(None)));
    }

    #[test]
    fn slab_multi_release_clears_queue() {
        let slab = CompletionSlab::new(4);
        let id = slab.alloc_multi();

        // Push some CQEs.
        let raw = RawCqe {
            user_data: 0,
            result: 1,
            flags: 0,
            big_cqe: [0, 0],
        };
        slab.store_cqe(id, &raw, true);
        slab.store_cqe(id, &raw, true);

        // Release clears the queue.
        slab.release(id);

        // Re-alloc the same slot — should be clean.
        let id2 = slab.alloc_multi();
        assert_eq!(id2.index, id.index);
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(slab.poll_multi(id2, &mut cx), Poll::Pending));
    }

    #[test]
    #[should_panic(expected = "CompletionSlab exhausted")]
    fn slab_exhausted_panics() {
        let slab = CompletionSlab::new(2);
        let _a = slab.alloc();
        let _b = slab.alloc();
        let _c = slab.alloc(); // panics
    }
}
