//! CQE decoding, user_data encoding, and completion slot management.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

// ── User data encoding ────────────────────────────────────────────────────────
//
//  63        56 55      40 39        16 15       0
//  ┌──────────┬──────────┬────────────┬──────────┐
//  │ Op Type  │ Buf Idx  │  Slot Idx  │   Gen    │
//  │ (8 bits) │ (16 bits)│ (24 bits)  │ (16 bits)│
//  └──────────┴──────────┴────────────┴──────────┘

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
}

impl OpType {
    pub fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Timeout,
            2 => Self::MsgRing,
            3 => Self::FutexWait,
            _ => Self::Io,
        }
    }
}

/// Sentinel slot index used for multishot operations (HashMap-backed, not slab).
pub const MULTI_SENTINEL: u32 = 0xFF_FFFF;

/// Index + generation pair identifying a slot in the `CompletionSlab`.
///
/// The generation prevents ABA issues: if a slot is released and re-allocated,
/// stale CQEs carrying the old generation are silently discarded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SlotId {
    pub index: u32,
    pub generation: u16,
}

#[inline]
pub fn encode_user_data(op: OpType, buf_idx: u16, slot: SlotId) -> u64 {
    ((op as u64) << 56)
        | ((buf_idx as u64) << 40)
        | ((slot.index as u64) << 16)
        | slot.generation as u64
}

#[inline]
pub fn decode_user_data(ud: u64) -> (OpType, u16, SlotId) {
    let op = OpType::from_u8((ud >> 56) as u8);
    let buf_idx = ((ud >> 40) & 0xFFFF) as u16;
    let slot = SlotId {
        index: ((ud >> 16) & 0xFF_FFFF) as u32,
        generation: (ud & 0xFFFF) as u16,
    };
    (op, buf_idx, slot)
}

// ── CompletionSlab ──────────────────────────────────────────────────────────

/// A single entry in the completion slab.
///
/// All fields use interior mutability (`Cell`/`RefCell`) so the slab can be
/// accessed through `&self` — this avoids borrow conflicts between the reactor
/// (which writes results during `dispatch_cqe`) and futures (which poll during
/// `run_ready`).
struct SlabEntry {
    /// CQE result, filled by `store()`.
    result: Cell<Option<(i32, u32)>>,
    /// Waker registered by the awaiting future.
    waker: RefCell<Option<Waker>>,
    /// Generation counter — incremented on each release.
    generation: Cell<u16>,
    /// Next free slot index (intrusive free list). `u32::MAX` = end of list.
    next_free: Cell<u32>,
    /// True when this slot is allocated to an in-flight operation.
    occupied: Cell<bool>,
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
        assert!(capacity > 0 && capacity <= MULTI_SENTINEL as usize);
        let mut entries = Vec::with_capacity(capacity);
        for i in 0..capacity {
            entries.push(SlabEntry {
                result: Cell::new(None),
                waker: RefCell::new(None),
                generation: Cell::new(1), // Start at 1 so (index=0, gen=0) is never valid.
                next_free: Cell::new(if i + 1 < capacity {
                    (i + 1) as u32
                } else {
                    u32::MAX
                }),
                occupied: Cell::new(false),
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
        *entry.waker.borrow_mut() = None;
        entry.occupied.set(true);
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
        entry.waker.borrow_mut().take();
        entry.next_free.set(self.free_head.get());
        self.free_head.set(id.index);
    }

    /// Store a CQE result into a slot. Returns `false` if the slot is stale
    /// (generation mismatch or already released).
    ///
    /// Called by `dispatch_cqe()` on the reactor side. If a waker is registered,
    /// it is taken and woken.
    pub fn store(&self, id: SlotId, result: i32, flags: u32) -> bool {
        let entry = &self.entries[id.index as usize];
        if !entry.occupied.get() || entry.generation.get() != id.generation {
            return false;
        }
        entry.result.set(Some((result, flags)));
        if let Some(w) = entry.waker.borrow_mut().take() {
            w.wake();
        }
        true
    }

    /// Poll a slot for its CQE result.
    ///
    /// Returns `Ready((result, flags))` if the CQE has arrived, or `Pending`
    /// after registering the waker for notification.
    pub fn poll(&self, id: SlotId, cx: &mut Context<'_>) -> Poll<(i32, u32)> {
        let entry = &self.entries[id.index as usize];
        if let Some(r) = entry.result.get() {
            Poll::Ready(r)
        } else {
            *entry.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    /// Pre-register a waker without polling (used by timer submission).
    pub fn register_waker(&self, id: SlotId, waker: &Waker) {
        *self.entries[id.index as usize].waker.borrow_mut() = Some(waker.clone());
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
pub struct TimespecPool {
    entries: Vec<io_uring::types::Timespec>,
    free_stack: Vec<u32>,
}

impl TimespecPool {
    /// Create a pool with `capacity` pre-allocated entries.
    pub fn new(capacity: usize) -> Self {
        Self {
            entries: vec![io_uring::types::Timespec::new(); capacity],
            free_stack: (0..capacity as u32).rev().collect(),
        }
    }

    /// Allocate a slot, write `ts` into it, and return the index + stable pointer.
    ///
    /// # Panics
    /// Panics if the pool is exhausted.
    pub fn alloc(&mut self, ts: io_uring::types::Timespec) -> (TimespecIdx, *const io_uring::types::Timespec) {
        let idx = self.free_stack.pop().expect("TimespecPool exhausted");
        self.entries[idx as usize] = ts;
        let ptr = &self.entries[idx as usize] as *const _;
        (TimespecIdx(idx), ptr)
    }

    /// Return a slot to the pool.
    pub fn release(&mut self, idx: TimespecIdx) {
        self.free_stack.push(idx.0);
    }
}

// ── RawCqe ──────────────────────────────────────────────────────────────────

/// Scratch buffer entry for staged CQE collection.
#[derive(Copy, Clone, Default)]
pub struct RawCqe {
    pub user_data: u64,
    pub result: i32,
    pub flags: u32,
    /// Extra 16 bytes from 32-byte CQEs (`Entry32::big_cqe()`).
    /// Used by ZC RX to carry `io_uring_zcrx_cqe.off`.
    /// Always `[0, 0]` for standard 16-byte CQEs.
    pub big_cqe: [u64; 2],
}

// ── MultiShotSlot ────────────────────────────────────────────────────────────

/// Shared state for multishot operations (e.g. ZC RX).
///
/// The reactor pushes raw CQE data as completions arrive; the stream
/// future polls to consume them. Both sides run on the same thread.
pub struct MultiShotSlot {
    pending: RefCell<VecDeque<RawCqe>>,
    waker: RefCell<Option<Waker>>,
    done: Cell<bool>,
}

impl MultiShotSlot {
    pub fn new() -> Rc<Self> {
        Rc::new(Self {
            pending: RefCell::new(VecDeque::new()),
            waker: RefCell::new(None),
            done: Cell::new(false),
        })
    }

    /// Called by the reactor when a CQE arrives for this multishot op.
    pub fn push(&self, cqe: RawCqe) {
        self.pending.borrow_mut().push_back(cqe);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    /// Called by the reactor when `IORING_CQE_F_MORE` is NOT set,
    /// indicating no further CQEs will arrive for this operation.
    pub fn mark_done(&self) {
        self.done.set(true);
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    /// Poll for the next raw CQE from this multishot operation.
    ///
    /// Returns `Ready(Some(cqe))` if data is available, `Ready(None)`
    /// if the operation is complete and all data has been consumed, or
    /// `Pending` if waiting for more data.
    pub fn poll_next(&self, cx: &mut Context<'_>) -> Poll<Option<RawCqe>> {
        if let Some(cqe) = self.pending.borrow_mut().pop_front() {
            return Poll::Ready(Some(cqe));
        }
        if self.done.get() {
            return Poll::Ready(None);
        }
        *self.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }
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
        let slot = SlotId { index: 42, generation: 7 };
        let ud = encode_user_data(OpType::Io, 100, slot);
        let (op, buf_idx, decoded) = decode_user_data(ud);
        assert_eq!(op, OpType::Io);
        assert_eq!(buf_idx, 100);
        assert_eq!(decoded.index, 42);
        assert_eq!(decoded.generation, 7);
    }

    #[test]
    fn encode_decode_all_optypes() {
        let slot = SlotId { index: 0, generation: 0 };
        for &op in &[OpType::Io, OpType::Timeout, OpType::MsgRing, OpType::FutexWait] {
            let ud = encode_user_data(op, 0, slot);
            let (decoded_op, _, _) = decode_user_data(ud);
            assert_eq!(decoded_op, op);
        }
    }

    #[test]
    fn encode_decode_max_slot_idx() {
        let slot = SlotId { index: 0xFF_FFFE, generation: 0 };
        let ud = encode_user_data(OpType::Io, 0, slot);
        let (_, _, decoded) = decode_user_data(ud);
        assert_eq!(decoded.index, 0xFF_FFFE);
    }

    #[test]
    fn encode_decode_max_generation() {
        let slot = SlotId { index: 0, generation: u16::MAX };
        let ud = encode_user_data(OpType::Io, 0, slot);
        let (_, _, decoded) = decode_user_data(ud);
        assert_eq!(decoded.generation, u16::MAX);
    }

    #[test]
    fn encode_decode_max_buf_idx() {
        let slot = SlotId { index: 0, generation: 0 };
        let ud = encode_user_data(OpType::Io, u16::MAX, slot);
        let (_, buf_idx, _) = decode_user_data(ud);
        assert_eq!(buf_idx, u16::MAX);
    }

    #[test]
    fn encode_decode_multi_sentinel() {
        let slot = SlotId { index: MULTI_SENTINEL, generation: 42 };
        let ud = encode_user_data(OpType::Io, 0, slot);
        let (_, _, decoded) = decode_user_data(ud);
        assert_eq!(decoded.index, MULTI_SENTINEL);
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
        assert!(slab.store(id, 42, 0x10));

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
        assert!(!slab.store(id, 42, 0));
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
        // Cycle through enough alloc/release to wrap the 16-bit generation.
        // Generation skips 0 to avoid the user_data=0 sentinel collision,
        // so it cycles: 1 → 2 → ... → 65535 → 1 (skips 0).
        for _ in 0..u16::MAX as u32 * 2 {
            let id = slab.alloc();
            assert_ne!(id.generation, 0, "generation must never be 0");
            slab.release(id);
        }
    }

    #[test]
    fn slab_user_data_never_zero() {
        // Verify that encode_user_data never produces 0 (fire-and-forget sentinel).
        let slab = CompletionSlab::new(4);
        for _ in 0..u16::MAX as u32 + 100 {
            let id = slab.alloc();
            let ud = encode_user_data(OpType::Io, 0, id);
            assert_ne!(ud, 0, "user_data must never be 0 (slot={}, gen={})", id.index, id.generation);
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
        slab.store(id, 0, 0);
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
