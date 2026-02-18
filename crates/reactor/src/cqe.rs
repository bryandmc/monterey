//! CQE decoding, user_data encoding, and completion slot management.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::rc::Rc;
use std::task::{Poll, Waker};

// ── User data encoding ────────────────────────────────────────────────────────
//
//  63        56 55      40 39                0
//  ┌──────────┬──────────┬──────────────────┐
//  │ Op Type  │ Buf Idx  │     Task ID      │
//  │ (8 bits) │ (16 bits)│    (40 bits)     │
//  └──────────┴──────────┴──────────────────┘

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

#[inline]
pub fn encode_user_data(op: OpType, buf_idx: u16, task_id: usize) -> u64 {
    ((op as u64) << 56) | ((buf_idx as u64) << 40) | task_id as u64
}

#[inline]
pub fn decode_user_data(ud: u64) -> (OpType, u16, usize) {
    let op = OpType::from_u8((ud >> 56) as u8);
    let buf_idx = ((ud >> 40) & 0xFFFF) as u16;
    let task_id = (ud & 0xFF_FFFF_FFFF) as usize;
    (op, buf_idx, task_id)
}

// ── CompletionSlot ─────────────────────────────────────────────────────────────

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

/// Shared state between an in-flight SQE and the Future awaiting it.
///
/// Written by `dispatch_cqe()` (reactor side) and read by the Future's
/// `poll()` method (executor side). Both sides run on the same thread,
/// so `Rc<Cell<>>` is sufficient — no `Arc`, no atomics.
pub struct CompletionSlot {
    result: Cell<Option<(i32, u32)>>, // (cqe.result, cqe.flags)
    waker: RefCell<Option<Waker>>,
}

impl CompletionSlot {
    pub fn new() -> Rc<Self> {
        Rc::new(Self {
            result: Cell::new(None),
            waker: RefCell::new(None),
        })
    }

    /// Called by the reactor when the CQE arrives.
    pub fn store(&self, result: i32, flags: u32) {
        self.result.set(Some((result, flags)));
        // Wake via the stored Waker in case a combinator is driving this
        // future rather than the reactor calling Executor::wake() directly.
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    /// Called by the Future's `poll()` to check for completion and
    /// register/replace the waker if still pending.
    pub fn poll(&self, cx: &mut std::task::Context<'_>) -> Poll<(i32, u32)> {
        if let Some(r) = self.result.get() {
            Poll::Ready(r)
        } else {
            *self.waker.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    /// Pre-register a waker without polling (used by timer submission).
    pub fn poll_register_waker(&self, waker: &Waker) {
        *self.waker.borrow_mut() = Some(waker.clone());
    }
}

// ── CompletionMap ──────────────────────────────────────────────────────────────

/// Map from `user_data` → `CompletionSlot` for all in-flight operations.
/// On completion, the slot is removed and the result stored.
pub struct CompletionMap {
    slots: HashMap<u64, Rc<CompletionSlot>>,
}

impl CompletionMap {
    pub fn new() -> Self {
        Self {
            slots: HashMap::with_capacity(256),
        }
    }

    pub fn insert(&mut self, user_data: u64, slot: Rc<CompletionSlot>) {
        self.slots.insert(user_data, slot);
    }

    pub fn remove(&mut self, user_data: u64) -> Option<Rc<CompletionSlot>> {
        self.slots.remove(&user_data)
    }

    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    pub fn len(&self) -> usize {
        self.slots.len()
    }
}

impl Default for CompletionMap {
    fn default() -> Self {
        Self::new()
    }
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
    pub fn poll_next(&self, cx: &mut std::task::Context<'_>) -> Poll<Option<RawCqe>> {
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
    use std::task::{Context, RawWaker, RawWakerVTable, Waker};

    fn noop_waker() -> Waker {
        const VTABLE: RawWakerVTable =
            RawWakerVTable::new(|p| RawWaker::new(p, &VTABLE), |_| {}, |_| {}, |_| {});
        unsafe { Waker::from_raw(RawWaker::new(std::ptr::null(), &VTABLE)) }
    }

    #[test]
    fn encode_decode_roundtrip() {
        let ud = encode_user_data(OpType::Io, 42, 12345);
        let (op, buf_idx, task_id) = decode_user_data(ud);
        assert_eq!(op, OpType::Io);
        assert_eq!(buf_idx, 42);
        assert_eq!(task_id, 12345);
    }

    #[test]
    fn encode_decode_all_optypes() {
        for &op in &[OpType::Io, OpType::Timeout, OpType::MsgRing, OpType::FutexWait] {
            let ud = encode_user_data(op, 0, 0);
            let (decoded_op, _, _) = decode_user_data(ud);
            assert_eq!(decoded_op, op);
        }
    }

    #[test]
    fn encode_decode_max_task_id() {
        let max_task_id = (1usize << 40) - 1;
        let ud = encode_user_data(OpType::Io, 0, max_task_id);
        let (_, _, task_id) = decode_user_data(ud);
        assert_eq!(task_id, max_task_id);
    }

    #[test]
    fn encode_decode_max_buf_idx() {
        let ud = encode_user_data(OpType::Io, u16::MAX, 0);
        let (_, buf_idx, _) = decode_user_data(ud);
        assert_eq!(buf_idx, u16::MAX);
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

    #[test]
    fn completion_slot_store_poll() {
        let slot = CompletionSlot::new();
        slot.store(42, 0x10);
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        match slot.poll(&mut cx) {
            Poll::Ready((42, 0x10)) => {}
            other => panic!("expected Ready((42, 0x10)), got {:?}", other),
        }
    }

    #[test]
    fn completion_slot_poll_pending() {
        let slot = CompletionSlot::new();
        let waker = noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(slot.poll(&mut cx), Poll::Pending));
    }

    #[test]
    fn completion_map_insert_remove() {
        let mut map = CompletionMap::new();
        let slot = CompletionSlot::new();
        map.insert(100, slot.clone());
        assert_eq!(map.len(), 1);
        let removed = map.remove(100);
        assert!(removed.is_some());
        assert_eq!(map.len(), 0);
    }

    #[test]
    fn completion_map_remove_missing() {
        let mut map = CompletionMap::new();
        assert!(map.remove(999).is_none());
    }

    #[test]
    fn completion_map_len() {
        let mut map = CompletionMap::new();
        assert!(map.is_empty());
        map.insert(1, CompletionSlot::new());
        map.insert(2, CompletionSlot::new());
        assert_eq!(map.len(), 2);
        assert!(!map.is_empty());
        map.remove(1);
        assert_eq!(map.len(), 1);
    }
}
