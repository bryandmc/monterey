//! CQE decoding, user_data encoding, and completion slot management.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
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
