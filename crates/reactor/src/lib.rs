//! io_uring reactor for the monterey runtime.
//!
//! The reactor owns one or two `io_uring` instances per core:
//! - **Main ring**: handles NVMe passthrough, network, timers, cross-core MSG_RING.
//! - **IOPOLL ring** (optional): dedicated to O_DIRECT file I/O with kernel-polled completions.

#![allow(clippy::missing_safety_doc)]

pub mod cqe;
pub mod ring;
pub mod registered;
pub mod sqe;
pub mod submit;
pub mod chain;

pub use ring::{Reactor, RingConfig, SqPollConfig, IoPollConfig, RingFdTable, instant_to_timespec};
pub use io_uring::types::Timespec;
pub use cqe::{OpType, CompletionSlab, SlotId, RawCqe, TimespecIdx, encode_user_data, decode_user_data};
pub use chain::{LinkedChain, ChainFuture, ChainError, submit_linked_chain};
pub use registered::{FixedFd, FixedFileTable};
pub use submit::{YieldOnCompletion, MultiCompletion, check_io_result, submit_sqe};

thread_local! {
    // Thread-local reference to the current core's reactor.
    // Set by the core thread before entering the event loop.
    //
    // Uses `Option` so the thread-local exists but is unset until the core initializes.
    pub static CURRENT_REACTOR: std::cell::RefCell<Option<Reactor>> =
        const { std::cell::RefCell::new(None) };
}

thread_local! {
    // Thread-local reference to the ring fd table (for cross-core messaging).
    pub static RING_FD_TABLE: std::cell::RefCell<Option<std::sync::Arc<RingFdTable>>> =
        const { std::cell::RefCell::new(None) };
}
