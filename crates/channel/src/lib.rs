//! Intra-core async channels for the monterey runtime.
//!
//! All channels are `!Send` and require no atomic operations — they live
//! entirely on one core thread. For cross-core communication, use
//! `send_to_core()` / `spawn_on()` (MSG_RING-based).

pub mod bounded;
pub mod unbounded;
pub mod oneshot;

pub use bounded::{bounded, Sender, Receiver, SendError, TrySendError, TryRecvError};
pub use unbounded::{unbounded, UnboundedSender, UnboundedReceiver};
pub use oneshot::{oneshot, OneshotSender, OneshotReceiver, RecvError};
