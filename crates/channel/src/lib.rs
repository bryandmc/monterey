//! Intra-core async channels for the monterey runtime.
//!
//! All channels are `!Send` and require no atomic operations — they live
//! entirely on one core thread. For cross-core communication, use
//! `send_to_core()` / `spawn_on()` (MSG_RING-based).
//!
//! # Examples
//!
//! ```ignore
//! use monterey::{bounded, unbounded, oneshot, spawn};
//!
//! // Bounded channel with capacity 16
//! let (tx, rx) = bounded::<u64>(16);
//! tx.send(42).await.unwrap();
//! let val = rx.recv().await.unwrap();
//!
//! // Unbounded channel (sender never suspends)
//! let (tx, rx) = unbounded::<String>();
//! tx.send("hello".into()).unwrap();
//!
//! // Oneshot (single value)
//! let (tx, rx) = oneshot::<u64>();
//! tx.send(42).unwrap();
//! let val = rx.await.unwrap();
//! ```

pub mod bounded;
pub mod unbounded;
pub mod oneshot;

pub use bounded::{bounded, Sender, Receiver, SendError, TrySendError, TryRecvError};
pub use unbounded::{unbounded, UnboundedSender, UnboundedReceiver};
pub use oneshot::{oneshot, OneshotSender, OneshotReceiver, RecvError};
