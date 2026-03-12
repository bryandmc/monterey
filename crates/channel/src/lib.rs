//! Intra-core async channels for the monterey runtime.
//!
//! All channels are `!Send` and require no atomic operations — they live
//! entirely on one core thread. For cross-core communication, use
//! `send_to_core()` / `spawn_on()` (MSG_RING-based).
//!
//! # Examples
//!
//! ```
//! monterey::run(|| {
//!     monterey::spawn(async {
//!         use monterey_channel::{bounded, unbounded, oneshot};
//!
//!         // Bounded channel with capacity 16
//!         let (tx, mut rx) = bounded::<u64>(16);
//!         tx.send(42).await.unwrap();
//!         let val = rx.recv().await.unwrap();
//!         assert_eq!(val, 42);
//!
//!         // Unbounded channel (sender never suspends)
//!         let (tx, mut rx) = unbounded::<String>();
//!         tx.send("hello".into()).unwrap();
//!         let msg = rx.recv().await.unwrap();
//!         assert_eq!(msg, "hello");
//!
//!         // Oneshot (single value)
//!         let (tx, rx) = oneshot::<u64>();
//!         tx.send(42).unwrap();
//!         let val = rx.await.unwrap();
//!         assert_eq!(val, 42);
//! #       monterey::request_shutdown();
//!     });
//! }).unwrap();
//! ```

pub mod bounded;
pub mod oneshot;
pub mod unbounded;

pub use bounded::{bounded, Receiver, SendError, Sender, TryRecvError, TrySendError};
pub use oneshot::{oneshot, OneshotReceiver, OneshotSender, RecvError};
pub use unbounded::{unbounded, UnboundedReceiver, UnboundedSender};
