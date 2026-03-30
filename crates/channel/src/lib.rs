//! Async channels for the monterey runtime.
//!
//! **Intra-core** channels (`bounded`, `unbounded`, `oneshot`) are `!Send` and
//! require no atomic operations — they live entirely on one core thread.
//!
//! **Cross-core** channels (`spsc`) use lock-free shared memory with atomic
//! loads/stores for high-throughput data transfer between cores.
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
pub mod lease;
pub mod mpsc;
pub mod oneshot;
pub mod spsc;
pub mod unbounded;

pub use bounded::{bounded, Receiver, SendError, Sender, TryRecvError, TrySendError};
pub use lease::{lease_channel, BufferLease, LeaseReceiver, LeaseSender, LocalLease};
pub use mpsc::{mpsc_channel, MpscReceiver, MpscSender};
pub use oneshot::{oneshot, OneshotReceiver, OneshotSender, RecvError};
pub use spsc::{spsc_channel, SpscReceiver, SpscSender};
pub use unbounded::{unbounded, UnboundedReceiver, UnboundedSender};
