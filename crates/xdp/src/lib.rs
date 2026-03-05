//! AF_XDP raw socket support for the monterey runtime.
//!
//! Provides zero-copy packet I/O via AF_XDP sockets, with per-core UMEM
//! regions, BPF-based packet steering, and integration with monterey's
//! event loop (both interrupt-driven and busy-poll modes).
//!
//! # Quick Start
//!
//! ```rust,ignore
//! use monterey_xdp::{XdpConfig, XdpSocket, XdpRxStream, XdpTx, XdpPollMode};
//! use std::cell::RefCell;
//! use std::rc::Rc;
//!
//! // Configure for eth0, queue 0, interrupt mode
//! let config = XdpConfig {
//!     interface: "eth0".into(),
//!     queue_id: 0,
//!     ..Default::default()
//! };
//!
//! // Open socket (async — must be called from a monterey task)
//! let socket = Rc::new(RefCell::new(XdpSocket::open(&config).await.unwrap()));
//!
//! // Create Rx stream and Tx handle
//! let mut rx = XdpRxStream::new(socket.clone(), config.poll_mode);
//! let tx = XdpTx::new(socket.clone());
//! ```

pub mod bpf;
pub mod config;
pub mod frame;
pub mod interrupt;
pub mod poll;
pub mod program;
pub mod ring;
pub mod rx;
pub mod socket;
pub mod tx;
pub mod umem;

// Public API re-exports.
pub use config::{UmemConfig, XdpBindFlags, XdpConfig, XdpPollMode};
pub use frame::{XdpFrame, XdpTxFrame};
pub use monterey_reactor::FixedFd;
pub use program::XdpProgram;
pub use ring::{CompletionRing, FillRing, RxRing, TxRing, XdpDesc};
pub use rx::{RecvFuture, XdpRxStream};
pub use socket::XdpSocket;
pub use tx::XdpTx;
pub use umem::Umem;
