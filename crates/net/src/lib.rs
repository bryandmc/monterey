//! Network I/O for the monterey runtime.
//!
//! All socket lifecycle operations use io_uring ops. Accept and recv use
//! multishot mode by default — a single SQE generates multiple CQEs, one per
//! incoming connection or message. Streams auto-cancel on drop.

pub mod tcp;
pub mod udp;
pub(crate) mod msg_pool;
pub mod accept;
pub mod recv;
pub mod send;
pub mod shutdown;
pub mod zcrx;

pub use tcp::{tcp_listen, tcp_listen_reuseport, tcp_connect, setsockopt};
pub use udp::{udp_bind, udp_connect, send_to, recv_from};
pub use accept::{accept, accept_once, AcceptStream, LazySocketAddr};
pub use recv::{recv, recv_once, RecvStream};
pub use send::{send, send_fixed, send_zc, send_zc_report, ZcSendResult};
pub use shutdown::{shutdown, close, Shutdown};
pub use zcrx::{ZcRxConfig, ZcRxIfq, ZcRxBuf, recv_zc, ZcRxStream};
