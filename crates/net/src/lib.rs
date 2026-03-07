//! Network I/O for the monterey runtime.
//!
//! All socket lifecycle operations use io_uring ops. Accept and recv use
//! multishot mode by default — a single SQE generates multiple CQEs, one per
//! incoming connection or message. Streams auto-cancel on drop.
//!
//! # Examples
//!
//! TCP echo server:
//!
//! ```ignore
//! use monterey::{tcp_listen, accept_once, recv, send, close, spawn};
//! use std::pin::Pin;
//!
//! let listener = tcp_listen("127.0.0.1:8080".parse()?, 1024).await?;
//!
//! loop {
//!     let (fd, peer) = accept_once(listener).await?;
//!     spawn(async move {
//!         let mut stream = recv(fd, 0);
//!         loop {
//!             let buf = match futures::future::poll_fn(|cx| {
//!                 Pin::new(&mut stream).poll_next(cx)
//!             }).await {
//!                 Some(Ok(b)) => b,
//!                 _ => break,
//!             };
//!             let _ = send(fd, buf.as_slice()).await;
//!         }
//!         let _ = close(fd).await;
//!     });
//! }
//! ```
//!
//! UDP:
//!
//! ```ignore
//! use monterey::{udp_bind, recv_from, send_to};
//!
//! let fd = udp_bind("0.0.0.0:5353".parse()?).await?;
//! let mut buf = [0u8; 1500];
//! let (n, peer) = recv_from(fd, &mut buf).await?;
//! send_to(fd, &buf[..n], peer).await?;
//! ```

pub mod accept;
pub(crate) mod msg_pool;
pub mod recv;
pub mod send;
pub mod shutdown;
pub mod tcp;
pub mod udp;
pub mod zcrx;

pub use accept::{accept, accept_once, AcceptStream, LazySocketAddr};
pub use recv::{recv, recv_bundle, recv_bundle_once, recv_once, RecvBundleStream, RecvStream};
pub use send::{send, send_bundle, send_fixed, send_zc, send_zc_report, ZcSendResult};
pub use shutdown::{close, shutdown, Shutdown};
pub use tcp::{setsockopt, tcp_connect, tcp_listen, tcp_listen_reuseport};
pub use udp::{recv_from, send_to, udp_bind, udp_connect};
pub use zcrx::{recv_zc, ZcRxBuf, ZcRxConfig, ZcRxIfq, ZcRxStream};
