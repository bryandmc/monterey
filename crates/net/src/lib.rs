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
//! ```no_run
//! # async fn example() -> std::io::Result<()> {
//! use monterey_net::{tcp_listen, accept_once, recv, send, close};
//! use std::pin::Pin;
//!
//! let listener = tcp_listen("127.0.0.1:8080".parse().unwrap(), 1024).await?;
//!
//! loop {
//!     let (fd, _peer) = accept_once(listener).await?;
//!     monterey_executor::spawn(async move {
//!         let mut stream = recv(fd, 0);
//!         loop {
//!             let buf: monterey_buffers::ProvidedBufRef = match std::future::poll_fn(|cx| {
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
//! # }
//! ```
//!
//! UDP:
//!
//! ```no_run
//! # async fn example() -> std::io::Result<()> {
//! use monterey_net::{udp_bind, recv_from, send_to};
//!
//! let fd = udp_bind("0.0.0.0:5353".parse().unwrap()).await?;
//! let mut buf = [0u8; 1500];
//! let (n, peer) = recv_from(fd, &mut buf).await?;
//! send_to(fd, &buf[..n], peer).await?;
//! # Ok(())
//! # }
//! ```

pub mod accept;
pub mod listener;
pub(crate) mod msg_pool;
pub mod recv;
pub mod send;
pub mod shutdown;
pub mod split;
pub mod stream;
pub mod tcp;
pub mod udp;
pub mod udp_socket;
pub mod unix;
pub mod zcrx;

pub use accept::{accept, accept_once, AcceptStream, LazySocketAddr};
pub use listener::TcpListener;
pub use recv::{recv, recv_bundle, recv_bundle_once, recv_once, RecvBundleStream, RecvStream};
pub use send::{send, send_bundle, send_fixed, send_zc, send_zc_report, ZcSendResult};
pub use shutdown::{close, shutdown, Shutdown};
pub use split::{split, RecvHalf, RecvHalfStream, SendHalf};
pub use stream::TcpStream;
pub use tcp::{getsockopt, setsockopt, tcp_connect, tcp_listen, tcp_listen_reuseport};
pub use udp::{
    peek_from, recv_from, recv_msg_multi, send_to, send_to_zc, udp_bind, udp_bind_reuseaddr,
    udp_bind_reuseport, udp_connect, Datagram, RecvMsgStream,
};
pub use udp_socket::UdpSocket;
pub use unix::{unix_connect, unix_listen, UnixListener, UnixStream};
pub use zcrx::{recv_zc, ZcRxBuf, ZcRxConfig, ZcRxIfq, ZcRxStream};
