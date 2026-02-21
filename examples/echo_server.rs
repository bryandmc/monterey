//! echo_server — io_uring multishot TCP echo server.
//!
//! Accepts connections with a single multishot accept SQE. For each accepted
//! connection, spawns a task that reads from the socket using multishot recv
//! and echoes each message back with a plain send.
//!
//! Usage:
//!   cargo run --example echo_server -- [addr:port]
//!   Default address: 127.0.0.1:8080
//!
//! Test:
//!   echo "hello" | nc 127.0.0.1 8080

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;

use monterey::{
    Runtime, RuntimeConfig,
    FixedFd, LazySocketAddr,
    tcp_listen, accept_once,
    recv, send, close,
    OwnedBuf,
    spawn,
};

fn main() -> std::io::Result<()> {
    let addr: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string())
        .parse()
        .expect("invalid address");

    println!("echo_server: listening on {addr}");

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            spawn(run_server(addr));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

/// Accept loop: bind, listen, accept connections, spawn per-connection tasks.
async fn run_server(addr: SocketAddr) {
    let listener = match tcp_listen(addr, 1024).await {
        Ok(fd) => fd,
        Err(e) => {
            eprintln!("tcp_listen failed: {e}");
            return;
        }
    };

    println!("Server ready on {addr}");
    // Use provided buffer group 0 (configured by default in RuntimeConfig).
    let buf_group = 0u16;

    loop {
        match accept_once(listener).await {
            Ok((fd, peer)) => {
                spawn(echo_connection(fd, peer, buf_group));
            }
            Err(e) => {
                eprintln!("accept error: {e}");
                break;
            }
        }
    }
}

/// Per-connection echo loop.
async fn echo_connection(fd: FixedFd, peer: LazySocketAddr, buf_group: u16) {
    println!("Connection from {peer}");
    let mut stream = recv(fd, buf_group);

    loop {
        // Poll the multishot recv stream manually.
        let buf = match futures::future::poll_fn(|cx| {
            Pin::new(&mut stream).poll_next(cx)
        }).await {
            Some(Ok(b)) => b,
            Some(Err(e)) => {
                eprintln!("recv error from {peer}: {e}");
                break;
            }
            None => break, // Connection closed.
        };

        let data = buf.as_slice();

        // Echo back using a copy of the received data.
        let echo_buf = OwnedBuf::from_slice(data);
        let _ = send(fd, &echo_buf).await;
    }

    println!("Connection closed: {peer}");
    let _ = close(fd).await;
}
