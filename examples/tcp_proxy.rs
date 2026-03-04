//! tcp_proxy — Zero-copy TCP proxy using io_uring splice.
//!
//! Accepts a connection, connects to an upstream server, then uses
//! `splice` to forward data in both directions through a kernel pipe
//! without copying between kernel and userspace.
//!
//! Usage:
//!   cargo run --example tcp_proxy -- [listen_addr] [upstream_addr]
//!   Example: cargo run --example tcp_proxy -- 127.0.0.1:8080 127.0.0.1:9090
//!
//! Architecture:
//!   client ──splice──► pipe ──splice──► upstream
//!   client ◄──splice── pipe ◄──splice── upstream

use std::net::SocketAddr;
use std::sync::Arc;

use monterey::{
    accept_once, close, pipe, spawn, splice, tcp_connect, tcp_listen, FixedFd, Runtime,
    RuntimeConfig, SpliceFlags,
};

fn main() -> std::io::Result<()> {
    let listen_addr: SocketAddr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:8080".to_string())
        .parse()
        .expect("invalid listen address");

    let upstream_addr: SocketAddr = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "127.0.0.1:9090".to_string())
        .parse()
        .expect("invalid upstream address");

    println!("tcp_proxy: {listen_addr} → {upstream_addr}");

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            spawn(run_proxy(listen_addr, upstream_addr));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

/// Accept loop: for each client, connect to upstream and splice bidirectionally.
async fn run_proxy(listen_addr: SocketAddr, upstream_addr: SocketAddr) {
    let listener = match tcp_listen(listen_addr, 1024).await {
        Ok(fd) => fd,
        Err(e) => {
            eprintln!("tcp_listen failed: {e}");
            return;
        }
    };
    println!("Listening on {listen_addr}");

    loop {
        let (client_fd, peer) = match accept_once(listener).await {
            Ok(conn) => conn,
            Err(e) => {
                eprintln!("accept failed: {e}");
                break;
            }
        };
        println!("Accepted connection from {peer}");

        match tcp_connect(upstream_addr).await {
            Ok(upstream_fd) => {
                spawn(proxy_connection(client_fd, upstream_fd, 65536));
            }
            Err(e) => {
                eprintln!("upstream connect to {upstream_addr} failed: {e}");
                let _ = close(client_fd).await;
            }
        }
    }
}

/// Proxy a single connection using splice.
async fn proxy_connection(
    client_fd: FixedFd,
    upstream_fd: FixedFd,
    chunk_size: usize,
) -> std::io::Result<()> {
    // Create a kernel pipe for each direction.
    let (pipe_r_fwd, pipe_w_fwd) = pipe().await?;
    let (pipe_r_rev, pipe_w_rev) = pipe().await?;

    // Spawn forward direction: client → pipe → upstream.
    let fwd = spawn(async move {
        loop {
            let n = splice(
                client_fd,
                None,
                pipe_w_fwd,
                None,
                chunk_size,
                SpliceFlags::default(),
            )
            .await?;
            if n == 0 {
                break;
            }
            splice(
                pipe_r_fwd,
                None,
                upstream_fd,
                None,
                n,
                SpliceFlags::default(),
            )
            .await?;
        }
        std::io::Result::<()>::Ok(())
    });

    // Reverse direction: upstream → pipe → client.
    let rev = spawn(async move {
        loop {
            let n = splice(
                upstream_fd,
                None,
                pipe_w_rev,
                None,
                chunk_size,
                SpliceFlags::default(),
            )
            .await?;
            if n == 0 {
                break;
            }
            splice(pipe_r_rev, None, client_fd, None, n, SpliceFlags::default()).await?;
        }
        std::io::Result::<()>::Ok(())
    });

    // Wait for either direction to finish (connection half-closed).
    let _ = fwd.await;
    let _ = rev.await;

    // Clean up file descriptors.
    let _ = close(client_fd).await;
    let _ = close(upstream_fd).await;

    Ok(())
}
