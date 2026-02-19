//! Network benchmark suite for monterey.
//!
//! Covers TCP throughput, UDP datagram, and connection lifecycle operations
//! over loopback. Outputs a formatted table to stdout and structured JSON to
//! `target/bench-net-results.json`.
//!
//! Usage:
//!   cargo bench --bench net

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use monterey::{
    FixedFd, OwnedBuf, Runtime, RuntimeConfig,
    accept_once, close, read, send, send_zc, shutdown,
    spawn, tcp_connect, tcp_listen,
    udp_bind, send_to, recv_from,
    Shutdown, oneshot,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100; // 1% of iteration count

const TCP_CONNECT_ITERS: u64 = 10_000;
const TCP_SEND_ITERS: u64 = 100_000;
const TCP_READ_ITERS: u64 = 100_000;
const TCP_ECHO_ITERS: u64 = 10_000;
const TCP_SEND_ZC_ITERS: u64 = 100_000;
const TCP_SHUTDOWN_ITERS: u64 = 10_000;
const TCP_CLOSE_ITERS: u64 = 10_000;

const UDP_SEND_TO_ITERS: u64 = 100_000;
const UDP_ECHO_ITERS: u64 = 10_000;

const MSG_SIZE: usize = 1024;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_net_bench());
        })),
        ..RuntimeConfig::default()
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

// ── Orchestration ────────────────────────────────────────────────────────────

async fn run_net_bench() {
    let mut results = Vec::new();

    // TCP connection lifecycle (run first — these are known to work).
    results.push(bench_tcp_connect().await);
    results.push(bench_tcp_shutdown().await);
    results.push(bench_tcp_close().await);

    // TCP throughput benchmarks.
    results.push(bench_tcp_send_1k().await);
    results.push(bench_tcp_read_1k().await);
    results.push(bench_tcp_echo_roundtrip().await);
    results.push(bench_tcp_send_zc_1k().await);

    // UDP benchmarks.
    results.push(bench_udp_send_to_1k().await);
    results.push(bench_udp_echo_roundtrip().await);

    // ── Output ───────────────────────────────────────────────────────────
    print_table("monterey network benchmark suite", &results);
    write_json("bench-net-results.json", &results);

    std::process::exit(0);
}

// ── TCP helper: establish a loopback pair ────────────────────────────────────

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tcp_listen(addr, 128).await.expect("tcp_listen");

    // Retrieve the actual bound address.
    let local_addr = listener_local_addr(listener);

    let client = tcp_connect(local_addr).await.expect("tcp_connect");
    let (server, _peer) = accept_once(listener).await.expect("accept_once");

    (listener, client, server)
}

fn listener_local_addr(fd: FixedFd) -> SocketAddr {
    use monterey::CURRENT_REACTOR;
    CURRENT_REACTOR.with(|r| {
        let guard = r.borrow();
        let reactor = guard.as_ref().expect("reactor");
        let raw_fd = reactor.fixed_fd_raw(fd).expect("unknown FixedFd");

        let mut addr: libc::sockaddr_storage = unsafe { std::mem::zeroed() };
        let mut len = std::mem::size_of::<libc::sockaddr_storage>() as libc::socklen_t;
        let ret = unsafe {
            libc::getsockname(
                raw_fd,
                &mut addr as *mut libc::sockaddr_storage as *mut libc::sockaddr,
                &mut len,
            )
        };
        assert_eq!(ret, 0, "getsockname failed");

        let sa = unsafe { &*(&addr as *const libc::sockaddr_storage as *const libc::sockaddr_in) };
        SocketAddr::from((
            std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr)),
            u16::from_be(sa.sin_port),
        ))
    })
}

// ── TCP throughput benchmarks ────────────────────────────────────────────────

/// Send benchmark: client sends in a hot loop, spawned drain reads until all
/// expected bytes arrive, then signals completion via oneshot channel.
async fn bench_tcp_send_1k() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let buf = OwnedBuf::from_slice(&[0xABu8; MSG_SIZE]);
    let total_bytes = (TCP_SEND_ITERS + TCP_SEND_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Drain task reads until all expected bytes consumed.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match read(server, 0, 65536).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => remaining = remaining.saturating_sub(data.len()),
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(server).await;
    });

    // Warmup.
    let warmup = TCP_SEND_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send(client, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..TCP_SEND_ITERS {
        send(client, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    bench_result("tcp_send_1k", "tcp", TCP_SEND_ITERS, elapsed)
}

/// Read benchmark: spawned sender writes a known byte count, main task reads
/// the same byte count.
async fn bench_tcp_read_1k() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let buf = OwnedBuf::from_slice(&[0xABu8; MSG_SIZE]);
    let total_bytes = (TCP_READ_ITERS + TCP_READ_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Sender task writes until total bytes sent.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match send(client, &buf).await {
                Ok(n) => remaining = remaining.saturating_sub(n),
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(client).await;
    });

    // Read a target byte count (warmup).
    let warmup_bytes = (TCP_READ_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;
    let mut warmup_remaining = warmup_bytes;
    while warmup_remaining > 0 {
        let data = read(server, 0, MSG_SIZE).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(data.len());
    }

    // Read the measured byte count.
    let measured_bytes = TCP_READ_ITERS as usize * MSG_SIZE;
    let mut measured_remaining = measured_bytes;
    let t0 = Instant::now();
    while measured_remaining > 0 {
        let data = read(server, 0, MSG_SIZE).await.unwrap();
        measured_remaining = measured_remaining.saturating_sub(data.len());
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    bench_result("tcp_read_1k", "tcp", TCP_READ_ITERS, elapsed)
}

/// Echo benchmark: client send + read round-trip, server echoes until all
/// expected bytes are processed.
async fn bench_tcp_echo_roundtrip() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let client_buf = OwnedBuf::from_slice(&[0xABu8; MSG_SIZE]);
    let total_bytes = (TCP_ECHO_ITERS + TCP_ECHO_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Server echo task: reads and echoes until total bytes processed.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match read(server, 0, MSG_SIZE).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => {
                    remaining = remaining.saturating_sub(data.len());
                    let reply = OwnedBuf::from_slice(&data);
                    if send(server, &reply).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(server).await;
    });

    // Warmup.
    let warmup = TCP_ECHO_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send(client, &client_buf).await.unwrap();
        let _ = read(client, 0, MSG_SIZE).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..TCP_ECHO_ITERS {
        send(client, &client_buf).await.unwrap();
        let _ = read(client, 0, MSG_SIZE).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    bench_result("tcp_echo_roundtrip", "tcp", TCP_ECHO_ITERS, elapsed)
}

/// Zero-copy send benchmark.
async fn bench_tcp_send_zc_1k() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let buf = OwnedBuf::from_slice(&[0xABu8; MSG_SIZE]);
    let total_bytes = (TCP_SEND_ZC_ITERS + TCP_SEND_ZC_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Drain task reads until all expected bytes consumed.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match read(server, 0, 65536).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => remaining = remaining.saturating_sub(data.len()),
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(server).await;
    });

    // Warmup.
    let warmup = TCP_SEND_ZC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send_zc(client, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..TCP_SEND_ZC_ITERS {
        send_zc(client, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    bench_result("tcp_send_zc_1k", "tcp", TCP_SEND_ZC_ITERS, elapsed)
}

// ── TCP connection lifecycle benchmarks ──────────────────────────────────────

async fn bench_tcp_connect() -> BenchResult {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");
    let local_addr = listener_local_addr(listener);

    // Warmup.
    let warmup = TCP_CONNECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let t0 = Instant::now();
    for _ in 0..TCP_CONNECT_ITERS {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }
    let elapsed = t0.elapsed();

    let _ = close(listener).await;

    bench_result("tcp_connect", "connection", TCP_CONNECT_ITERS, elapsed)
}

async fn bench_tcp_shutdown() -> BenchResult {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");
    let local_addr = listener_local_addr(listener);

    // Warmup.
    let warmup = TCP_SHUTDOWN_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        shutdown(client, Shutdown::Write).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let t0 = Instant::now();
    for _ in 0..TCP_SHUTDOWN_ITERS {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        shutdown(client, Shutdown::Write).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }
    let elapsed = t0.elapsed();

    let _ = close(listener).await;

    bench_result("tcp_shutdown", "connection", TCP_SHUTDOWN_ITERS, elapsed)
}

async fn bench_tcp_close() -> BenchResult {
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");
    let local_addr = listener_local_addr(listener);

    // Warmup.
    let warmup = TCP_CLOSE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let t0 = Instant::now();
    for _ in 0..TCP_CLOSE_ITERS {
        let client = tcp_connect(local_addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }
    let elapsed = t0.elapsed();

    let _ = close(listener).await;

    bench_result("tcp_close", "connection", TCP_CLOSE_ITERS, elapsed)
}

// ── UDP benchmarks ───────────────────────────────────────────────────────────

async fn bench_udp_send_to_1k() -> BenchResult {
    let sender = udp_bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let receiver = udp_bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let recv_addr = listener_local_addr(receiver);
    let total = UDP_SEND_TO_ITERS + UDP_SEND_TO_ITERS / WARMUP_FRACTION;

    let data = [0xABu8; MSG_SIZE];

    let (done_tx, done_rx) = oneshot::<()>();

    // Drain task receives exactly `total` datagrams.
    spawn(async move {
        for _ in 0..total {
            if recv_from(receiver, 0).await.is_err() {
                break;
            }
        }
        done_tx.send(()).ok();
    });

    // Warmup.
    let warmup = UDP_SEND_TO_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send_to(sender, &data, recv_addr).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..UDP_SEND_TO_ITERS {
        send_to(sender, &data, recv_addr).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(sender).await;
    let _ = close(receiver).await;

    bench_result("udp_send_to_1k", "udp", UDP_SEND_TO_ITERS, elapsed)
}

async fn bench_udp_echo_roundtrip() -> BenchResult {
    let client_sock = udp_bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let server_sock = udp_bind("127.0.0.1:0".parse().unwrap()).await.unwrap();
    let server_addr = listener_local_addr(server_sock);
    let total = UDP_ECHO_ITERS + UDP_ECHO_ITERS / WARMUP_FRACTION;

    let data = [0xABu8; MSG_SIZE];

    let (done_tx, done_rx) = oneshot::<()>();

    // Server echo task: handles exactly `total` datagrams.
    spawn(async move {
        for _ in 0..total {
            match recv_from(server_sock, 0).await {
                Ok((buf, peer)) => {
                    let _ = send_to(server_sock, buf.as_slice(), peer).await;
                }
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
    });

    // Warmup.
    let warmup = UDP_ECHO_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, 0).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..UDP_ECHO_ITERS {
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, 0).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client_sock).await;
    let _ = close(server_sock).await;

    bench_result("udp_echo_roundtrip", "udp", UDP_ECHO_ITERS, elapsed)
}
