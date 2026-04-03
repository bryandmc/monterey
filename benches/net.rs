//! Network benchmark suite for monterey.
//!
//! Covers TCP throughput, UDP datagram, and connection lifecycle operations
//! over loopback. Outputs a formatted table to stdout and structured JSON to
//! `target/bench-net-results.json`.
//!
//! Usage:
//!   cargo bench --bench net

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use monterey::{
    accept, accept_once, acquire_buf, close, oneshot, pipe, read, recv_from, send, send_fixed,
    send_to, send_zc, shutdown, spawn, splice, split, tcp_connect, tcp_listen, udp_bind, FixedFd,
    IoStrategy, OwnedBuf, RingConfig, Runtime, RuntimeConfig, Shutdown, SpliceFlags,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100; // 1% of iteration count

const TCP_CONNECT_ITERS: u64 = 10_000;
const TCP_READ_ITERS: u64 = 100_000;
const TCP_ECHO_ITERS: u64 = 10_000;
const TCP_SHUTDOWN_ITERS: u64 = 10_000;
const TCP_CLOSE_ITERS: u64 = 10_000;

const UDP_SEND_TO_ITERS: u64 = 100_000;
const UDP_ECHO_ITERS: u64 = 10_000;

const MSG_SIZE: usize = 1024;

/// TCP streaming throughput: size → iterations (~100 MB total per size).
const THROUGHPUT_SIZES: &[(usize, u64)] = &[
    (1024, 100_000), // 1 KiB   → ~100 MB
    (4096, 25_000),  // 4 KiB   → ~100 MB
    (16384, 6_000),  // 16 KiB  → ~96 MB
    (65536, 1_500),  // 64 KiB  → ~96 MB
    (262144, 400),   // 256 KiB → ~100 MB
];

/// TCP echo latency sweep sizes and iteration counts.
const LATENCY_SIZES: &[(usize, u64)] = &[
    (64, 50_000),
    (256, 50_000),
    (1024, 50_000),
    (4096, 25_000),
    (16384, 10_000),
    (65536, 5_000),
];

/// UDP echo latency sweep sizes and iteration counts.
const UDP_LATENCY_SIZES: &[(usize, u64)] = &[
    (64, 50_000),
    (256, 50_000),
    (1024, 50_000),
    (4096, 25_000),
    (16384, 10_000),
];

const ACCEPT_ITERS: u64 = 10_000;

/// TCP proxy comparison: manual read+send vs splice, by chunk size.
const PROXY_SIZES: &[(usize, u64)] = &[
    (1024, 50_000),  // 1 KiB
    (4096, 25_000),  // 4 KiB
    (16384, 10_000), // 16 KiB
    (65536, 2_500),  // 64 KiB
];

/// Send vs send_zc comparison sizes and iteration counts.
const SEND_COMPARISON: &[(usize, u64)] = &[
    (256, 100_000),  // 256 B
    (1024, 100_000), // 1 KiB
    (4096, 100_000), // 4 KiB
    (16384, 50_000), // 16 KiB
    (65536, 10_000), // 64 KiB
    (262144, 2_000), // 256 KiB
    (1048576, 500),  // 1 MiB
    (10485760, 50),  // 10 MiB
];

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        ring: RingConfig {
            io_strategy: IoStrategy::LowLatency,
            ..RingConfig::default()
        },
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

    // TCP connection lifecycle.
    results.push(bench_tcp_connect().await);
    results.push(bench_tcp_shutdown().await);
    results.push(bench_tcp_close().await);

    // TCP throughput benchmarks.
    results.push(bench_tcp_read_1k().await);
    results.push(bench_tcp_echo_roundtrip().await);

    // send vs send_zc comparison at multiple message sizes.
    for &(size, iters) in SEND_COMPARISON {
        results.push(bench_tcp_send_generic(size, iters, false).await);
        results.push(bench_tcp_send_generic(size, iters, true).await);
    }

    // UDP benchmarks.
    results.push(bench_udp_send_to_1k().await);
    results.push(bench_udp_echo_roundtrip().await);

    // TCP streaming throughput.
    for &(size, iters) in THROUGHPUT_SIZES {
        results.push(bench_tcp_throughput(size, iters).await);
    }

    // TCP echo latency sweep.
    for &(size, iters) in LATENCY_SIZES {
        results.push(bench_tcp_echo_latency(size, iters).await);
    }

    // UDP echo latency sweep.
    for &(size, iters) in UDP_LATENCY_SIZES {
        results.push(bench_udp_echo_latency(size, iters).await);
    }

    // Accept comparison.
    results.push(bench_accept_single().await);
    results.push(bench_accept_multi().await);

    // TCP proxy comparison: manual read+send vs splice.
    for &(size, iters) in PROXY_SIZES {
        results.push(bench_proxy_manual(size, iters).await);
        results.push(bench_proxy_splice(size, iters).await);
    }

    // Split API: concurrent send+recv.
    results.push(bench_split_concurrent().await);

    // ── Output ───────────────────────────────────────────────────────────
    print_table("monterey network benchmark suite", &results);
    write_json("bench-net-results.json", &results);

    std::process::exit(0);
}

// ── TCP helper: establish a loopback pair ────────────────────────────────────

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 128).await.expect("tcp_listen");

    let client = tcp_connect(addr).await.expect("tcp_connect");
    let (server, _peer) = accept_once(listener).await.expect("accept_once");

    (listener, client, server)
}

/// Find a free TCP port by binding a temporary std socket to port 0.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Find a free UDP port by binding a temporary std socket to port 0.
fn free_udp_port() -> u16 {
    std::net::UdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

// ── TCP throughput benchmarks ────────────────────────────────────────────────

/// Acquire a pool buffer filled with test data. Falls back to
/// `OwnedBuf::from_slice` for sizes exceeding pool buffer capacity.
async fn fill_send_buf(size: usize) -> OwnedBuf {
    let mut buf = acquire_buf().await;
    if size <= buf.capacity() {
        buf.as_mut_slice()[..size].fill(0xAB);
        buf.set_len(size);
        buf
    } else {
        // Return pool buffer before creating a standalone one.
        drop(buf);
        OwnedBuf::from_slice(&vec![0xABu8; size])
    }
}

/// Generic send benchmark: runs either regular send or send_zc at a given
/// message size. Client sends in a hot loop, spawned drain reads until EOF.
async fn bench_tcp_send_generic(size: usize, iters: u64, zero_copy: bool) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;

    let (done_tx, done_rx) = oneshot::<()>();

    // Drain task reads until EOF (triggered by client close after sends).
    spawn(async move {
        loop {
            match read(server, 0).await {
                Ok(data) if data.is_empty() => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(server).await;
    });

    let warmup = iters / WARMUP_FRACTION;

    let elapsed = if zero_copy {
        // send_zc consumes the buffer each iteration. Pool buffers are
        // pre-registered with the kernel, avoiding per-send page pinning.
        for _ in 0..warmup {
            send_zc(client, fill_send_buf(size).await).await.unwrap();
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            send_zc(client, fill_send_buf(size).await).await.unwrap();
        }
        t0.elapsed()
    } else {
        // Regular send copies into the kernel — reuse one buffer's slice.
        let buf = fill_send_buf(size).await;
        for _ in 0..warmup {
            send(client, buf.as_slice()).await.unwrap();
        }
        let t0 = Instant::now();
        for _ in 0..iters {
            send(client, buf.as_slice()).await.unwrap();
        }
        t0.elapsed()
    };

    // Shutdown write side to send FIN → drain reads EOF → signals done.
    shutdown(client, Shutdown::Write).await.unwrap();
    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    let size_label = format_size(size);
    let method = if zero_copy { "send_zc" } else { "send" };
    bench_result_with_throughput(
        &format!("{method}_{size_label}"),
        "tcp_send",
        iters,
        elapsed,
        size,
    )
}

fn format_size(bytes: usize) -> String {
    if bytes >= 1024 && bytes.is_multiple_of(1024) {
        format!("{}k", bytes / 1024)
    } else {
        format!("{}b", bytes)
    }
}

/// Read benchmark: spawned sender writes a known byte count, main task reads
/// the same byte count.
async fn bench_tcp_read_1k() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let send_data = vec![0xABu8; MSG_SIZE];
    let total_bytes = (TCP_READ_ITERS + TCP_READ_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Sender task writes until total bytes sent.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match send(client, &send_data).await {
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
        let data = read(server, 0).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(data.len());
    }

    // Read the measured byte count.
    let measured_bytes = TCP_READ_ITERS as usize * MSG_SIZE;
    let mut measured_remaining = measured_bytes;
    let t0 = Instant::now();
    while measured_remaining > 0 {
        let data = read(server, 0).await.unwrap();
        measured_remaining = measured_remaining.saturating_sub(data.len());
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    bench_result_with_throughput("tcp_read_1k", "tcp", TCP_READ_ITERS, elapsed, MSG_SIZE)
}

/// Echo benchmark: client send + read round-trip, server echoes until all
/// expected bytes are processed.
async fn bench_tcp_echo_roundtrip() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let client_data = [0xABu8; MSG_SIZE];
    let total_bytes = (TCP_ECHO_ITERS + TCP_ECHO_ITERS / WARMUP_FRACTION) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    // Server echo task: reads and echoes until total bytes processed.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match read(server, 0).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => {
                    remaining = remaining.saturating_sub(data.len());
                    if send_fixed(server, &data).await.is_err() {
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
        send(client, &client_data).await.unwrap();
        let _ = read(client, 0).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..TCP_ECHO_ITERS {
        send(client, &client_data).await.unwrap();
        let _ = read(client, 0).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    bench_result_with_throughput(
        "tcp_echo_roundtrip",
        "tcp",
        TCP_ECHO_ITERS,
        elapsed,
        MSG_SIZE,
    )
}

// ── TCP connection lifecycle benchmarks ──────────────────────────────────────

async fn bench_tcp_connect() -> BenchResult {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");

    // Warmup.
    let warmup = TCP_CONNECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let mut rec = LatencyRecorder::with_capacity(TCP_CONNECT_ITERS as usize);
    for _ in 0..TCP_CONNECT_ITERS {
        let t0 = Instant::now();
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(listener).await;

    rec.finish("tcp_connect", "connection", None)
}

async fn bench_tcp_shutdown() -> BenchResult {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");

    // Warmup.
    let warmup = TCP_SHUTDOWN_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        shutdown(client, Shutdown::Write).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let mut rec = LatencyRecorder::with_capacity(TCP_SHUTDOWN_ITERS as usize);
    for _ in 0..TCP_SHUTDOWN_ITERS {
        let t0 = Instant::now();
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        shutdown(client, Shutdown::Write).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(listener).await;

    rec.finish("tcp_shutdown", "connection", None)
}

async fn bench_tcp_close() -> BenchResult {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");

    // Warmup.
    let warmup = TCP_CLOSE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
    }

    let mut rec = LatencyRecorder::with_capacity(TCP_CLOSE_ITERS as usize);
    for _ in 0..TCP_CLOSE_ITERS {
        let t0 = Instant::now();
        let client = tcp_connect(addr).await.unwrap();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(client).await;
        let _ = close(server).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(listener).await;

    rec.finish("tcp_close", "connection", None)
}

// ── UDP benchmarks ───────────────────────────────────────────────────────────

async fn bench_udp_send_to_1k() -> BenchResult {
    let send_port = free_udp_port();
    let recv_port = free_udp_port();
    let send_addr: SocketAddr = format!("127.0.0.1:{send_port}").parse().unwrap();
    let recv_addr: SocketAddr = format!("127.0.0.1:{recv_port}").parse().unwrap();
    let sender = udp_bind(send_addr).await.unwrap();
    let receiver = udp_bind(recv_addr).await.unwrap();
    let total = UDP_SEND_TO_ITERS + UDP_SEND_TO_ITERS / WARMUP_FRACTION;

    let data = [0xABu8; MSG_SIZE];

    let (done_tx, done_rx) = oneshot::<()>();

    // Drain task receives exactly `total` datagrams.
    spawn(async move {
        let mut recv_buf = [0u8; MSG_SIZE];
        for _ in 0..total {
            if recv_from(receiver, &mut recv_buf).await.is_err() {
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

    bench_result_with_throughput(
        "udp_send_to_1k",
        "udp",
        UDP_SEND_TO_ITERS,
        elapsed,
        MSG_SIZE,
    )
}

async fn bench_udp_echo_roundtrip() -> BenchResult {
    let client_port = free_udp_port();
    let server_port = free_udp_port();
    let client_addr: SocketAddr = format!("127.0.0.1:{client_port}").parse().unwrap();
    let server_addr: SocketAddr = format!("127.0.0.1:{server_port}").parse().unwrap();
    let client_sock = udp_bind(client_addr).await.unwrap();
    let server_sock = udp_bind(server_addr).await.unwrap();
    let total = UDP_ECHO_ITERS + UDP_ECHO_ITERS / WARMUP_FRACTION;

    let data = [0xABu8; MSG_SIZE];

    let (done_tx, done_rx) = oneshot::<()>();

    // Server echo task: handles exactly `total` datagrams.
    spawn(async move {
        let mut recv_buf = [0u8; MSG_SIZE];
        for _ in 0..total {
            match recv_from(server_sock, &mut recv_buf).await {
                Ok((n, peer)) => {
                    let _ = send_to(server_sock, &recv_buf[..n], peer).await;
                }
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
    });

    // Warmup.
    let warmup = UDP_ECHO_ITERS / WARMUP_FRACTION;
    let mut client_buf = [0u8; MSG_SIZE];
    for _ in 0..warmup {
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, &mut client_buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..UDP_ECHO_ITERS {
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, &mut client_buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client_sock).await;
    let _ = close(server_sock).await;

    bench_result_with_throughput(
        "udp_echo_roundtrip",
        "udp",
        UDP_ECHO_ITERS,
        elapsed,
        MSG_SIZE,
    )
}

// ── TCP streaming throughput benchmarks ──────────────────────────────────────

/// Sustained streaming throughput: sender and receiver run concurrently,
/// clock measures the receiver's measured loop. Reports ns per chunk.
async fn bench_tcp_throughput(size: usize, iters: u64) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let send_data = vec![0xABu8; size];
    let warmup = iters / WARMUP_FRACTION;

    let (done_tx, done_rx) = oneshot::<()>();

    // Sender task: sends warmup + measured chunks, then shuts down write side.
    spawn(async move {
        for _ in 0..(warmup + iters) {
            if send(client, &send_data).await.is_err() {
                break;
            }
        }
        let _ = shutdown(client, Shutdown::Write).await;
        done_tx.send(()).ok();
        let _ = close(client).await;
    });

    // Receiver: drain warmup bytes.
    let warmup_bytes = warmup as usize * size;
    let mut remaining = warmup_bytes;
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        remaining = remaining.saturating_sub(data.len());
    }

    // Measured receive.
    let measured_bytes = iters as usize * size;
    let mut remaining = measured_bytes;
    let t0 = Instant::now();
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        if data.is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.len());
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    let label = format_size(size);
    bench_result_with_throughput(
        &format!("throughput_{label}"),
        "tcp_throughput",
        iters,
        elapsed,
        size,
    )
}

// ── TCP echo latency sweep ──────────────────────────────────────────────────

/// Ping-pong round-trip latency at a given message size.
async fn bench_tcp_echo_latency(size: usize, iters: u64) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let client_data = vec![0xABu8; size];
    let warmup = iters / WARMUP_FRACTION;
    let total_bytes = (iters + warmup) as usize * size;

    let (done_tx, done_rx) = oneshot::<()>();

    // Echo server: reads and echoes until total bytes processed.
    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match read(server, 0).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => {
                    remaining = remaining.saturating_sub(data.len());
                    if send_fixed(server, &data).await.is_err() {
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
    for _ in 0..warmup {
        send(client, &client_data).await.unwrap();
        let _ = read(client, 0).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(iters as usize);
    for _ in 0..iters {
        let t0 = Instant::now();
        send(client, &client_data).await.unwrap();
        let _ = read(client, 0).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    let label = format_size(size);
    rec.finish(&format!("tcp_rtt_{label}"), "tcp_latency", Some(size))
}

// ── UDP echo latency sweep ──────────────────────────────────────────────────

/// Ping-pong round-trip latency over UDP at a given message size.
async fn bench_udp_echo_latency(size: usize, iters: u64) -> BenchResult {
    let client_port = free_udp_port();
    let server_port = free_udp_port();
    let client_addr: SocketAddr = format!("127.0.0.1:{client_port}").parse().unwrap();
    let server_addr: SocketAddr = format!("127.0.0.1:{server_port}").parse().unwrap();
    let client_sock = udp_bind(client_addr).await.unwrap();
    let server_sock = udp_bind(server_addr).await.unwrap();
    let warmup = iters / WARMUP_FRACTION;
    let total = iters + warmup;

    let data = vec![0xABu8; size];

    let (done_tx, done_rx) = oneshot::<()>();

    // Server echo task: handles exactly `total` datagrams.
    spawn(async move {
        let mut recv_buf = vec![0u8; size];
        for _ in 0..total {
            match recv_from(server_sock, &mut recv_buf).await {
                Ok((n, peer)) => {
                    let _ = send_to(server_sock, &recv_buf[..n], peer).await;
                }
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
    });

    // Warmup.
    let mut client_buf = vec![0u8; size];
    for _ in 0..warmup {
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, &mut client_buf).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(iters as usize);
    for _ in 0..iters {
        let t0 = Instant::now();
        send_to(client_sock, &data, server_addr).await.unwrap();
        let _ = recv_from(client_sock, &mut client_buf).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    done_rx.recv().await.ok();
    let _ = close(client_sock).await;
    let _ = close(server_sock).await;

    let label = format_size(size);
    rec.finish(&format!("udp_rtt_{label}"), "udp_latency", Some(size))
}

// ── Accept benchmarks ───────────────────────────────────────────────────────

/// Single-shot accept in a loop via `accept_once`.
async fn bench_accept_single() -> BenchResult {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");
    let warmup = ACCEPT_ITERS / WARMUP_FRACTION;

    let (done_tx, done_rx) = oneshot::<()>();

    // Connector task: connects then closes each fd.
    spawn(async move {
        for _ in 0..(warmup + ACCEPT_ITERS) {
            let fd = tcp_connect(addr).await.unwrap();
            let _ = close(fd).await;
        }
        done_tx.send(()).ok();
    });

    // Warmup.
    for _ in 0..warmup {
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(server).await;
    }

    let mut rec = LatencyRecorder::with_capacity(ACCEPT_ITERS as usize);
    for _ in 0..ACCEPT_ITERS {
        let t0 = Instant::now();
        let (server, _) = accept_once(listener).await.unwrap();
        let _ = close(server).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    done_rx.recv().await.ok();
    let _ = close(listener).await;

    rec.finish("accept_single", "accept", None)
}

/// Multishot accept via `AcceptStream`.
async fn bench_accept_multi() -> BenchResult {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 1024).await.expect("tcp_listen");
    let warmup = ACCEPT_ITERS / WARMUP_FRACTION;

    let (done_tx, done_rx) = oneshot::<()>();

    // Connector task: connects then closes each fd.
    spawn(async move {
        for _ in 0..(warmup + ACCEPT_ITERS) {
            let fd = tcp_connect(addr).await.unwrap();
            let _ = close(fd).await;
        }
        done_tx.send(()).ok();
    });

    let rec = {
        let mut stream = accept(listener);

        // Warmup.
        for _ in 0..warmup {
            let (server, _) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
                .await
                .unwrap()
                .unwrap();
            let _ = close(server).await;
        }

        let mut rec = LatencyRecorder::with_capacity(ACCEPT_ITERS as usize);
        for _ in 0..ACCEPT_ITERS {
            let t0 = Instant::now();
            let (server, _) = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx))
                .await
                .unwrap()
                .unwrap();
            let _ = close(server).await;
            rec.record(t0.elapsed().as_nanos() as u64);
        }
        rec
        // stream dropped here → cancels multishot accept
    };

    done_rx.recv().await.ok();
    let _ = close(listener).await;

    rec.finish("accept_multi", "accept", None)
}

// ── TCP proxy benchmarks ────────────────────────────────────────────────────

/// Manual proxy: read from one socket into userspace, then send to the other.
async fn bench_proxy_manual(size: usize, iters: u64) -> BenchResult {
    let (l1, client, proxy_in) = loopback_pair().await;
    let (l2, proxy_out, server) = loopback_pair().await;
    let warmup = iters / WARMUP_FRACTION;

    let (sender_done_tx, sender_done_rx) = oneshot::<()>();
    let (proxy_done_tx, proxy_done_rx) = oneshot::<()>();

    // Sender: pushes warmup + measured chunks, then shuts down.
    let send_data = vec![0xABu8; size];
    spawn(async move {
        for _ in 0..(warmup + iters) {
            if send(client, &send_data).await.is_err() {
                break;
            }
        }
        let _ = shutdown(client, Shutdown::Write).await;
        sender_done_tx.send(()).ok();
        let _ = close(client).await;
    });

    // Manual proxy: read → send_fixed loop until EOF.
    spawn(async move {
        loop {
            match read(proxy_in, 0).await {
                Ok(data) if data.is_empty() => break,
                Ok(data) => {
                    if send_fixed(proxy_out, &data).await.is_err() {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        let _ = shutdown(proxy_out, Shutdown::Write).await;
        proxy_done_tx.send(()).ok();
        let _ = close(proxy_in).await;
        let _ = close(proxy_out).await;
    });

    // Receiver: drain warmup bytes.
    let warmup_bytes = warmup as usize * size;
    let mut remaining = warmup_bytes;
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        if data.is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.len());
    }

    // Measured receive.
    let measured_bytes = iters as usize * size;
    let mut remaining = measured_bytes;
    let t0 = Instant::now();
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        if data.is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.len());
    }
    let elapsed = t0.elapsed();

    sender_done_rx.recv().await.ok();
    proxy_done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(l1).await;
    let _ = close(l2).await;

    let label = format_size(size);
    bench_result_with_throughput(
        &format!("proxy_manual_{label}"),
        "proxy",
        iters,
        elapsed,
        size,
    )
}

/// Splice proxy: zero-copy forward via kernel pipe, no userspace buffer.
async fn bench_proxy_splice(size: usize, iters: u64) -> BenchResult {
    let (l1, client, proxy_in) = loopback_pair().await;
    let (l2, proxy_out, server) = loopback_pair().await;
    let warmup = iters / WARMUP_FRACTION;

    let (sender_done_tx, sender_done_rx) = oneshot::<()>();
    let (proxy_done_tx, proxy_done_rx) = oneshot::<()>();

    // Sender: pushes warmup + measured chunks, then shuts down.
    let send_data = vec![0xABu8; size];
    spawn(async move {
        for _ in 0..(warmup + iters) {
            if send(client, &send_data).await.is_err() {
                break;
            }
        }
        let _ = shutdown(client, Shutdown::Write).await;
        sender_done_tx.send(()).ok();
        let _ = close(client).await;
    });

    // Splice proxy: socket → pipe → socket, no userspace copy.
    spawn(async move {
        let (pipe_r, pipe_w) = pipe().await.expect("pipe");
        let flags = SpliceFlags::default();
        loop {
            let n = match splice(proxy_in, None, pipe_w, None, size, flags).await {
                Ok(0) => break,
                Ok(n) => n,
                Err(_) => break,
            };
            let mut remaining = n;
            while remaining > 0 {
                match splice(pipe_r, None, proxy_out, None, remaining, flags).await {
                    Ok(0) => break,
                    Ok(written) => remaining -= written,
                    Err(_) => break,
                }
            }
        }
        let _ = shutdown(proxy_out, Shutdown::Write).await;
        proxy_done_tx.send(()).ok();
        let _ = close(proxy_in).await;
        let _ = close(proxy_out).await;
        let _ = close(pipe_r).await;
        let _ = close(pipe_w).await;
    });

    // Receiver: drain warmup bytes.
    let warmup_bytes = warmup as usize * size;
    let mut remaining = warmup_bytes;
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        if data.is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.len());
    }

    // Measured receive.
    let measured_bytes = iters as usize * size;
    let mut remaining = measured_bytes;
    let t0 = Instant::now();
    while remaining > 0 {
        let data = read(server, 0).await.unwrap();
        if data.is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.len());
    }
    let elapsed = t0.elapsed();

    sender_done_rx.recv().await.ok();
    proxy_done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(l1).await;
    let _ = close(l2).await;

    let label = format_size(size);
    bench_result_with_throughput(
        &format!("proxy_splice_{label}"),
        "proxy",
        iters,
        elapsed,
        size,
    )
}

// ── Split API benchmark ─────────────────────────────────────────────────────

const SPLIT_ITERS: u64 = 100_000;
const SPLIT_MSG_SIZE: usize = 1024;

/// Benchmark concurrent send+recv via split() on the same fd.
///
/// Server splits the accepted fd. A recv task drains incoming data while
/// the main flow sends responses. Measures combined throughput.
async fn bench_split_concurrent() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;

    let (tx, rx) = split(server);

    let payload = vec![0u8; SPLIT_MSG_SIZE];

    // Recv task: drain all data from the client.
    let recv_task = spawn(async move {
        let mut stream = rx.recv(0);
        let mut total = 0u64;
        while let Some(Ok(buf)) = stream.next().await {
            total += buf.as_slice().len() as u64;
        }
        total
    });

    // Client sender task: blast data to the server.
    let (done_tx, done_rx) = oneshot::<()>();
    let client_payload = payload.clone();
    spawn(async move {
        for _ in 0..SPLIT_ITERS {
            send(client, &client_payload).await.unwrap();
        }
        // Close to signal EOF to server recv.
        let _ = close(client).await;
        let _ = done_tx.send(());
    });

    // Warmup: let the pipeline fill.
    monterey::yield_now().await;

    // Measure: server sends responses concurrently with recv drainer.
    let start = Instant::now();
    for _ in 0..SPLIT_ITERS {
        tx.send(&payload).await.unwrap();
    }
    let elapsed = start.elapsed();

    // Wait for client to finish.
    done_rx.recv().await.ok();

    // Drop send half, wait for recv to see EOF.
    drop(tx);
    let _recv_bytes = recv_task.await;

    let _ = close(listener).await;

    bench_result_with_throughput(
        "split_send_recv",
        "split",
        SPLIT_ITERS,
        elapsed,
        SPLIT_MSG_SIZE,
    )
}
