//! SQPOLL comparison benchmark suite for monterey.
//!
//! Runs the same network and disk workloads under default mode and SQPOLL mode,
//! comparing latency and throughput. Each mode runs in its own short-lived
//! runtime within the same process.
//!
//! SQPOLL dedicates a kernel thread to poll the SQ ring, eliminating
//! `io_uring_enter()` syscalls on the submission path.
//!
//! Usage:
//!   cargo bench --bench sqpoll

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use monterey::{
    accept_once, close, fsync, oneshot, open, pipe, read_buf, send, send_fixed, shutdown, sleep,
    spawn, submit_sqe, tcp_connect, tcp_listen, try_acquire_buf, waiting_pool, write_buf_n,
    FixedFd, OpenFlags, RingConfig, Runtime, RuntimeConfig, Shutdown, SqPollConfig, DEFAULT_POOL,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100;

// Network workloads.
const ECHO_ITERS: u64 = 50_000;
const SEND_ITERS: u64 = 100_000;
const MSG_SIZE: usize = 1024;

const NET_THROUGHPUT_SIZES: &[(usize, u64)] = &[
    (1024, 100_000),
    (4096, 25_000),
    (16384, 6_000),
    (65536, 1_500),
];

// Disk workloads.
const DISK_READ_ITERS: u64 = 100_000;
const DISK_WRITE_ITERS: u64 = 100_000;
const DISK_FSYNC_ITERS: u64 = 1_000;
const DISK_BUF_SIZE: usize = 4096;

// Concurrent disk workloads.
const DISK_CONC: u64 = 64;
const DISK_CONC_ITERS_PER_TASK: u64 = 4_000;

// Random disk workloads.
const DISK_RANDOM_FILE_SIZE: usize = 64 * 1024 * 1024; // 64 MiB
const DISK_RANDOM_READ_ITERS: u64 = 100_000;
const DISK_RANDOM_WRITE_ITERS: u64 = 100_000;
const DISK_RANDOM_CONC: u64 = 64;
const DISK_RANDOM_CONC_ITERS_PER_TASK: u64 = 4_000;

// Task throughput workloads.
const TASK_SEQUENTIAL_ITERS: u64 = 1_000_000;
const TASK_BATCH_ITERS: u64 = 1_000_000;
const TASK_BATCH_SIZE: u64 = 1_000;
const TASK_IO_ITERS: u64 = 100_000;
const TASK_IO_BATCH_ITERS: u64 = 100_000;
const TASK_IO_BATCH_SIZE: u64 = 100;

// Concurrent network workloads.
const NET_CONC: u64 = 32;
const NET_CONC_ECHO_ITERS_PER_CONN: u64 = 1_000;
const NET_CONC_SEND_ITERS_PER_CONN: u64 = 3_000;

// Timer workloads.
const TIMER_SERIAL_ITERS: u64 = 10_000;
const TIMER_CONC: u64 = 64;
const TIMER_CONC_ITERS_PER_TASK: u64 = 500;
const TIMER_SLEEP_US: u64 = 50;

include!("bench_util.rs");

// ── Network helpers (duplicated from net.rs — bench binaries are standalone) ──

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 128).await.expect("tcp_listen");

    let client = tcp_connect(addr).await.expect("tcp_connect");
    let (server, _peer) = accept_once(listener).await.expect("accept_once");

    (listener, client, server)
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn format_size(bytes: usize) -> String {
    if bytes >= 1024 && bytes.is_multiple_of(1024) {
        format!("{}k", bytes / 1024)
    } else {
        format!("{}b", bytes)
    }
}

// ── PRNG helpers ─────────────────────────────────────────────────────────────

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn random_offset(state: &mut u64, file_size: usize) -> u64 {
    let pages = file_size / DISK_BUF_SIZE;
    let page = (xorshift64(state) as usize) % pages;
    (page * DISK_BUF_SIZE) as u64
}

// ── Disk helpers ─────────────────────────────────────────────────────────────

/// Buffered write via raw SQE.
async fn do_buffered_write(fd: FixedFd, data: &[u8]) -> std::io::Result<()> {
    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fixed(fd.index()),
        data.as_ptr(),
        data.len() as u32,
    )
    .offset(0)
    .build();
    submit_sqe(sqe).await?;
    Ok(())
}

/// Buffered write at an explicit offset.
async fn do_buffered_write_at(fd: FixedFd, data: &[u8], offset: u64) -> std::io::Result<()> {
    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fixed(fd.index()),
        data.as_ptr(),
        data.len() as u32,
    )
    .offset(offset)
    .build();
    submit_sqe(sqe).await?;
    Ok(())
}

/// Pre-fill a file to `size` bytes in 1 MiB chunks.
async fn prefill_file(fd: FixedFd, size: usize) {
    const CHUNK: usize = 1024 * 1024;
    let data = vec![0xABu8; CHUNK];
    let mut offset = 0u64;
    while (offset as usize) < size {
        let len = CHUNK.min(size - offset as usize);
        do_buffered_write_at(fd, &data[..len], offset)
            .await
            .expect("prefill");
        offset += len as u64;
    }
}

// ── Network workloads ────────────────────────────────────────────────────────

/// TCP echo ping-pong round-trip at MSG_SIZE.
async fn bench_echo(prefix: &str) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let client_data = [0xABu8; MSG_SIZE];
    let warmup = ECHO_ITERS / WARMUP_FRACTION;
    let total_bytes = (ECHO_ITERS + warmup) as usize * MSG_SIZE;

    let (done_tx, done_rx) = oneshot::<()>();

    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
            match read_buf(server, 0, buf).await {
                Ok(data) if data.as_slice().is_empty() => break,
                Ok(data) => {
                    remaining = remaining.saturating_sub(data.as_slice().len());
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

    for _ in 0..warmup {
        send(client, &client_data).await.unwrap();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(client, 0, buf).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(ECHO_ITERS as usize);
    for _ in 0..ECHO_ITERS {
        let t0 = Instant::now();
        send(client, &client_data).await.unwrap();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(client, 0, buf).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    rec.finish(
        &format!("{prefix}_echo_1k"),
        "sqpoll_net_echo",
        Some(MSG_SIZE),
    )
}

/// Fire-and-forget TCP sends at MSG_SIZE.
async fn bench_send(prefix: &str) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let send_data = [0xABu8; MSG_SIZE];

    let (done_tx, done_rx) = oneshot::<()>();

    spawn(async move {
        loop {
            let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
            match read_buf(server, 0, buf).await {
                Ok(data) if data.as_slice().is_empty() => break,
                Ok(_) => {}
                Err(_) => break,
            }
        }
        done_tx.send(()).ok();
        let _ = close(server).await;
    });

    let warmup = SEND_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        send(client, &send_data).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(SEND_ITERS as usize);
    for _ in 0..SEND_ITERS {
        let t0 = Instant::now();
        send(client, &send_data).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    shutdown(client, Shutdown::Write).await.unwrap();
    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(listener).await;

    rec.finish(
        &format!("{prefix}_send_1k"),
        "sqpoll_net_send",
        Some(MSG_SIZE),
    )
}

/// Sustained TCP streaming throughput: concurrent sender/receiver.
async fn bench_throughput(prefix: &str, size: usize, iters: u64) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let send_data = vec![0xABu8; size];
    let warmup = iters / WARMUP_FRACTION;

    let (done_tx, done_rx) = oneshot::<()>();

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

    // Drain warmup bytes.
    let warmup_bytes = warmup as usize * size;
    let mut remaining = warmup_bytes;
    while remaining > 0 {
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let data = read_buf(server, 0, buf).await.unwrap();
        remaining = remaining.saturating_sub(data.as_slice().len());
    }

    // Measured receive.
    let measured_bytes = iters as usize * size;
    let mut remaining = measured_bytes;
    let t0 = Instant::now();
    while remaining > 0 {
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let data = read_buf(server, 0, buf).await.unwrap();
        if data.as_slice().is_empty() {
            break;
        }
        remaining = remaining.saturating_sub(data.as_slice().len());
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    let label = format_size(size);
    bench_result_with_throughput(
        &format!("{prefix}_thru_{label}"),
        "sqpoll_net_thru",
        iters,
        elapsed,
        size,
    )
}

// ── Concurrent network workloads ─────────────────────────────────────────────

/// 32 concurrent TCP connections, each doing echo ping-pong at MSG_SIZE.
///
/// With SQPOLL, the kernel thread picks up SQEs (send/recv) from shared memory
/// as tasks submit them — no io_uring_enter() syscall required.  This pipeline
/// effect lets the kernel process one connection's I/O while the user thread
/// runs tasks for other connections.
async fn bench_concurrent_echo(prefix: &str) -> BenchResult {
    let conns = NET_CONC;
    let iters = NET_CONC_ECHO_ITERS_PER_CONN;
    let total = conns * iters;

    let mut listeners = Vec::new();
    let mut clients = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..conns {
        let (l, c, s) = loopback_pair().await;
        listeners.push(l);
        clients.push(c);
        servers.push(s);
    }

    // Spawn server echo tasks — each reads until EOF.
    let server_handles: Vec<_> = servers
        .into_iter()
        .map(|server| {
            spawn(async move {
                loop {
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    match read_buf(server, 0, buf).await {
                        Ok(data) if data.as_slice().is_empty() => break,
                        Ok(data) => {
                            if send_fixed(server, &data).await.is_err() {
                                break;
                            }
                        }
                        Err(_) => break,
                    }
                }
                let _ = close(server).await;
            })
        })
        .collect();

    // Warmup: one echo per connection.
    for &client in &clients {
        send(client, &[0xABu8; MSG_SIZE]).await.unwrap();
        let rbuf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(client, 0, rbuf).await.unwrap();
    }

    // Measured: spawn N tasks, each doing M echo iterations.
    let t0 = Instant::now();
    let client_handles: Vec<_> = clients
        .iter()
        .map(|&client| {
            spawn(async move {
                let send_data = [0xABu8; MSG_SIZE];
                for _ in 0..iters {
                    send(client, &send_data).await.unwrap();
                    let rbuf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    let _ = read_buf(client, 0, rbuf).await.unwrap();
                }
            })
        })
        .collect();
    for h in client_handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    // Shutdown.
    for &client in &clients {
        let _ = shutdown(client, Shutdown::Write).await;
    }
    for h in server_handles {
        h.await;
    }
    for &client in &clients {
        let _ = close(client).await;
    }
    for &listener in &listeners {
        let _ = close(listener).await;
    }

    bench_result_with_throughput(
        &format!("{prefix}_conc_echo_1k"),
        "sqpoll_net_conc",
        total,
        elapsed,
        MSG_SIZE,
    )
}

/// 32 concurrent TCP connections, each doing fire-and-forget sends at MSG_SIZE.
async fn bench_concurrent_send(prefix: &str) -> BenchResult {
    let conns = NET_CONC;
    let iters = NET_CONC_SEND_ITERS_PER_CONN;
    let total = conns * iters;

    let mut listeners = Vec::new();
    let mut clients = Vec::new();
    let mut servers = Vec::new();
    for _ in 0..conns {
        let (l, c, s) = loopback_pair().await;
        listeners.push(l);
        clients.push(c);
        servers.push(s);
    }

    // Spawn drain tasks on server side.
    let drain_handles: Vec<_> = servers
        .into_iter()
        .map(|server| {
            spawn(async move {
                loop {
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    match read_buf(server, 0, buf).await {
                        Ok(data) if data.as_slice().is_empty() => break,
                        Ok(_) => {}
                        Err(_) => break,
                    }
                }
                let _ = close(server).await;
            })
        })
        .collect();

    // Warmup.
    for &client in &clients {
        send(client, &[0xABu8; MSG_SIZE]).await.unwrap();
    }

    // Measured.
    let t0 = Instant::now();
    let sender_handles: Vec<_> = clients
        .iter()
        .map(|&client| {
            spawn(async move {
                let data = [0xABu8; MSG_SIZE];
                for _ in 0..iters {
                    send(client, &data).await.unwrap();
                }
            })
        })
        .collect();
    for h in sender_handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    for &client in &clients {
        let _ = shutdown(client, Shutdown::Write).await;
    }
    for h in drain_handles {
        h.await;
    }
    for &client in &clients {
        let _ = close(client).await;
    }
    for &listener in &listeners {
        let _ = close(listener).await;
    }

    bench_result_with_throughput(
        &format!("{prefix}_conc_send_1k"),
        "sqpoll_net_conc",
        total,
        elapsed,
        MSG_SIZE,
    )
}

// ── Timer workloads ──────────────────────────────────────────────────────────

/// Serial sleep: one task doing repeated short sleeps.
/// Measures io_uring timeout overhead per operation.
async fn bench_timer_serial(prefix: &str) -> BenchResult {
    let dur = Duration::from_micros(TIMER_SLEEP_US);
    let warmup = TIMER_SERIAL_ITERS / WARMUP_FRACTION;

    for _ in 0..warmup {
        sleep(dur).await;
    }

    let mut rec = LatencyRecorder::with_capacity(TIMER_SERIAL_ITERS as usize);
    for _ in 0..TIMER_SERIAL_ITERS {
        let t0 = Instant::now();
        sleep(dur).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    rec.finish(&format!("{prefix}_timer"), "sqpoll_timer", None)
}

/// 64 concurrent tasks, each doing repeated short sleeps.
/// Tests timer submission throughput under concurrency — SQPOLL can submit
/// timeout SQEs without io_uring_enter() while the user thread runs other tasks.
async fn bench_concurrent_timer(prefix: &str) -> BenchResult {
    let total = TIMER_CONC * TIMER_CONC_ITERS_PER_TASK;
    let dur = Duration::from_micros(TIMER_SLEEP_US);

    // Warmup: one batch.
    {
        let handles: Vec<_> = (0..TIMER_CONC)
            .map(|_| {
                spawn(async move {
                    sleep(dur).await;
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..TIMER_CONC)
        .map(|_| {
            spawn(async move {
                for _ in 0..TIMER_CONC_ITERS_PER_TASK {
                    sleep(dur).await;
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    bench_result(
        &format!("{prefix}_timer_conc"),
        "sqpoll_timer_conc",
        total,
        elapsed,
    )
}

// ── Disk workloads ───────────────────────────────────────────────────────────

/// Buffered 4 KiB reads from a pre-filled file.
async fn bench_disk_read(prefix: &str, bench_dir: &Path) -> BenchResult {
    let path = bench_dir.join(format!("{prefix}_read"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open read file");

    // Pre-fill with 4 KiB.
    let data = vec![0xABu8; DISK_BUF_SIZE];
    do_buffered_write(fd, &data)
        .await
        .expect("pre-fill read file");

    let warmup = DISK_READ_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, 0, buf).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(DISK_READ_ITERS as usize);
    for _ in 0..DISK_READ_ITERS {
        let t0 = Instant::now();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, 0, buf).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    rec.finish(
        &format!("{prefix}_read_4k"),
        "sqpoll_disk_read",
        Some(DISK_BUF_SIZE),
    )
}

/// 4 KiB writes to a file using WRITE_FIXED (registered buffer).
async fn bench_disk_write(prefix: &str, bench_dir: &Path) -> BenchResult {
    let path = bench_dir.join(format!("{prefix}_write"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open write file");

    let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
    buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);

    let warmup = DISK_WRITE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(DISK_WRITE_ITERS as usize);
    for _ in 0..DISK_WRITE_ITERS {
        let t0 = Instant::now();
        write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    rec.finish(
        &format!("{prefix}_write_4k"),
        "sqpoll_disk_write",
        Some(DISK_BUF_SIZE),
    )
}

/// WRITE_FIXED 4 KiB + fsync in a loop.
async fn bench_disk_fsync(prefix: &str, bench_dir: &Path) -> BenchResult {
    let path = bench_dir.join(format!("{prefix}_fsync"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open fsync file");

    let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
    buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);

    let warmup = DISK_FSYNC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
        fsync(fd).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(DISK_FSYNC_ITERS as usize);
    for _ in 0..DISK_FSYNC_ITERS {
        let t0 = Instant::now();
        write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
        fsync(fd).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    rec.finish(
        &format!("{prefix}_fsync_4k"),
        "sqpoll_disk_fsync",
        Some(DISK_BUF_SIZE),
    )
}

// ── Concurrent disk workloads ─────────────────────────────────────────────────

/// 64 concurrent tasks each doing buffered 4 KiB reads from page cache.
///
/// With SQPOLL, the kernel thread picks up SQEs from shared memory as soon as
/// tasks push them — no io_uring_enter() syscall required.  In default mode,
/// SQEs are only submitted to the kernel during the explicit submit() call
/// at the end of each event-loop turn.  The SQPOLL pipeline effect — kernel
/// processing SQEs concurrently while the user thread runs more tasks — is
/// what makes SQPOLL faster for concurrent I/O.
async fn bench_concurrent_read(prefix: &str, bench_dir: &Path) -> BenchResult {
    let total = DISK_CONC * DISK_CONC_ITERS_PER_TASK;
    let path = bench_dir.join(format!("{prefix}_conc_read"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open concurrent read file");

    // Pre-fill with enough data so each task reads a distinct 4 KiB block.
    let file_size = DISK_CONC as usize * DISK_BUF_SIZE;
    let data = vec![0xABu8; file_size];
    do_buffered_write(fd, &data)
        .await
        .expect("pre-fill concurrent read file");

    // Warmup: one batch of concurrent reads.
    {
        let handles: Vec<_> = (0..DISK_CONC)
            .map(|i| {
                let offset = (i as usize * DISK_BUF_SIZE) as u64;
                spawn(async move {
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    let _ = read_buf(fd, offset, buf).await.unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..DISK_CONC)
        .map(|i| {
            let offset = (i as usize * DISK_BUF_SIZE) as u64;
            spawn(async move {
                for _ in 0..DISK_CONC_ITERS_PER_TASK {
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    let _ = read_buf(fd, offset, buf).await.unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    bench_result_with_throughput(
        &format!("{prefix}_conc_read_4k"),
        "sqpoll_disk_conc",
        total,
        elapsed,
        DISK_BUF_SIZE,
    )
}

/// 64 concurrent tasks each doing 4 KiB WRITE_FIXED.
async fn bench_concurrent_write(prefix: &str, bench_dir: &Path) -> BenchResult {
    let total = DISK_CONC * DISK_CONC_ITERS_PER_TASK;
    let path = bench_dir.join(format!("{prefix}_conc_write"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open concurrent write file");

    // Warmup.
    {
        let handles: Vec<_> = (0..DISK_CONC)
            .map(|_| {
                spawn(async move {
                    let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);
                    write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
                        .await
                        .unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..DISK_CONC)
        .map(|_| {
            spawn(async move {
                let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);
                for _ in 0..DISK_CONC_ITERS_PER_TASK {
                    write_buf_n(fd, 0, &buf, DISK_BUF_SIZE as u32)
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    bench_result_with_throughput(
        &format!("{prefix}_conc_write_4k"),
        "sqpoll_disk_conc",
        total,
        elapsed,
        DISK_BUF_SIZE,
    )
}

// ── Random disk workloads ─────────────────────────────────────────────────────

/// Serial random 4 KiB reads across a 64 MiB file.
async fn bench_random_read(prefix: &str, bench_dir: &Path) -> BenchResult {
    let path = bench_dir.join(format!("{prefix}_rand_read"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open random read file");

    prefill_file(fd, DISK_RANDOM_FILE_SIZE).await;

    let warmup = DISK_RANDOM_READ_ITERS / WARMUP_FRACTION;
    let mut rng = 0xDEAD_BEEF_CAFE_BABEu64;
    for _ in 0..warmup {
        let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, off, buf).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(DISK_RANDOM_READ_ITERS as usize);
    for _ in 0..DISK_RANDOM_READ_ITERS {
        let t0 = Instant::now();
        let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, off, buf).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    rec.finish(
        &format!("{prefix}_rand_read_4k"),
        "sqpoll_disk_rand",
        Some(DISK_BUF_SIZE),
    )
}

/// Serial random 4 KiB writes across a 64 MiB file using WRITE_FIXED.
async fn bench_random_write(prefix: &str, bench_dir: &Path) -> BenchResult {
    let path = bench_dir.join(format!("{prefix}_rand_write"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open random write file");

    prefill_file(fd, DISK_RANDOM_FILE_SIZE).await;

    let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
    buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);

    let warmup = DISK_RANDOM_WRITE_ITERS / WARMUP_FRACTION;
    let mut rng = 0xDEAD_BEEF_CAFE_BABEu64;
    for _ in 0..warmup {
        let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
        write_buf_n(fd, off, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(DISK_RANDOM_WRITE_ITERS as usize);
    for _ in 0..DISK_RANDOM_WRITE_ITERS {
        let t0 = Instant::now();
        let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
        write_buf_n(fd, off, &buf, DISK_BUF_SIZE as u32)
            .await
            .unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    rec.finish(
        &format!("{prefix}_rand_write_4k"),
        "sqpoll_disk_rand",
        Some(DISK_BUF_SIZE),
    )
}

/// 64 concurrent tasks each doing random 4 KiB reads across a 64 MiB file.
async fn bench_concurrent_random_read(prefix: &str, bench_dir: &Path) -> BenchResult {
    let total = DISK_RANDOM_CONC * DISK_RANDOM_CONC_ITERS_PER_TASK;
    let path = bench_dir.join(format!("{prefix}_conc_rand_read"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open concurrent random read file");

    prefill_file(fd, DISK_RANDOM_FILE_SIZE).await;

    // Warmup: one batch.
    {
        let handles: Vec<_> = (0..DISK_RANDOM_CONC)
            .map(|i| {
                spawn(async move {
                    let mut rng = 0xDEAD_0000u64 + i;
                    let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    let _ = read_buf(fd, off, buf).await.unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..DISK_RANDOM_CONC)
        .map(|i| {
            spawn(async move {
                let mut rng = 0xCAFE_0000u64 + i;
                for _ in 0..DISK_RANDOM_CONC_ITERS_PER_TASK {
                    let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
                    let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    let _ = read_buf(fd, off, buf).await.unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    bench_result_with_throughput(
        &format!("{prefix}_conc_rand_read_4k"),
        "sqpoll_disk_rand_conc",
        total,
        elapsed,
        DISK_BUF_SIZE,
    )
}

/// 64 concurrent tasks each doing random 4 KiB WRITE_FIXED across a 64 MiB file.
async fn bench_concurrent_random_write(prefix: &str, bench_dir: &Path) -> BenchResult {
    let total = DISK_RANDOM_CONC * DISK_RANDOM_CONC_ITERS_PER_TASK;
    let path = bench_dir.join(format!("{prefix}_conc_rand_write"));
    let fd = open(
        &path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open concurrent random write file");

    prefill_file(fd, DISK_RANDOM_FILE_SIZE).await;

    // Warmup.
    {
        let handles: Vec<_> = (0..DISK_RANDOM_CONC)
            .map(|i| {
                spawn(async move {
                    let mut rng = 0xDEAD_0000u64 + i;
                    let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
                    let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                    buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);
                    write_buf_n(fd, off, &buf, DISK_BUF_SIZE as u32)
                        .await
                        .unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..DISK_RANDOM_CONC)
        .map(|i| {
            spawn(async move {
                let mut rng = 0xCAFE_0000u64 + i;
                let mut buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
                buf.as_mut_slice()[..DISK_BUF_SIZE].fill(0xAB);
                for _ in 0..DISK_RANDOM_CONC_ITERS_PER_TASK {
                    let off = random_offset(&mut rng, DISK_RANDOM_FILE_SIZE);
                    write_buf_n(fd, off, &buf, DISK_BUF_SIZE as u32)
                        .await
                        .unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    let _ = close(fd).await;
    let _ = std::fs::remove_file(&path);

    bench_result_with_throughput(
        &format!("{prefix}_conc_rand_write_4k"),
        "sqpoll_disk_rand_conc",
        total,
        elapsed,
        DISK_BUF_SIZE,
    )
}

// ── Task throughput workloads ─────────────────────────────────────────────────

/// Spawn + await one task at a time. Pure executor overhead baseline.
async fn bench_task_sequential(prefix: &str) -> BenchResult {
    let warmup = TASK_SEQUENTIAL_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        spawn(async {}).await;
    }

    let t0 = Instant::now();
    for _ in 0..TASK_SEQUENTIAL_ITERS {
        spawn(async {}).await;
    }
    bench_result(
        &format!("{prefix}_seq"),
        "sqpoll_task_spawn",
        TASK_SEQUENTIAL_ITERS,
        t0.elapsed(),
    )
}

/// Spawn N tasks in a batch, then await all. Scheduler pressure test.
async fn bench_task_batch(prefix: &str) -> BenchResult {
    let batches = TASK_BATCH_ITERS / TASK_BATCH_SIZE;

    // Warmup.
    let handles: Vec<_> = (0..TASK_BATCH_SIZE).map(|_| spawn(async {})).collect();
    for h in handles {
        h.await;
    }

    let t0 = Instant::now();
    for _ in 0..batches {
        let handles: Vec<_> = (0..TASK_BATCH_SIZE).map(|_| spawn(async {})).collect();
        for h in handles {
            h.await;
        }
    }
    let total = batches * TASK_BATCH_SIZE;
    bench_result(
        &format!("{prefix}_batch"),
        "sqpoll_task_spawn",
        total,
        t0.elapsed(),
    )
}

/// Each task does a pipe write + read. Measures I/O-per-task throughput where
/// SQPOLL should help by eliminating io_uring_enter() on each SQE submission.
async fn bench_task_io(prefix: &str) -> BenchResult {
    let (pipe_r, pipe_w) = pipe().await.expect("pipe");
    let warmup = TASK_IO_ITERS / WARMUP_FRACTION;

    for _ in 0..warmup {
        do_buffered_pipe_write(pipe_w, &[0xABu8; 64]).await.unwrap();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(pipe_r, 0, buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..TASK_IO_ITERS {
        do_buffered_pipe_write(pipe_w, &[0xABu8; 64]).await.unwrap();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(pipe_r, 0, buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    let _ = close(pipe_r).await;
    let _ = close(pipe_w).await;

    bench_result(
        &format!("{prefix}_io_pipe"),
        "sqpoll_task_io",
        TASK_IO_ITERS,
        elapsed,
    )
}

/// Spawn many concurrent I/O tasks, each doing a pipe write+read.
/// Tests SQE submission throughput under concurrent task pressure.
async fn bench_task_io_batch(prefix: &str) -> BenchResult {
    let (pipe_r, pipe_w) = pipe().await.expect("pipe");
    let batches = TASK_IO_BATCH_ITERS / TASK_IO_BATCH_SIZE;
    let bytes_per_batch = TASK_IO_BATCH_SIZE as usize * 64;

    // Warmup: one batch.
    {
        let handles: Vec<_> = (0..TASK_IO_BATCH_SIZE)
            .map(|_| {
                spawn(async move {
                    do_buffered_pipe_write(pipe_w, &[0xABu8; 64]).await.unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
        drain_pipe(pipe_r, bytes_per_batch).await;
    }

    let t0 = Instant::now();
    for _ in 0..batches {
        let handles: Vec<_> = (0..TASK_IO_BATCH_SIZE)
            .map(|_| {
                spawn(async move {
                    do_buffered_pipe_write(pipe_w, &[0xABu8; 64]).await.unwrap();
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
        drain_pipe(pipe_r, bytes_per_batch).await;
    }
    let elapsed = t0.elapsed();
    let total = batches * TASK_IO_BATCH_SIZE;

    let _ = close(pipe_r).await;
    let _ = close(pipe_w).await;

    bench_result(
        &format!("{prefix}_io_batch"),
        "sqpoll_task_io",
        total,
        elapsed,
    )
}

/// Drain exactly `total_bytes` from a pipe. A single read may return all
/// available data, so we loop on bytes rather than assuming one-read-per-write.
async fn drain_pipe(fd: FixedFd, total_bytes: usize) {
    let mut remaining = total_bytes;
    while remaining > 0 {
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let data = read_buf(fd, 0, buf).await.expect("drain_pipe read");
        remaining -= data.as_slice().len();
    }
}

/// Buffered write to a pipe fd (no file offset).
async fn do_buffered_pipe_write(fd: FixedFd, data: &[u8]) -> std::io::Result<()> {
    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fixed(fd.index()),
        data.as_ptr(),
        data.len() as u32,
    )
    .build();
    submit_sqe(sqe).await?;
    Ok(())
}

// ── Orchestration ────────────────────────────────────────────────────────────

/// Run all workloads and return the collected results.
async fn run_all_workloads(prefix: &str, bench_dir: &Path) -> Vec<BenchResult> {
    let mut results = Vec::new();

    // Network workloads.
    results.push(bench_echo(prefix).await);
    results.push(bench_send(prefix).await);

    for &(size, iters) in NET_THROUGHPUT_SIZES {
        results.push(bench_throughput(prefix, size, iters).await);
    }

    // Network workloads (concurrent).
    results.push(bench_concurrent_echo(prefix).await);
    results.push(bench_concurrent_send(prefix).await);

    // Timer workloads.
    results.push(bench_timer_serial(prefix).await);
    results.push(bench_concurrent_timer(prefix).await);

    // Disk workloads (serial).
    results.push(bench_disk_read(prefix, bench_dir).await);
    results.push(bench_disk_write(prefix, bench_dir).await);
    results.push(bench_disk_fsync(prefix, bench_dir).await);

    // Disk workloads (concurrent).
    results.push(bench_concurrent_read(prefix, bench_dir).await);
    results.push(bench_concurrent_write(prefix, bench_dir).await);

    // Disk workloads (random).
    results.push(bench_random_read(prefix, bench_dir).await);
    results.push(bench_random_write(prefix, bench_dir).await);

    // Disk workloads (concurrent random).
    results.push(bench_concurrent_random_read(prefix, bench_dir).await);
    results.push(bench_concurrent_random_write(prefix, bench_dir).await);

    // Task throughput workloads.
    results.push(bench_task_sequential(prefix).await);
    results.push(bench_task_batch(prefix).await);
    results.push(bench_task_io(prefix).await);
    results.push(bench_task_io_batch(prefix).await);

    results
}

// ── Two-phase runtime driver ─────────────────────────────────────────────────

/// Run benchmarks inside a 1-core runtime with the given config.
/// Returns None if the runtime fails to start (e.g. SQPOLL without permissions).
fn run_phase(
    config: RuntimeConfig,
    prefix: &'static str,
    bench_dir: PathBuf,
) -> Option<Vec<BenchResult>> {
    let results = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));

    let results2 = results.clone();
    let done2 = done.clone();

    let mut cfg = config;
    cfg.core_count = 1;
    cfg.init_fn = Some(Arc::new(move || {
        let results = results2.clone();
        let done = done2.clone();
        let bench_dir = bench_dir.clone();
        spawn(async move {
            let r = run_all_workloads(prefix, &bench_dir).await;
            *results.lock().unwrap() = r;
            done.store(true, Ordering::SeqCst);
        });
    }));

    let (_handle, _join) = match Runtime::start(cfg) {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("[sqpoll bench] skipping {prefix} phase: {e}");
            return None;
        }
    };

    // Spin-wait for completion.
    let start = Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > std::time::Duration::from_secs(120) {
            eprintln!("[sqpoll bench] {prefix} phase timed out");
            return None;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }

    // Brief sleep for cleanup before dropping handles.
    std::thread::sleep(std::time::Duration::from_millis(100));

    let r = std::mem::take(&mut *results.lock().unwrap());
    Some(r)
}

// ── Entry point ──────────────────────────────────────────────────────────────

/// Pick a CPU for the SQPOLL kernel thread that won't collide with core 0.
/// The runtime pins its single core thread to CPU 0, so SQPOLL needs its own CPU.
fn sqpoll_cpu() -> Option<u32> {
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    if cpus >= 2 {
        Some(1)
    } else {
        None
    }
}

fn main() {
    // Set up a temp directory for disk benchmarks.
    let bench_dir =
        std::env::temp_dir().join(format!("monterey_sqpoll_bench_{}", std::process::id()));
    std::fs::create_dir_all(&bench_dir).expect("create bench temp dir");

    let mut all_results = Vec::new();

    // Phase 1: default mode.
    println!("[sqpoll bench] Phase 1: default mode");
    let default_config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };
    if let Some(results) = run_phase(default_config, "default", bench_dir.clone()) {
        all_results.extend(results);
    }

    // Phase 2: SQPOLL mode.
    println!("[sqpoll bench] Phase 2: SQPOLL mode");
    let sqpoll_config = RuntimeConfig {
        ring: RingConfig {
            sqpoll: Some(SqPollConfig {
                idle_ms: 1000,
                cpu_affinity: sqpoll_cpu(),
            }),
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };
    if let Some(results) = run_phase(sqpoll_config, "sqpoll", bench_dir.clone()) {
        all_results.extend(results);
    }

    // Clean up.
    let _ = std::fs::remove_dir_all(&bench_dir);

    if all_results.is_empty() {
        println!("Skipping sqpoll: no results collected (SQPOLL may not be available).");
        return;
    }

    // Output.
    print_table("monterey SQPOLL comparison benchmark", &all_results);
    write_json("bench-sqpoll-results.json", &all_results);

    std::process::exit(0);
}
