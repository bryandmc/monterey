//! Buffer strategy benchmark for monterey.
//!
//! Compares three buffer management strategies for network recv and two
//! strategies for O_DIRECT file reads:
//!
//! **Network recv (TCP loopback, 4 KiB messages):**
//! - `recv_heap` — allocate a new `Vec<u8>` per recv call
//! - `recv_prealloc` — reuse a single pre-allocated buffer
//! - `recv_bufselect` — kernel picks from provided buffer ring (IOSQE_BUFFER_SELECT)
//!
//! **O_DIRECT file read (4 KiB):**
//! - `read_regular` — IORING_OP_READ (kernel pins pages each I/O)
//! - `read_fixed` — IORING_OP_READ_FIXED (pre-pinned registered buffers)
//!
//! Usage:
//!   cargo bench --bench buffers

use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use monterey::{
    BufferConfig, FixedFd, LinkedChain, OwnedBuf, ProvidedRingConfig, RingConfig, Runtime,
    RuntimeConfig, CURRENT_REACTOR,
    accept_once, acquire_buf, close, current_buf_pool, open, recv_once, send, shutdown,
    spawn, tcp_connect, tcp_listen,
    OpenFlags, Shutdown, oneshot,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100; // 1% of iteration count

const RECV_ITERS: u64 = 100_000;
const READ_ITERS: u64 = 100_000;

const BUF_SIZE: usize = 4096;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            fixed_buf_size: BUF_SIZE,
            alignment: 4096,
            provided_ring: ProvidedRingConfig {
                entries: 256,
                buf_size: BUF_SIZE,
                group_id: 0,
            },
            ..BufferConfig::default()
        },
        ring: RingConfig {
            // Disable IOPOLL so Read vs ReadFixed comparison is fair
            // (both go through the interrupt-driven main ring).
            iopoll: None,
            ..RingConfig::default()
        },
        init_fn: Some(Arc::new(|| {
            spawn(run_buffer_bench());
        })),
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

// ── Orchestration ────────────────────────────────────────────────────────────

async fn run_buffer_bench() {
    let workspace_root = workspace_root_dir();
    let bench_dir = workspace_root.join("test").join("bench-tmp");
    std::fs::create_dir_all(&bench_dir).expect("create test/bench-tmp dir");

    let mut results = Vec::new();

    // ── Network recv comparison ──────────────────────────────────────────
    results.push(bench_recv_heap().await);
    results.push(bench_recv_prealloc().await);
    results.push(bench_recv_bufselect().await);

    // ── File read comparison (O_DIRECT) ──────────────────────────────────
    let direct_path = bench_dir.join("buf_bench_direct");
    match setup_direct_file(&direct_path).await {
        Some(fd) => {
            results.push(bench_read_regular(fd).await);
            results.push(bench_read_fixed(fd).await);
            let _ = close(fd).await;
        }
        None => {
            println!("[skip] O_DIRECT not available — skipping read_regular/read_fixed");
        }
    }

    // ── Output ───────────────────────────────────────────────────────────
    print_table("monterey buffer strategy benchmark", &results);
    write_json("bench-buffers-results.json", &results);

    std::process::exit(0);
}

// ── TCP loopback setup ───────────────────────────────────────────────────────

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let addr: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let listener = tcp_listen(addr, 128).await.expect("tcp_listen");
    let local_addr = listener_local_addr(listener);
    let client = tcp_connect(local_addr).await.expect("tcp_connect");
    let (server, _peer) = accept_once(listener).await.expect("accept_once");
    (listener, client, server)
}

fn listener_local_addr(fd: FixedFd) -> std::net::SocketAddr {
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
        std::net::SocketAddr::from((
            std::net::Ipv4Addr::from(u32::from_be(sa.sin_addr.s_addr)),
            u16::from_be(sa.sin_port),
        ))
    })
}

// ── Low-level recv helpers ───────────────────────────────────────────────────

/// Recv with a freshly heap-allocated buffer (worst case).
async fn do_recv_heap(fd: FixedFd, size: usize) -> std::io::Result<usize> {
    let mut buf = vec![0u8; size];
    let sqe = io_uring::opcode::Recv::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_mut_ptr(),
        size as u32,
    )
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    let results = future.await.map_err(|e| e.error)?;
    drop(buf);
    Ok(results[0].0 as usize)
}

/// Recv with a pre-allocated, reused buffer.
async fn do_recv_prealloc(fd: FixedFd, buf: &mut [u8]) -> std::io::Result<usize> {
    let sqe = io_uring::opcode::Recv::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_mut_ptr(),
        buf.len() as u32,
    )
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    let results = future.await.map_err(|e| e.error)?;
    Ok(results[0].0 as usize)
}

// ── Low-level read helpers ───────────────────────────────────────────────────

/// Read with IORING_OP_READ (kernel pins pages each I/O).
async fn do_read_regular(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<usize> {
    let sqe = io_uring::opcode::Read::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr(),
        buf.capacity() as u32,
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    let results = future.await.map_err(|e| e.error)?;
    Ok(results[0].0 as usize)
}

/// Read with IORING_OP_READ_FIXED (pre-pinned registered buffer).
async fn do_read_fixed(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<usize> {
    let sqe = io_uring::opcode::ReadFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr(),
        buf.capacity() as u32,
        buf.index(),
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    let results = future.await.map_err(|e| e.error)?;
    Ok(results[0].0 as usize)
}

// ── Network recv benchmarks ──────────────────────────────────────────────────

/// Spawn a sender that sends `total_bytes` then shuts down.
/// Returns a oneshot receiver that fires when the sender is done.
fn spawn_sender(
    client: FixedFd,
    total_bytes: usize,
) -> monterey::OneshotReceiver<()> {
    let (done_tx, done_rx) = oneshot::<()>();
    let buf = OwnedBuf::from_slice(&vec![0xABu8; BUF_SIZE]);

    spawn(async move {
        let mut remaining = total_bytes;
        while remaining > 0 {
            match send(client, &buf).await {
                Ok(n) => remaining = remaining.saturating_sub(n),
                Err(_) => break,
            }
        }
        shutdown(client, Shutdown::Write).await.ok();
        done_tx.send(()).ok();
    });

    done_rx
}

async fn bench_recv_heap() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let total_iters = RECV_ITERS + RECV_ITERS / WARMUP_FRACTION;
    let total_bytes = total_iters as usize * BUF_SIZE;
    let done_rx = spawn_sender(client, total_bytes);

    // Warmup.
    let warmup = RECV_ITERS / WARMUP_FRACTION;
    let mut warmup_remaining = warmup as usize * BUF_SIZE;
    while warmup_remaining > 0 {
        let n = do_recv_heap(server, BUF_SIZE).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(n);
    }

    // Measure.
    let mut measured_remaining = RECV_ITERS as usize * BUF_SIZE;
    let t0 = Instant::now();
    while measured_remaining > 0 {
        let n = do_recv_heap(server, BUF_SIZE).await.unwrap();
        measured_remaining = measured_remaining.saturating_sub(n);
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(server).await;
    let _ = close(listener).await;

    bench_result("recv_heap", "recv_buf", RECV_ITERS, elapsed)
}

async fn bench_recv_prealloc() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let total_iters = RECV_ITERS + RECV_ITERS / WARMUP_FRACTION;
    let total_bytes = total_iters as usize * BUF_SIZE;
    let done_rx = spawn_sender(client, total_bytes);

    let mut buf = vec![0u8; BUF_SIZE];

    // Warmup.
    let warmup = RECV_ITERS / WARMUP_FRACTION;
    let mut warmup_remaining = warmup as usize * BUF_SIZE;
    while warmup_remaining > 0 {
        let n = do_recv_prealloc(server, &mut buf).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(n);
    }

    // Measure.
    let mut measured_remaining = RECV_ITERS as usize * BUF_SIZE;
    let t0 = Instant::now();
    while measured_remaining > 0 {
        let n = do_recv_prealloc(server, &mut buf).await.unwrap();
        measured_remaining = measured_remaining.saturating_sub(n);
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(server).await;
    let _ = close(listener).await;

    bench_result("recv_prealloc", "recv_buf", RECV_ITERS, elapsed)
}

async fn bench_recv_bufselect() -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let total_iters = RECV_ITERS + RECV_ITERS / WARMUP_FRACTION;
    let total_bytes = total_iters as usize * BUF_SIZE;
    let done_rx = spawn_sender(client, total_bytes);

    // Warmup.
    let warmup = RECV_ITERS / WARMUP_FRACTION;
    let mut warmup_remaining = warmup as usize * BUF_SIZE;
    while warmup_remaining > 0 {
        let bref = recv_once(server, 0).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(bref.len());
        // ProvidedBufRef dropped here → buffer recycled to ring.
    }

    // Measure.
    let mut measured_remaining = RECV_ITERS as usize * BUF_SIZE;
    let t0 = Instant::now();
    while measured_remaining > 0 {
        let bref = recv_once(server, 0).await.unwrap();
        measured_remaining = measured_remaining.saturating_sub(bref.len());
    }
    let elapsed = t0.elapsed();

    done_rx.recv().await.ok();
    let _ = close(client).await;
    let _ = close(server).await;
    let _ = close(listener).await;

    bench_result("recv_bufselect", "recv_buf", RECV_ITERS, elapsed)
}

// ── File read benchmarks ─────────────────────────────────────────────────────

/// Set up an O_DIRECT file pre-filled with 4K of data. Returns None if O_DIRECT
/// is not supported on this filesystem.
async fn setup_direct_file(path: &Path) -> Option<FixedFd> {
    let fd = match open(
        path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            direct: true,
            ..Default::default()
        },
    )
    .await
    {
        Ok(fd) => fd,
        Err(e) => {
            println!("[skip] O_DIRECT open failed: {e}");
            return None;
        }
    };

    // Pre-fill with aligned 4K write.
    let pool = current_buf_pool();
    let mut buf = acquire_buf(&pool).expect("acquire buf for pre-fill");
    buf.as_mut_slice()[..BUF_SIZE].fill(0xAB);

    // Write via LinkedChain through main ring (IOPOLL disabled).
    let sqe = io_uring::opcode::WriteFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr() as *const u8,
        buf.capacity() as u32,
        buf.index(),
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    match future.await {
        Ok(_) => Some(fd),
        Err(e) => {
            println!("[skip] O_DIRECT write failed: {e}");
            let _ = close(fd).await;
            None
        }
    }
}

async fn bench_read_regular(fd: FixedFd) -> BenchResult {
    let pool = current_buf_pool();
    let buf = acquire_buf(&pool).expect("acquire buf for read_regular");

    let warmup = READ_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_read_regular(fd, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..READ_ITERS {
        do_read_regular(fd, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    bench_result("read_regular", "read_buf", READ_ITERS, elapsed)
}

async fn bench_read_fixed(fd: FixedFd) -> BenchResult {
    let pool = current_buf_pool();
    let buf = acquire_buf(&pool).expect("acquire buf for read_fixed");

    let warmup = READ_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_read_fixed(fd, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..READ_ITERS {
        do_read_fixed(fd, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    bench_result("read_fixed", "read_buf", READ_ITERS, elapsed)
}

// ── Workspace helpers ────────────────────────────────────────────────────────

fn workspace_root_dir() -> std::path::PathBuf {
    if let Ok(manifest) = std::env::var("CARGO_MANIFEST_DIR") {
        let mut p = std::path::PathBuf::from(manifest);
        while p.parent().is_some() {
            if p.join("Cargo.lock").exists() {
                return p;
            }
            p = p.parent().unwrap().to_path_buf();
        }
    }
    std::path::PathBuf::from(".")
}
