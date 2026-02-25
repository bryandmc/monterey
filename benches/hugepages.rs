//! hugepages — HugePages::Never vs HugePages::Auto buffer comparison.
//!
//! Runs identical I/O workloads under both huge page policies and compares
//! latency/throughput side-by-side. No NVMe hardware required — uses filesystem
//! I/O and TCP loopback.
//!
//! Usage:
//!   cargo bench --bench hugepages

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use monterey::{
    BufferConfig, FixedFd, HugePages, LinkedChain, OwnedBuf, RingConfig, Runtime,
    RuntimeConfig, CURRENT_REACTOR,
    accept_once, acquire_buf, close, current_buf_pool, open, recv_once, send, shutdown,
    spawn, tcp_connect, tcp_listen,
    OpenFlags, Shutdown, oneshot,
};

include!("bench_util.rs");

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100; // 1% of iteration count

const MEMCPY_ITERS: u64 = 100_000;
const DIRECT_ITERS: u64 = 100_000;
const RECV_ITERS: u64 = 100_000;

const BUF_SIZE: usize = 128 * 1024; // 128 KiB fixed buffers

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    println!("hugepages — HugePages::Never vs HugePages::Auto comparison");
    println!("{}", "─".repeat(72));

    let mut all_results = Vec::new();

    // Phase 1: HugePages::Never — heap-allocated AlignedBuffers, 4K pages.
    println!("\n[hugepages] Phase 1: HugePages::Never");
    if let Some(results) = run_phase(HugePages::Never, "never") {
        all_results.extend(results);
    }

    // Phase 2: HugePages::Auto — contiguous mmap, tries MAP_HUGETLB + THP fallback.
    println!("[hugepages] Phase 2: HugePages::Auto");
    if let Some(results) = run_phase(HugePages::Auto, "auto") {
        all_results.extend(results);
    }

    if all_results.is_empty() {
        eprintln!("[hugepages] No results collected.");
        std::process::exit(1);
    }

    print_table("hugepages — Never vs Auto comparison", &all_results);
    write_json("bench-hugepages-results.json", &all_results);

    std::process::exit(0);
}

// ── Phase orchestration ──────────────────────────────────────────────────────

fn run_phase(huge_pages: HugePages, prefix: &'static str) -> Option<Vec<BenchResult>> {
    let results = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));

    let results2 = results.clone();
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            fixed_count: 64,
            fixed_buf_size: BUF_SIZE,
            alignment: 4096,
            huge_pages,
            ..BufferConfig::default()
        },
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let results = results2.clone();
            let done = done2.clone();
            spawn(async move {
                let r = run_benchmarks(prefix).await;
                *results.lock().unwrap() = r;
                done.store(true, Ordering::SeqCst);
            });
        })),
    };

    let (_handle, _join) = match Runtime::start(config) {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("[hugepages] skipping {prefix} phase: {e}");
            return None;
        }
    };

    let start = Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(300) {
            eprintln!("[hugepages] {prefix} phase timed out");
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    std::thread::sleep(Duration::from_millis(100));

    let r = std::mem::take(&mut *results.lock().unwrap());
    Some(r)
}

// ── Benchmark orchestration ──────────────────────────────────────────────────

async fn run_benchmarks(prefix: &str) -> Vec<BenchResult> {
    let workspace_root = workspace_root_dir();
    let bench_dir = workspace_root.join("test").join("bench-tmp");
    std::fs::create_dir_all(&bench_dir).expect("create test/bench-tmp dir");

    let mut results = Vec::new();

    // Pure buffer TLB-pressure test.
    results.push(bench_memcpy_128k(prefix).await);

    // O_DIRECT read/write through main ring.
    let direct_path = bench_dir.join(format!("hugepages_{prefix}_direct"));
    match setup_direct_file(&direct_path).await {
        Some(fd) => {
            results.push(bench_direct_read_4k(fd, prefix).await);
            results.push(bench_direct_write_4k(fd, prefix).await);
            let _ = close(fd).await;
        }
        None => {
            println!("[{prefix}] O_DIRECT not available — skipping direct I/O tests");
        }
    }

    // TCP recv into provided-ring buffer.
    results.push(bench_recv_bufselect(prefix).await);

    results
}

// ── memcpy_128k: pure buffer TLB-pressure test ──────────────────────────────

async fn bench_memcpy_128k(prefix: &str) -> BenchResult {
    let pool = current_buf_pool();
    let src = vec![0xABu8; BUF_SIZE];

    // Warmup.
    let warmup = MEMCPY_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let mut buf = acquire_buf(&pool).expect("acquire buf for memcpy warmup");
        buf.as_mut_slice()[..BUF_SIZE].copy_from_slice(&src);
        drop(buf);
    }

    // Measured.
    let t0 = Instant::now();
    for _ in 0..MEMCPY_ITERS {
        let mut buf = acquire_buf(&pool).expect("acquire buf for memcpy");
        buf.as_mut_slice()[..BUF_SIZE].copy_from_slice(&src);
        drop(buf);
    }
    let elapsed = t0.elapsed();

    bench_result_with_throughput(
        &format!("{prefix}_memcpy_128k"),
        "memcpy",
        MEMCPY_ITERS,
        elapsed,
        BUF_SIZE,
    )
}

// ── O_DIRECT file setup ─────────────────────────────────────────────────────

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

    // Pre-fill with aligned 4K write via main ring.
    let pool = current_buf_pool();
    let mut buf = acquire_buf(&pool).expect("acquire buf for pre-fill");
    buf.as_mut_slice()[..4096].fill(0xAB);

    let sqe = io_uring::opcode::WriteFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr() as *const u8,
        4096,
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

// ── direct_read_4k: O_DIRECT ReadFixed through main ring ────────────────────

async fn do_read_fixed_4k(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<usize> {
    let sqe = io_uring::opcode::ReadFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr(),
        4096,
        buf.index(),
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    let results = future.await.map_err(|e| e.error)?;
    Ok(results[0].0 as usize)
}

async fn bench_direct_read_4k(fd: FixedFd, prefix: &str) -> BenchResult {
    let pool = current_buf_pool();
    let buf = acquire_buf(&pool).expect("acquire buf for direct read");

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_read_fixed_4k(fd, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..DIRECT_ITERS {
        do_read_fixed_4k(fd, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    bench_result_with_throughput(
        &format!("{prefix}_direct_read_4k"),
        "direct",
        DIRECT_ITERS,
        elapsed,
        4096,
    )
}

// ── direct_write_4k: O_DIRECT WriteFixed through main ring ──────────────────

async fn do_write_fixed_4k(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<()> {
    let sqe = io_uring::opcode::WriteFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr() as *const u8,
        4096,
        buf.index(),
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    future.await.map_err(|e| e.error)?;
    Ok(())
}

async fn bench_direct_write_4k(fd: FixedFd, prefix: &str) -> BenchResult {
    let pool = current_buf_pool();
    let mut buf = acquire_buf(&pool).expect("acquire buf for direct write");
    buf.as_mut_slice()[..4096].fill(0xAB);

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_write_fixed_4k(fd, &buf).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..DIRECT_ITERS {
        do_write_fixed_4k(fd, &buf).await.unwrap();
    }
    let elapsed = t0.elapsed();

    bench_result_with_throughput(
        &format!("{prefix}_direct_write_4k"),
        "direct",
        DIRECT_ITERS,
        elapsed,
        4096,
    )
}

// ── recv_bufselect: TCP recv into provided-ring buffer ───────────────────────

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let port = free_port();
    let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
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

fn spawn_sender(client: FixedFd, total_bytes: usize) -> monterey::OneshotReceiver<()> {
    let (done_tx, done_rx) = oneshot::<()>();
    let buf = OwnedBuf::from_slice(&vec![0xABu8; 4096]);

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

async fn bench_recv_bufselect(prefix: &str) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let total_iters = RECV_ITERS + RECV_ITERS / WARMUP_FRACTION;
    let total_bytes = total_iters as usize * 4096;
    let done_rx = spawn_sender(client, total_bytes);

    // Warmup.
    let warmup = RECV_ITERS / WARMUP_FRACTION;
    let mut warmup_remaining = warmup as usize * 4096;
    while warmup_remaining > 0 {
        let bref = recv_once(server, 0).await.unwrap();
        warmup_remaining = warmup_remaining.saturating_sub(bref.len());
    }

    // Measured.
    let mut measured_remaining = RECV_ITERS as usize * 4096;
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

    bench_result_with_throughput(
        &format!("{prefix}_recv_bufselect"),
        "recv",
        RECV_ITERS,
        elapsed,
        4096,
    )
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
