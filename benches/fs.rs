//! Filesystem benchmark suite for monterey.
//!
//! Covers buffered I/O, O_DIRECT I/O, metadata, sync, and splice subsystems.
//! Outputs a formatted table to stdout and structured JSON to
//! `target/bench-fs-results.json`.
//!
//! Usage:
//!   cargo bench --bench fs

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    BufferConfig, LinkedChain, OwnedBuf, RingConfig, Runtime, RuntimeConfig, CURRENT_REACTOR,
    acquire_buf, current_buf_pool, fdatasync, fsync, open, pipe, read, read_direct, splice, spawn,
    statx, unlink, write_direct, OpenFlags, SpliceFlags, StatxMask,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_FRACTION: u64 = 100; // 1% of iteration count

const BUFFERED_ITERS: u64 = 100_000;
const DIRECT_ITERS: u64 = 100_000;
const METADATA_ITERS: u64 = 100_000;
const CREATE_UNLINK_ITERS: u64 = 10_000;
const SYNC_ITERS: u64 = 1_000;
const PIPE_CREATE_ITERS: u64 = 1_000;
const SPLICE_ITERS: u64 = 10_000;

// ── Result type ──────────────────────────────────────────────────────────────

struct BenchResult {
    name: String,
    category: String,
    iterations: u64,
    total_ns: u64,
    ns_per_op: f64,
    ops_per_sec: f64,
}

fn bench_result(name: &str, category: &str, iterations: u64, elapsed: Duration) -> BenchResult {
    let total_ns = elapsed.as_nanos() as u64;
    let ns_per_op = total_ns as f64 / iterations as f64;
    let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
    BenchResult {
        name: name.to_string(),
        category: category.to_string(),
        iterations,
        total_ns,
        ns_per_op,
        ops_per_sec,
    }
}

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            fixed_buf_size: 4096,
            alignment: 4096,
            ..BufferConfig::default()
        },
        ring: RingConfig {
            max_fixed_files: 16384,
            ..RingConfig::default() // IOPOLL enabled
        },
        init_fn: Some(Arc::new(|| {
            spawn(run_fs_bench());
        })),
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

// ── Setup & orchestration ────────────────────────────────────────────────────

async fn run_fs_bench() {
    let target = workspace_target_dir();
    let workspace_root = workspace_root_dir();
    let bench_dir = workspace_root.join("test").join("bench-tmp");
    std::fs::create_dir_all(&bench_dir).expect("create test/bench-tmp dir");

    let mut results = Vec::new();

    // ── Buffered I/O setup ───────────────────────────────────────────────
    let buffered_path = bench_dir.join("buffered");
    let buffered_fd = open(
        &buffered_path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open buffered file");

    // Pre-fill with 4 KiB.
    let write_data = vec![0xABu8; 4096];
    do_buffered_write(buffered_fd, &write_data)
        .await
        .expect("pre-fill buffered");

    // ── O_DIRECT setup ───────────────────────────────────────────────────
    let direct_path = bench_dir.join("direct");
    let (direct_fd, direct_via_iopoll) = match open(
        &direct_path,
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
        Ok(fd) => {
            let pool = current_buf_pool();
            let mut buf = acquire_buf(&pool).expect("acquire buf for direct pre-fill");
            buf.as_mut_slice()[..4096].fill(0xAB);
            match write_direct(fd, 0, &buf).await {
                Ok(_) => (Some(fd), true),
                Err(_) => {
                    // IOPOLL not supported (e.g. btrfs) — fall back to main ring.
                    match do_direct_write_main_ring(fd, &buf).await {
                        Ok(_) => {
                            println!("[info] O_DIRECT via main ring (IOPOLL not supported)");
                            (Some(fd), false)
                        }
                        Err(e) => {
                            println!("[skip] O_DIRECT not supported: {e}");
                            (None, false)
                        }
                    }
                }
            }
        }
        Err(e) => {
            println!("[skip] O_DIRECT not available: {e}");
            (None, false)
        }
    };

    // ── Splice setup ─────────────────────────────────────────────────────
    let splice_src_path = bench_dir.join("splice_src");
    let splice_src_fd = open(
        &splice_src_path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open splice_src");
    do_buffered_write(splice_src_fd, &write_data)
        .await
        .expect("pre-fill splice_src");

    let splice_dst_path = bench_dir.join("splice_dst");
    let splice_dst_fd = open(
        &splice_dst_path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open splice_dst");

    let (pipe_r, pipe_w) = pipe().await.expect("create pipe");

    // ── Run benchmarks ───────────────────────────────────────────────────

    // Buffered I/O.
    results.push(bench_buffered_write_4k(buffered_fd, &write_data).await);
    results.push(bench_buffered_read_4k(buffered_fd).await);

    // Direct I/O (conditional).
    if let Some(dfd) = direct_fd {
        results.push(bench_direct_write_4k(dfd, direct_via_iopoll).await);
        results.push(bench_direct_read_4k(dfd, direct_via_iopoll).await);
    }

    // Metadata.
    results.push(bench_statx(&buffered_path).await);
    results.push(bench_create_unlink(&bench_dir).await);

    // Sync.
    results.push(bench_fsync(buffered_fd, &write_data).await);
    results.push(bench_fdatasync(buffered_fd, &write_data).await);

    // Splice.
    results.push(bench_pipe_create().await);
    results.push(bench_splice_to_pipe(splice_src_fd, pipe_r, pipe_w).await);
    results.push(bench_splice_from_pipe(splice_src_fd, pipe_r, pipe_w, splice_dst_fd).await);

    // ── Output ───────────────────────────────────────────────────────────
    print_table(&results);
    write_json(&results);

    std::process::exit(0);
}

// ── Helpers ──────────────────────────────────────────────────────────────────

use monterey::FixedFd;

async fn do_buffered_write(fd: FixedFd, data: &[u8]) -> std::io::Result<()> {
    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fixed(fd.index()),
        data.as_ptr(),
        data.len() as u32,
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    future.await.map_err(|e| e.error)?;
    Ok(())
}

/// O_DIRECT write via main ring (fallback when IOPOLL not supported).
async fn do_direct_write_main_ring(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<()> {
    let sqe = io_uring::opcode::Write::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr(),
        buf.capacity() as u32,
    )
    .offset(0)
    .build();
    let chain = LinkedChain::new().push(sqe);
    let future = CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()));
    future.await.map_err(|e| e.error)?;
    Ok(())
}

/// O_DIRECT read via main ring (fallback when IOPOLL not supported).
async fn do_direct_read_main_ring(fd: FixedFd, buf: &mut OwnedBuf) -> std::io::Result<usize> {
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

// ── Buffered I/O benchmarks ─────────────────────────────────────────────────

async fn bench_buffered_write_4k(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = BUFFERED_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..BUFFERED_ITERS {
        do_buffered_write(fd, data).await.unwrap();
    }
    bench_result("buffered_write_4k", "buffered", BUFFERED_ITERS, t0.elapsed())
}

async fn bench_buffered_read_4k(fd: FixedFd) -> BenchResult {
    let warmup = BUFFERED_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let _ = read(fd, 0, 4096).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..BUFFERED_ITERS {
        let _ = read(fd, 0, 4096).await.unwrap();
    }
    bench_result("buffered_read_4k", "buffered", BUFFERED_ITERS, t0.elapsed())
}

// ── Direct I/O benchmarks ───────────────────────────────────────────────────

async fn bench_direct_write_4k(fd: FixedFd, iopoll: bool) -> BenchResult {
    let pool = current_buf_pool();
    let mut buf = acquire_buf(&pool).expect("acquire buf for direct write");
    buf.as_mut_slice()[..4096].fill(0xAB);

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        if iopoll {
            write_direct(fd, 0, &buf).await.unwrap();
        } else {
            do_direct_write_main_ring(fd, &buf).await.unwrap();
        }
    }

    let t0 = Instant::now();
    for _ in 0..DIRECT_ITERS {
        if iopoll {
            write_direct(fd, 0, &buf).await.unwrap();
        } else {
            do_direct_write_main_ring(fd, &buf).await.unwrap();
        }
    }
    let label = if iopoll { "direct_write_4k" } else { "direct_write_4k_main" };
    bench_result(label, "direct", DIRECT_ITERS, t0.elapsed())
}

async fn bench_direct_read_4k(fd: FixedFd, iopoll: bool) -> BenchResult {
    let pool = current_buf_pool();

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    if iopoll {
        for _ in 0..warmup {
            let buf = acquire_buf(&pool).expect("acquire buf for direct read warmup");
            let _ref = read_direct(fd, 0, buf).await.unwrap();
        }
    } else {
        let mut buf = acquire_buf(&pool).expect("acquire buf for direct read warmup");
        for _ in 0..warmup {
            do_direct_read_main_ring(fd, &mut buf).await.unwrap();
        }
        drop(buf);
    }

    let t0 = Instant::now();
    if iopoll {
        for _ in 0..DIRECT_ITERS {
            let buf = acquire_buf(&pool).expect("acquire buf for direct read");
            let _ref = read_direct(fd, 0, buf).await.unwrap();
        }
    } else {
        let mut buf = acquire_buf(&pool).expect("acquire buf for direct read");
        for _ in 0..DIRECT_ITERS {
            do_direct_read_main_ring(fd, &mut buf).await.unwrap();
        }
        drop(buf);
    }
    let label = if iopoll { "direct_read_4k" } else { "direct_read_4k_main" };
    bench_result(label, "direct", DIRECT_ITERS, t0.elapsed())
}

// ── Metadata benchmarks ─────────────────────────────────────────────────────

async fn bench_statx(path: &Path) -> BenchResult {
    let warmup = METADATA_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let _ = statx(path, StatxMask::BASIC).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..METADATA_ITERS {
        let _ = statx(path, StatxMask::BASIC).await.unwrap();
    }
    bench_result("statx", "metadata", METADATA_ITERS, t0.elapsed())
}

async fn bench_create_unlink(dir: &Path) -> BenchResult {
    let warmup = CREATE_UNLINK_ITERS / WARMUP_FRACTION;
    for i in 0..warmup {
        let p = dir.join(format!("cu_w_{i}"));
        let _fd = open(
            &p,
            OpenFlags {
                write: true,
                create: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        unlink(&p).await.unwrap();
    }

    let t0 = Instant::now();
    for i in 0..CREATE_UNLINK_ITERS {
        let p = dir.join(format!("cu_{i}"));
        let _fd = open(
            &p,
            OpenFlags {
                write: true,
                create: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        unlink(&p).await.unwrap();
    }
    bench_result(
        "create_unlink",
        "metadata",
        CREATE_UNLINK_ITERS,
        t0.elapsed(),
    )
}

// ── Sync benchmarks ─────────────────────────────────────────────────────────

async fn bench_fsync(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = SYNC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
        fsync(fd).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..SYNC_ITERS {
        do_buffered_write(fd, data).await.unwrap();
        fsync(fd).await.unwrap();
    }
    bench_result("fsync", "sync", SYNC_ITERS, t0.elapsed())
}

async fn bench_fdatasync(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = SYNC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
        fdatasync(fd).await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..SYNC_ITERS {
        do_buffered_write(fd, data).await.unwrap();
        fdatasync(fd).await.unwrap();
    }
    bench_result("fdatasync", "sync", SYNC_ITERS, t0.elapsed())
}

// ── Splice benchmarks ───────────────────────────────────────────────────────

async fn bench_pipe_create() -> BenchResult {
    let warmup = PIPE_CREATE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let (_r, _w) = pipe().await.unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..PIPE_CREATE_ITERS {
        let (_r, _w) = pipe().await.unwrap();
    }
    bench_result("pipe_create", "splice", PIPE_CREATE_ITERS, t0.elapsed())
}

async fn bench_splice_to_pipe(
    src_fd: FixedFd,
    pipe_r: FixedFd,
    pipe_w: FixedFd,
) -> BenchResult {
    let flags = SpliceFlags::default();

    let warmup = SPLICE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        // Drain pipe so it doesn't fill up (untimed).
        splice(pipe_r, None, src_fd, Some(0), 4096, flags)
            .await
            .unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..SPLICE_ITERS {
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        // Must drain to prevent pipe buffer exhaustion (~64 KiB / 4 KiB = 16 iterations).
        splice(pipe_r, None, src_fd, Some(0), 4096, flags)
            .await
            .unwrap();
    }
    bench_result("splice_to_pipe", "splice", SPLICE_ITERS, t0.elapsed())
}

async fn bench_splice_from_pipe(
    src_fd: FixedFd,
    pipe_r: FixedFd,
    pipe_w: FixedFd,
    dst_fd: FixedFd,
) -> BenchResult {
    let flags = SpliceFlags::default();

    let warmup = SPLICE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        // Fill pipe from source file (untimed).
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        splice(pipe_r, None, dst_fd, Some(0), 4096, flags)
            .await
            .unwrap();
    }

    let t0 = Instant::now();
    for _ in 0..SPLICE_ITERS {
        // Fill pipe (untimed overhead, but unavoidable).
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        splice(pipe_r, None, dst_fd, Some(0), 4096, flags)
            .await
            .unwrap();
    }
    bench_result("splice_from_pipe", "splice", SPLICE_ITERS, t0.elapsed())
}

// ── Output ───────────────────────────────────────────────────────────────────

fn print_table(results: &[BenchResult]) {
    println!();
    println!("monterey filesystem benchmark suite");
    println!("{}", "=".repeat(72));
    println!(
        "{:<11}{:<24}{:>12}{:>12}{:>13}",
        "Category", "Benchmark", "Iterations", "ns/op", "ops/sec"
    );
    println!("{}", "-".repeat(72));
    for r in results {
        println!(
            "{:<11}{:<24}{:>12}{:>12.1}{:>13.0}",
            r.category,
            r.name,
            format_commas(r.iterations),
            r.ns_per_op,
            r.ops_per_sec,
        );
    }
    println!("{}", "=".repeat(72));
    println!();
}

fn format_commas(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out.chars().rev().collect()
}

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

fn workspace_target_dir() -> std::path::PathBuf {
    if let Ok(dir) = std::env::var("CARGO_TARGET_DIR") {
        return std::path::PathBuf::from(dir);
    }
    if let Ok(manifest) = std::env::var("CARGO_MANIFEST_DIR") {
        let mut p = std::path::PathBuf::from(manifest);
        while p.parent().is_some() {
            if p.join("Cargo.lock").exists() {
                return p.join("target");
            }
            p = p.parent().unwrap().to_path_buf();
        }
    }
    std::path::PathBuf::from("target")
}

fn write_json(results: &[BenchResult]) {
    let target = workspace_target_dir();
    let _ = std::fs::create_dir_all(&target);

    let timestamp = {
        let dur = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let secs = dur.as_secs();
        let days = secs / 86400;
        let time_of_day = secs % 86400;
        let hours = time_of_day / 3600;
        let minutes = (time_of_day % 3600) / 60;
        let seconds = time_of_day % 60;
        let (year, month, day) = days_to_ymd(days);
        format!("{year:04}-{month:02}-{day:02}T{hours:02}:{minutes:02}:{seconds:02}Z")
    };

    let mut json = String::from("{\n");
    json.push_str(&format!("  \"timestamp\": \"{timestamp}\",\n"));
    json.push_str("  \"benchmarks\": [\n");

    for (i, r) in results.iter().enumerate() {
        json.push_str("    {\n");
        json.push_str(&format!("      \"name\": \"{}\",\n", r.name));
        json.push_str(&format!("      \"category\": \"{}\",\n", r.category));
        json.push_str(&format!("      \"iterations\": {},\n", r.iterations));
        json.push_str(&format!("      \"total_ns\": {},\n", r.total_ns));
        json.push_str(&format!("      \"ns_per_op\": {:.1},\n", r.ns_per_op));
        json.push_str(&format!("      \"ops_per_sec\": {:.1}\n", r.ops_per_sec));
        if i < results.len() - 1 {
            json.push_str("    },\n");
        } else {
            json.push_str("    }\n");
        }
    }

    json.push_str("  ]\n");
    json.push_str("}\n");

    let path = target.join("bench-fs-results.json");
    std::fs::write(&path, &json).expect("write bench-fs-results.json");
    println!("Results written to {}", path.display());
}

fn days_to_ymd(mut days: u64) -> (u64, u64, u64) {
    days += 719468;
    let era = days / 146097;
    let doe = days % 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}
