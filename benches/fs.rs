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
use std::time::Instant;

use monterey::{
    close, fdatasync, fsync, open, pipe, read_buf, read_direct, spawn, splice, statx, submit_sqe,
    try_acquire_buf, unlink, waiting_pool, write_direct, BufferConfig, OpenFlags, OwnedBuf,
    RingConfig, Runtime, RuntimeConfig, SpliceFlags, StatxMask, DEFAULT_POOL,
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

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 256,
                buf_size: 4096,
            }],
            alignment: 4096,
            ..BufferConfig::default()
        },
        ring: RingConfig::default(), // IOPOLL enabled, default 1024 fixed file slots
        queues: Vec::new(),
        init_fn: Some(Arc::new(|| {
            spawn(run_fs_bench());
        })),
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

// ── Setup & orchestration ────────────────────────────────────────────────────

async fn run_fs_bench() {
    let _target = workspace_target_dir();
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
            let pool = waiting_pool(DEFAULT_POOL);
            let mut buf = try_acquire_buf(&pool).expect("acquire buf for direct pre-fill");
            buf.as_mut_slice()[..4096].fill(0xAB);
            buf.set_len(4096);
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

    // Sync — each gets its own file to avoid ordering bias.
    let fsync_path = bench_dir.join("fsync_test");
    let fsync_fd = open(
        &fsync_path,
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
    do_buffered_write(fsync_fd, &write_data)
        .await
        .expect("pre-fill fsync");

    let fdatasync_path = bench_dir.join("fdatasync_test");
    let fdatasync_fd = open(
        &fdatasync_path,
        OpenFlags {
            read: true,
            write: true,
            create: true,
            truncate: true,
            ..Default::default()
        },
    )
    .await
    .expect("open fdatasync file");
    do_buffered_write(fdatasync_fd, &write_data)
        .await
        .expect("pre-fill fdatasync");

    results.push(bench_fsync(fsync_fd, &write_data).await);
    results.push(bench_fdatasync(fdatasync_fd, &write_data).await);

    // Splice.
    results.push(bench_pipe_create().await);
    results.push(bench_splice_to_pipe(splice_src_fd, pipe_r, pipe_w).await);
    results.push(bench_splice_from_pipe(splice_src_fd, pipe_r, pipe_w, splice_dst_fd).await);

    // ── Cleanup fds ─────────────────────────────────────────────────────
    let _ = close(buffered_fd).await;
    if let Some(dfd) = direct_fd {
        let _ = close(dfd).await;
    }
    let _ = close(fsync_fd).await;
    let _ = close(fdatasync_fd).await;
    let _ = close(splice_src_fd).await;
    let _ = close(splice_dst_fd).await;
    let _ = close(pipe_r).await;
    let _ = close(pipe_w).await;

    // ── Output ───────────────────────────────────────────────────────────
    print_table("monterey filesystem benchmark suite", &results);
    write_json("bench-fs-results.json", &results);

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
    submit_sqe(sqe).await?;
    Ok(())
}

/// O_DIRECT write via main ring (fallback when IOPOLL not supported).
async fn do_direct_write_main_ring(fd: FixedFd, buf: &OwnedBuf) -> std::io::Result<()> {
    let sqe = io_uring::opcode::WriteFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_ptr(),
        buf.capacity() as u32,
        buf.index(),
    )
    .offset(0)
    .build();
    submit_sqe(sqe).await?;
    Ok(())
}

/// O_DIRECT read via main ring (fallback when IOPOLL not supported).
async fn do_direct_read_main_ring(fd: FixedFd, buf: &mut OwnedBuf) -> std::io::Result<usize> {
    let sqe = io_uring::opcode::ReadFixed::new(
        io_uring::types::Fixed(fd.index()),
        buf.as_mut_ptr(),
        buf.capacity() as u32,
        buf.index(),
    )
    .offset(0)
    .build();
    let (n, _) = submit_sqe(sqe).await?;
    Ok(n as usize)
}

// ── Buffered I/O benchmarks ─────────────────────────────────────────────────

async fn bench_buffered_write_4k(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = BUFFERED_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(BUFFERED_ITERS as usize);
    for _ in 0..BUFFERED_ITERS {
        let t0 = Instant::now();
        do_buffered_write(fd, data).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("buffered_write_4k", "buffered", None)
}

async fn bench_buffered_read_4k(fd: FixedFd) -> BenchResult {
    let warmup = BUFFERED_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, 0, buf).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(BUFFERED_ITERS as usize);
    for _ in 0..BUFFERED_ITERS {
        let t0 = Instant::now();
        let buf = try_acquire_buf(&waiting_pool(DEFAULT_POOL)).expect("buf");
        let _ = read_buf(fd, 0, buf).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("buffered_read_4k", "buffered", None)
}

// ── Direct I/O benchmarks ───────────────────────────────────────────────────

async fn bench_direct_write_4k(fd: FixedFd, iopoll: bool) -> BenchResult {
    let pool = waiting_pool(DEFAULT_POOL);
    let mut buf = try_acquire_buf(&pool).expect("acquire buf for direct write");
    buf.as_mut_slice()[..4096].fill(0xAB);
    buf.set_len(4096);

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        if iopoll {
            write_direct(fd, 0, &buf).await.unwrap();
        } else {
            do_direct_write_main_ring(fd, &buf).await.unwrap();
        }
    }

    let mut rec = LatencyRecorder::with_capacity(DIRECT_ITERS as usize);
    for _ in 0..DIRECT_ITERS {
        let t0 = Instant::now();
        if iopoll {
            write_direct(fd, 0, &buf).await.unwrap();
        } else {
            do_direct_write_main_ring(fd, &buf).await.unwrap();
        }
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    let label = if iopoll {
        "direct_write_4k"
    } else {
        "direct_write_4k_main"
    };
    rec.finish(label, "direct", None)
}

async fn bench_direct_read_4k(fd: FixedFd, iopoll: bool) -> BenchResult {
    let pool = waiting_pool(DEFAULT_POOL);

    let warmup = DIRECT_ITERS / WARMUP_FRACTION;
    if iopoll {
        for _ in 0..warmup {
            let buf = try_acquire_buf(&pool).expect("acquire buf for direct read warmup");
            let _ref = read_direct(fd, 0, buf).await.unwrap();
        }
    } else {
        let mut buf = try_acquire_buf(&pool).expect("acquire buf for direct read warmup");
        for _ in 0..warmup {
            do_direct_read_main_ring(fd, &mut buf).await.unwrap();
        }
        drop(buf);
    }

    let mut rec = LatencyRecorder::with_capacity(DIRECT_ITERS as usize);
    if iopoll {
        for _ in 0..DIRECT_ITERS {
            let t0 = Instant::now();
            let buf = try_acquire_buf(&pool).expect("acquire buf for direct read");
            let _ref = read_direct(fd, 0, buf).await.unwrap();
            rec.record(t0.elapsed().as_nanos() as u64);
        }
    } else {
        let mut buf = try_acquire_buf(&pool).expect("acquire buf for direct read");
        for _ in 0..DIRECT_ITERS {
            let t0 = Instant::now();
            do_direct_read_main_ring(fd, &mut buf).await.unwrap();
            rec.record(t0.elapsed().as_nanos() as u64);
        }
        drop(buf);
    }
    let label = if iopoll {
        "direct_read_4k"
    } else {
        "direct_read_4k_main"
    };
    rec.finish(label, "direct", None)
}

// ── Metadata benchmarks ─────────────────────────────────────────────────────

async fn bench_statx(path: &Path) -> BenchResult {
    let warmup = METADATA_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let _ = statx(path, StatxMask::BASIC).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(METADATA_ITERS as usize);
    for _ in 0..METADATA_ITERS {
        let t0 = Instant::now();
        let _ = statx(path, StatxMask::BASIC).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("statx", "metadata", None)
}

async fn bench_create_unlink(dir: &Path) -> BenchResult {
    let warmup = CREATE_UNLINK_ITERS / WARMUP_FRACTION;
    for i in 0..warmup {
        let p = dir.join(format!("cu_w_{i}"));
        let fd = open(
            &p,
            OpenFlags {
                write: true,
                create: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let _ = close(fd).await;
        unlink(&p).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(CREATE_UNLINK_ITERS as usize);
    for i in 0..CREATE_UNLINK_ITERS {
        let t0 = Instant::now();
        let p = dir.join(format!("cu_{i}"));
        let fd = open(
            &p,
            OpenFlags {
                write: true,
                create: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let _ = close(fd).await;
        unlink(&p).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("create_unlink", "metadata", None)
}

// ── Sync benchmarks ─────────────────────────────────────────────────────────

async fn bench_fsync(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = SYNC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
        fsync(fd).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(SYNC_ITERS as usize);
    for _ in 0..SYNC_ITERS {
        let t0 = Instant::now();
        do_buffered_write(fd, data).await.unwrap();
        fsync(fd).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("fsync", "sync", None)
}

async fn bench_fdatasync(fd: FixedFd, data: &[u8]) -> BenchResult {
    let warmup = SYNC_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        do_buffered_write(fd, data).await.unwrap();
        fdatasync(fd).await.unwrap();
    }

    let mut rec = LatencyRecorder::with_capacity(SYNC_ITERS as usize);
    for _ in 0..SYNC_ITERS {
        let t0 = Instant::now();
        do_buffered_write(fd, data).await.unwrap();
        fdatasync(fd).await.unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("fdatasync", "sync", None)
}

// ── Splice benchmarks ───────────────────────────────────────────────────────

async fn bench_pipe_create() -> BenchResult {
    let warmup = PIPE_CREATE_ITERS / WARMUP_FRACTION;
    for _ in 0..warmup {
        let (r, w) = pipe().await.unwrap();
        let _ = close(r).await;
        let _ = close(w).await;
    }

    let mut rec = LatencyRecorder::with_capacity(PIPE_CREATE_ITERS as usize);
    for _ in 0..PIPE_CREATE_ITERS {
        let t0 = Instant::now();
        let (r, w) = pipe().await.unwrap();
        let _ = close(r).await;
        let _ = close(w).await;
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("pipe_create", "splice", None)
}

async fn bench_splice_to_pipe(src_fd: FixedFd, pipe_r: FixedFd, pipe_w: FixedFd) -> BenchResult {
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

    let mut rec = LatencyRecorder::with_capacity(SPLICE_ITERS as usize);
    for _ in 0..SPLICE_ITERS {
        let t0 = Instant::now();
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        // Must drain to prevent pipe buffer exhaustion (~64 KiB / 4 KiB = 16 iterations).
        splice(pipe_r, None, src_fd, Some(0), 4096, flags)
            .await
            .unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("splice_to_pipe", "splice", Some(4096))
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

    let mut rec = LatencyRecorder::with_capacity(SPLICE_ITERS as usize);
    for _ in 0..SPLICE_ITERS {
        let t0 = Instant::now();
        // Fill pipe (untimed overhead, but unavoidable).
        splice(src_fd, Some(0), pipe_w, None, 4096, flags)
            .await
            .unwrap();
        splice(pipe_r, None, dst_fd, Some(0), 4096, flags)
            .await
            .unwrap();
        rec.record(t0.elapsed().as_nanos() as u64);
    }
    rec.finish("splice_from_pipe", "splice", Some(4096))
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

// Other output helpers provided by bench_util.rs (included above).
