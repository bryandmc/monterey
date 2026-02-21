//! Unified benchmark suite for monterey.
//!
//! Covers executor, channel, timer, and I/O subsystems. Outputs a formatted
//! table to stdout and structured JSON to `target/bench-results.json`.
//!
//! Usage:
//!   cargo bench --bench suite

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    LinkedChain, OpenFlags, Runtime, RuntimeConfig, CURRENT_REACTOR,
    acquire_buf, bounded, current_buf_pool, oneshot, open, read, sleep, spawn, unbounded, unlink,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_ITERS: u64 = 10_000;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_suite());
        })),
        ..RuntimeConfig::default()
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_suite() {
    let mut results = Vec::new();

    // Executor benchmarks.
    eprintln!("[suite] spawn_sequential...");
    results.push(bench_spawn_sequential().await);
    eprintln!("[suite] spawn_batch...");
    results.push(bench_spawn_batch().await);
    eprintln!("[suite] yield_once...");
    results.push(bench_yield_once().await);

    // Channel benchmarks.
    eprintln!("[suite] bounded_channel_64...");
    results.push(bench_bounded_channel_64().await);
    eprintln!("[suite] unbounded_channel...");
    results.push(bench_unbounded_channel().await);
    eprintln!("[suite] oneshot_channel...");
    results.push(bench_oneshot_channel().await);

    // Timer benchmark.
    eprintln!("[suite] timer_sleep_100us...");
    results.push(bench_timer_sleep_100us().await);

    // I/O benchmarks.
    eprintln!("[suite] nop_sqe...");
    results.push(bench_nop_sqe().await);
    eprintln!("[suite] file_roundtrip...");
    results.push(bench_file_roundtrip().await);

    print_table("monterey benchmark suite", &results);
    write_json("bench-results.json", &results);

    std::process::exit(0);
}

// ── Executor benchmarks ──────────────────────────────────────────────────────

async fn bench_spawn_sequential() -> BenchResult {
    const ITERS: u64 = 1_000_000;

    // Warmup.
    for _ in 0..WARMUP_ITERS {
        spawn(async {}).await;
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        spawn(async {}).await;
    }
    bench_result("spawn_sequential", "executor", ITERS, t0.elapsed())
}

async fn bench_spawn_batch() -> BenchResult {
    const BATCH: u64 = 1_000;
    const BATCHES: u64 = 1_000;
    const TOTAL: u64 = BATCH * BATCHES;

    // Warmup.
    let handles: Vec<_> = (0..WARMUP_ITERS).map(|_| spawn(async {})).collect();
    for h in handles {
        h.await;
    }

    let t0 = Instant::now();
    for _ in 0..BATCHES {
        let handles: Vec<_> = (0..BATCH).map(|_| spawn(async {})).collect();
        for h in handles {
            h.await;
        }
    }
    bench_result("spawn_batch", "executor", TOTAL, t0.elapsed())
}

async fn bench_yield_once() -> BenchResult {
    const ITERS: u64 = 1_000_000;

    async fn yield_once() {
        let mut polled = false;
        std::future::poll_fn(|cx| {
            if polled {
                std::task::Poll::Ready(())
            } else {
                polled = true;
                cx.waker().wake_by_ref();
                std::task::Poll::Pending
            }
        })
        .await;
    }

    // Warmup.
    for _ in 0..WARMUP_ITERS {
        spawn(yield_once()).await;
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        spawn(yield_once()).await;
    }
    bench_result("yield_once", "executor", ITERS, t0.elapsed())
}

// ── Channel benchmarks ───────────────────────────────────────────────────────

async fn bench_bounded_channel_64() -> BenchResult {
    const MESSAGES: u64 = 1_000_000;

    let (tx, mut rx) = bounded::<u64>(64);

    let sender = spawn(async move {
        for i in 0..MESSAGES {
            if tx.send(i).await.is_err() {
                break;
            }
        }
    });

    let t0 = Instant::now();
    let mut received = 0u64;
    while let Some(_) = rx.recv().await {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    let elapsed = t0.elapsed();
    sender.await;

    bench_result("bounded_channel_64", "channel", MESSAGES, elapsed)
}

async fn bench_unbounded_channel() -> BenchResult {
    const MESSAGES: u64 = 1_000_000;

    let (tx, mut rx) = unbounded::<u64>();

    // Send all first (unbounded, never blocks).
    let sender = spawn(async move {
        for i in 0..MESSAGES {
            if tx.send(i).is_err() {
                break;
            }
        }
    });
    sender.await;

    // Drain all messages.
    let t0 = Instant::now();
    let mut received = 0u64;
    while let Some(_) = rx.recv().await {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    bench_result("unbounded_channel", "channel", MESSAGES, t0.elapsed())
}

async fn bench_oneshot_channel() -> BenchResult {
    const ITERS: u64 = 1_000_000;

    // Warmup.
    for _ in 0..1_000 {
        let (tx, rx) = oneshot::<u64>();
        tx.send(42).ok();
        let _ = rx.recv().await;
    }

    let t0 = Instant::now();
    for i in 0..ITERS {
        let (tx, rx) = oneshot::<u64>();
        tx.send(i).ok();
        let _ = rx.recv().await;
    }
    bench_result("oneshot_channel", "channel", ITERS, t0.elapsed())
}

// ── Timer benchmark ──────────────────────────────────────────────────────────

async fn bench_timer_sleep_100us() -> BenchResult {
    const ITERS: u64 = 10_000;
    let dur = Duration::from_micros(100);

    // Warmup.
    for _ in 0..100 {
        sleep(dur).await;
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        sleep(dur).await;
    }
    bench_result("timer_sleep_100us", "timer", ITERS, t0.elapsed())
}

// ── I/O benchmarks ───────────────────────────────────────────────────────────

async fn bench_nop_sqe() -> BenchResult {
    const ITERS: u64 = 100_000;

    // Warmup.
    for _ in 0..1_000u64 {
        let chain = LinkedChain::new().push(io_uring::opcode::Nop::new().build());
        let future = CURRENT_REACTOR.with(|r| {
            chain.submit(r.borrow_mut().as_mut().unwrap())
        });
        let _ = future.await;
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let chain = LinkedChain::new().push(io_uring::opcode::Nop::new().build());
        let future = CURRENT_REACTOR.with(|r| {
            chain.submit(r.borrow_mut().as_mut().unwrap())
        });
        let _ = future.await;
    }
    bench_result("nop_sqe", "io", ITERS, t0.elapsed())
}

async fn bench_file_roundtrip() -> BenchResult {
    const ITERS: u64 = 10_000;
    let pid = std::process::id();
    let path_str = format!("/tmp/monterey_bench_{pid}");
    let path = Path::new(&path_str);

    let flags = OpenFlags {
        read: true,
        write: true,
        create: true,
        truncate: true,
        ..Default::default()
    };
    let fd = open(path, flags).await.expect("open tmpfile");

    // 4 KiB write buffer, kept alive for the entire benchmark.
    let write_data = vec![0xABu8; 4096];

    // Helper: submit a write SQE via LinkedChain (always main ring, avoids
    // IOPOLL routing that write_direct uses).
    let do_write = |data: &[u8]| {
        let sqe = io_uring::opcode::Write::new(
            io_uring::types::Fixed(fd.index()),
            data.as_ptr(),
            data.len() as u32,
        )
        .offset(0)
        .build();
        let chain = LinkedChain::new().push(sqe);
        CURRENT_REACTOR.with(|r| chain.submit(r.borrow_mut().as_mut().unwrap()))
    };

    // Warmup.
    for _ in 0..100 {
        do_write(&write_data).await.expect("warmup write");
        let buf = acquire_buf(&current_buf_pool()).expect("buf");
        let _ = read(fd, 0, buf).await.expect("warmup read");
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        do_write(&write_data).await.expect("write");
        let buf = acquire_buf(&current_buf_pool()).expect("buf");
        let _ = read(fd, 0, buf).await.expect("read");
    }
    let elapsed = t0.elapsed();

    unlink(path).await.expect("unlink tmpfile");

    bench_result("file_roundtrip", "io", ITERS, elapsed)
}

// Output helpers provided by bench_util.rs (included above).
