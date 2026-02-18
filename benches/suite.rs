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
    bounded, oneshot, open, read, sleep, spawn, unbounded, unlink,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_ITERS: u64 = 10_000;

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
    results.push(bench_spawn_sequential().await);
    results.push(bench_spawn_batch().await);
    results.push(bench_yield_once().await);

    // Channel benchmarks.
    results.push(bench_bounded_channel_64().await);
    results.push(bench_unbounded_channel().await);
    results.push(bench_oneshot_channel().await);

    // Timer benchmark.
    results.push(bench_timer_sleep_100us().await);

    // I/O benchmarks.
    results.push(bench_nop_sqe().await);
    results.push(bench_file_roundtrip().await);

    print_table(&results);
    write_json(&results);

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
    for _ in 0..1_000 {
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
        let _ = read(fd, 0, 4096).await.expect("warmup read");
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        do_write(&write_data).await.expect("write");
        let _ = read(fd, 0, 4096).await.expect("read");
    }
    let elapsed = t0.elapsed();

    unlink(path).await.expect("unlink tmpfile");

    bench_result("file_roundtrip", "io", ITERS, elapsed)
}

// ── Output ───────────────────────────────────────────────────────────────────

fn print_table(results: &[BenchResult]) {
    println!();
    println!("monterey benchmark suite");
    println!("{}", "=".repeat(72));
    println!(
        "{:<11}{:<24}{:>12}{:>12}{:>13}",
        "Category", "Benchmark", "Iterations", "ns/op", "ops/sec"
    );
    println!("{}", "-".repeat(72));
    for r in results {
        println!(
            "{:<11}{:<24}{:>12}{:>12.1}{:>13.0}",
            r.category, r.name, format_commas(r.iterations), r.ns_per_op, r.ops_per_sec,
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

fn workspace_target_dir() -> std::path::PathBuf {
    // CARGO_TARGET_DIR is set when `cargo bench` runs.
    if let Ok(dir) = std::env::var("CARGO_TARGET_DIR") {
        return std::path::PathBuf::from(dir);
    }
    // Fallback: walk up from CARGO_MANIFEST_DIR to find the workspace root target/.
    if let Ok(manifest) = std::env::var("CARGO_MANIFEST_DIR") {
        let mut p = std::path::PathBuf::from(manifest);
        // crates/runtime -> workspace root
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
        // Use UNIX_EPOCH + SystemTime for a basic ISO-8601 timestamp.
        let dur = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let secs = dur.as_secs();
        // Simple UTC breakdown (no leap seconds, good enough for timestamps).
        let days = secs / 86400;
        let time_of_day = secs % 86400;
        let hours = time_of_day / 3600;
        let minutes = (time_of_day % 3600) / 60;
        let seconds = time_of_day % 60;

        // Days since 1970-01-01 to Y-M-D.
        let (year, month, day) = days_to_ymd(days);
        format!(
            "{year:04}-{month:02}-{day:02}T{hours:02}:{minutes:02}:{seconds:02}Z"
        )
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

    let path = target.join("bench-results.json");
    std::fs::write(&path, &json).expect("write bench-results.json");
    println!("Results written to {}", path.display());
}

/// Convert days since Unix epoch to (year, month, day).
fn days_to_ymd(mut days: u64) -> (u64, u64, u64) {
    // Algorithm from http://howardhinnant.github.io/date_algorithms.html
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
