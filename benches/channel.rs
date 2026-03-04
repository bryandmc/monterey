//! channel — Local channel throughput benchmark.
//!
//! Measures throughput of the intra-core channel types:
//!   - Bounded MPSC channel (varying capacities)
//!   - Unbounded MPSC channel
//!   - Oneshot channel
//!
//! All channels are !Send and use no atomic operations.
//!
//! Usage:
//!   cargo bench --bench channel

use std::time::Instant;

use std::sync::Arc;

use monterey::{bounded, oneshot, spawn, unbounded, Runtime, RuntimeConfig};

const MESSAGES: u64 = 1_000_000;

include!("bench_util.rs");

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_channel_bench());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_channel_bench() {
    let mut results = Vec::new();

    // ── Bounded channel ───────────────────────────────────────────────────────

    for capacity in [1, 8, 64, 256, 1024] {
        results.push(bench_bounded(capacity).await);
    }

    // ── Unbounded channel ─────────────────────────────────────────────────────

    results.push(bench_unbounded().await);

    // ── Oneshot channel ───────────────────────────────────────────────────────

    results.push(bench_oneshot().await);

    print_table("channel throughput benchmark", &results);
    write_json("bench-channel-results.json", &results);

    std::process::exit(0);
}

/// Benchmark a bounded channel with a given capacity.
async fn bench_bounded(capacity: usize) -> BenchResult {
    let (tx, mut rx) = bounded::<u64>(capacity);

    // Sender task.
    let sender = spawn(async move {
        for i in 0..MESSAGES {
            if tx.send(i).await.is_err() {
                break;
            }
        }
    });

    // Receiver: drive in the main task and measure throughput.
    let t0 = Instant::now();
    let mut received = 0u64;
    while rx.recv().await.is_some() {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    let elapsed = t0.elapsed();
    sender.await;

    bench_result(
        &format!("bounded_cap_{capacity}"),
        "channel",
        MESSAGES,
        elapsed,
    )
}

/// Benchmark the unbounded channel.
async fn bench_unbounded() -> BenchResult {
    let (tx, mut rx) = unbounded::<u64>();

    // Sender task.
    let sender = spawn(async move {
        for i in 0..MESSAGES {
            if tx.send(i).is_err() {
                break;
            }
        }
    });
    sender.await; // Send all first (unbounded, never blocks).

    // Receiver: drain all messages.
    let t0 = Instant::now();
    let mut received = 0u64;
    while rx.recv().await.is_some() {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    bench_result("unbounded", "channel", MESSAGES, t0.elapsed())
}

/// Benchmark the oneshot channel (one value per channel pair).
async fn bench_oneshot() -> BenchResult {
    const ONESHOT_ITERS: u64 = 1_000_000;

    // Warmup.
    for _ in 0..1000 {
        let (tx, rx) = oneshot::<u64>();
        tx.send(42).ok();
        let _ = rx.recv().await;
    }

    let t0 = Instant::now();
    for i in 0..ONESHOT_ITERS {
        let (tx, rx) = oneshot::<u64>();
        tx.send(i).ok();
        let _ = rx.recv().await;
    }
    bench_result("oneshot", "channel", ONESHOT_ITERS, t0.elapsed())
}
