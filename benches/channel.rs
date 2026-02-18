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

use monterey::{
    Runtime, RuntimeConfig,
    bounded, unbounded, oneshot,
    spawn,
};

const MESSAGES: u64 = 1_000_000;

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
    println!("channel throughput benchmark");
    println!("{}", "─".repeat(60));

    // ── Bounded channel ───────────────────────────────────────────────────────

    for capacity in [1, 8, 64, 256, 1024] {
        bench_bounded(capacity).await;
    }

    // ── Unbounded channel ─────────────────────────────────────────────────────

    println!();
    bench_unbounded().await;

    // ── Oneshot channel ───────────────────────────────────────────────────────

    println!();
    bench_oneshot().await;

    println!("\nDone.");
    std::process::exit(0);
}

/// Benchmark a bounded channel with a given capacity.
async fn bench_bounded(capacity: usize) {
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
    while let Some(_) = rx.recv().await {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    let elapsed = t0.elapsed();
    sender.await;

    let msgs_per_sec = received as f64 / elapsed.as_secs_f64();
    let ns_per_msg = elapsed.as_nanos() as f64 / received as f64;
    println!(
        "  bounded(cap={capacity:5}): {msgs_per_sec:.0} msgs/sec, {ns_per_msg:.1} ns/msg"
    );
}

/// Benchmark the unbounded channel.
async fn bench_unbounded() {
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
    while let Some(_) = rx.recv().await {
        received += 1;
        if received == MESSAGES {
            break;
        }
    }
    let elapsed = t0.elapsed();

    let msgs_per_sec = received as f64 / elapsed.as_secs_f64();
    let ns_per_msg = elapsed.as_nanos() as f64 / received as f64;
    println!("  unbounded:              {msgs_per_sec:.0} msgs/sec, {ns_per_msg:.1} ns/msg");
}

/// Benchmark the oneshot channel (one value per channel pair).
async fn bench_oneshot() {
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
    let elapsed = t0.elapsed();

    let iters_per_sec = ONESHOT_ITERS as f64 / elapsed.as_secs_f64();
    let ns_per_iter = elapsed.as_nanos() as f64 / ONESHOT_ITERS as f64;
    println!("  oneshot:                {iters_per_sec:.0} pairs/sec, {ns_per_iter:.1} ns/pair");
}
