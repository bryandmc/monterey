//! msg_ring — Cross-core MSG_RING throughput benchmark.
//!
//! Measures the cost of `IORING_OP_MSG_RING` for cross-core communication:
//!   - One-way message throughput (messages/sec)
//!
//! The benchmark requires at least 2 CPU cores.
//!
//! Usage:
//!   cargo bench --bench msg_ring

use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    Runtime, RuntimeConfig,
    send_to_core, on_app_message,
    sleep, spawn,
    current_core_id,
};

const WARMUP_MSGS: u64 = 10_000;
const BENCH_MSGS: u64 = 1_000_000;

fn main() {
    let core_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    if core_count < 2 {
        eprintln!("msg_ring bench requires ≥2 cores (found {core_count})");
        return;
    }

    println!("msg_ring benchmark ({core_count} cores available)");
    println!("{}", "─".repeat(60));

    let config = RuntimeConfig {
        core_count: core_count.min(4), // Cap at 4 for the bench.
        init_fn: Some(Arc::new(|| {
            let core_id = current_core_id();

            if core_id == 0 {
                spawn(run_core0_bench());
            } else if core_id == 1 {
                // Receiver: count messages.
                let count = std::cell::Cell::new(0u64);
                on_app_message(move |_msg| {
                    count.set(count.get() + 1);
                });
                spawn(async {
                    // Keep alive until core 0 exits.
                    sleep(Duration::from_secs(10)).await;
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

/// Core 0: one-way throughput benchmark.
async fn run_core0_bench() {
    // Wait for core 1 to be ready.
    sleep(Duration::from_millis(50)).await;

    println!("One-way throughput ({BENCH_MSGS} messages, core 0 → core 1):");

    // Warmup.
    for i in 0..WARMUP_MSGS {
        send_to_core(1, i);
    }
    sleep(Duration::from_millis(10)).await;

    // Benchmark.
    let t0 = Instant::now();
    for i in 0..BENCH_MSGS {
        send_to_core(1, i);
    }
    let elapsed = t0.elapsed();

    let msg_per_sec = BENCH_MSGS as f64 / elapsed.as_secs_f64();
    let ns_per_msg = elapsed.as_nanos() as f64 / BENCH_MSGS as f64;
    println!("  {msg_per_sec:.0} msgs/sec, {ns_per_msg:.1} ns/msg");

    println!("\nDone.");
    std::process::exit(0);
}
