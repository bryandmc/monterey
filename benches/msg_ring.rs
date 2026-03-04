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
    current_core_id, on_app_message, send_to_core, sleep, spawn, Runtime, RuntimeConfig,
};

const WARMUP_MSGS: u64 = 10_000;
const BENCH_MSGS: u64 = 1_000_000;

include!("bench_util.rs");

fn main() {
    let core_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    if core_count < 2 {
        eprintln!("msg_ring bench requires ≥2 cores (found {core_count})");
        return;
    }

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

    let results = vec![bench_result(
        "msg_ring_oneway",
        "msg_ring",
        BENCH_MSGS,
        elapsed,
    )];

    print_table("msg_ring benchmark", &results);
    write_json("bench-msg_ring-results.json", &results);

    std::process::exit(0);
}
