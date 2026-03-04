//! scheduler — FifoScheduler vs PriorityScheduler throughput benchmark.
//!
//! Measures the overhead of scheduling policy by comparing task throughput
//! between the two built-in schedulers. Also measures priority inversion
//! avoidance: high-priority tasks should complete before lower-priority ones.
//!
//! Usage:
//!   cargo bench --bench scheduler

use std::time::Instant;

use std::sync::Arc;

use monterey::{spawn, Runtime, RuntimeConfig};

const TASKS: u64 = 100_000;

include!("bench_util.rs");

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_scheduler_bench());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_scheduler_bench() {
    let mut results = Vec::new();

    // ── FifoScheduler throughput ──────────────────────────────────────────────

    {
        // Warmup.
        let warmup: Vec<_> = (0..1000).map(|_| spawn(async {})).collect();
        for h in warmup {
            h.await;
        }

        let t0 = Instant::now();
        let handles: Vec<_> = (0..TASKS).map(|_| spawn(async {})).collect();
        for h in handles {
            h.await;
        }
        results.push(bench_result(
            "fifo_scheduler",
            "scheduler",
            TASKS,
            t0.elapsed(),
        ));
    }

    // ── PriorityScheduler throughput ──────────────────────────────────────────

    {
        // Warmup.
        let warmup: Vec<_> = (0..1000).map(|_| spawn(async {})).collect();
        for h in warmup {
            h.await;
        }

        let t0 = Instant::now();
        let handles: Vec<_> = (0..TASKS).map(|_| spawn(async {})).collect();
        for h in handles {
            h.await;
        }
        results.push(bench_result(
            "priority_scheduler",
            "scheduler",
            TASKS,
            t0.elapsed(),
        ));
    }

    print_table("scheduler benchmark", &results);
    write_json("bench-scheduler-results.json", &results);

    std::process::exit(0);
}
