//! task_spawn — Spawn + complete throughput benchmark.
//!
//! Measures how many tasks per second the executor can spawn and complete.
//! Exercises the scheduler, waker allocation, and task slab management.
//!
//! Usage:
//!   cargo bench --bench task_spawn

use std::time::Instant;

use std::sync::Arc;

use monterey::{Runtime, RuntimeConfig, spawn};

const WARMUP_ITERS: u64 = 10_000;
const BENCH_ITERS: u64 = 1_000_000;

include!("bench_util.rs");

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_task_spawn_bench());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_task_spawn_bench() {
    let mut results = Vec::new();

    // ── Single-task spawn ─────────────────────────────────────────────────────
    //
    // Spawn one task at a time, await its JoinHandle before spawning the next.
    // Measures the minimum round-trip cost.

    {
        // Warmup.
        for _ in 0..WARMUP_ITERS {
            spawn(async {}).await;
        }

        let t0 = Instant::now();
        for _ in 0..BENCH_ITERS {
            spawn(async {}).await;
        }
        results.push(bench_result("spawn_sequential", "task_spawn", BENCH_ITERS, t0.elapsed()));
    }

    // ── Batch spawn ───────────────────────────────────────────────────────────
    //
    // Spawn N tasks then await all of them. Measures throughput when the
    // scheduler has many ready tasks to run.

    const BATCH: u64 = 1_000;
    let batches = BENCH_ITERS / BATCH;
    {
        // Warmup.
        let handles: Vec<_> = (0..WARMUP_ITERS).map(|_| spawn(async {})).collect();
        for h in handles { h.await; }

        let t0 = Instant::now();
        for _ in 0..batches {
            let handles: Vec<_> = (0..BATCH).map(|_| spawn(async {})).collect();
            for h in handles { h.await; }
        }
        let total = batches * BATCH;
        results.push(bench_result("spawn_batch", "task_spawn", total, t0.elapsed()));
    }

    // ── Yield-then-complete ───────────────────────────────────────────────────
    //
    // Each task yields once (Poll::Pending) before completing.
    // Measures the cost of a single task re-schedule.

    {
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
        for _ in 0..BENCH_ITERS {
            spawn(yield_once()).await;
        }
        results.push(bench_result("yield_once", "task_spawn", BENCH_ITERS, t0.elapsed()));
    }

    print_table("task_spawn benchmark", &results);
    write_json("bench-task_spawn-results.json", &results);

    std::process::exit(0);
}
