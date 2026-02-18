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
    println!("task_spawn benchmark");
    println!("{}", "─".repeat(60));

    // ── Single-task spawn ─────────────────────────────────────────────────────
    //
    // Spawn one task at a time, await its JoinHandle before spawning the next.
    // Measures the minimum round-trip cost.

    println!("Sequential spawn+await ({BENCH_ITERS} iterations):");
    {
        // Warmup.
        for _ in 0..WARMUP_ITERS {
            spawn(async {}).await;
        }

        let t0 = Instant::now();
        for _ in 0..BENCH_ITERS {
            spawn(async {}).await;
        }
        let elapsed = t0.elapsed();
        let ns_per_iter = elapsed.as_nanos() as f64 / BENCH_ITERS as f64;
        let iters_per_sec = BENCH_ITERS as f64 / elapsed.as_secs_f64();
        println!("  {ns_per_iter:.1} ns/spawn, {iters_per_sec:.0} spawns/sec");
    }

    // ── Batch spawn ───────────────────────────────────────────────────────────
    //
    // Spawn N tasks then await all of them. Measures throughput when the
    // scheduler has many ready tasks to run.

    const BATCH: u64 = 1_000;
    let batches = BENCH_ITERS / BATCH;
    println!("\nBatch spawn ({BATCH} tasks/batch, {batches} batches):");
    {
        // Warmup.
        let handles: Vec<_> = (0..WARMUP_ITERS).map(|_| spawn(async {})).collect();
        for h in handles { h.await; }

        let t0 = Instant::now();
        for _ in 0..batches {
            let handles: Vec<_> = (0..BATCH).map(|_| spawn(async {})).collect();
            for h in handles { h.await; }
        }
        let elapsed = t0.elapsed();
        let total = batches * BATCH;
        let ns_per_iter = elapsed.as_nanos() as f64 / total as f64;
        let iters_per_sec = total as f64 / elapsed.as_secs_f64();
        println!("  {ns_per_iter:.1} ns/spawn, {iters_per_sec:.0} spawns/sec");
    }

    // ── Yield-then-complete ───────────────────────────────────────────────────
    //
    // Each task yields once (Poll::Pending) before completing.
    // Measures the cost of a single task re-schedule.

    println!("\nYield-once tasks ({BENCH_ITERS} iterations):");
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
        let elapsed = t0.elapsed();
        let ns_per_iter = elapsed.as_nanos() as f64 / BENCH_ITERS as f64;
        let iters_per_sec = BENCH_ITERS as f64 / elapsed.as_secs_f64();
        println!("  {ns_per_iter:.1} ns/task, {iters_per_sec:.0} tasks/sec");
    }

    println!("\nDone.");
    std::process::exit(0);
}
