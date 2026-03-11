//! queues — Task queue performance benchmark.
//!
//! Measures the overhead and behavior of the QueueScheduler:
//! - Spawn+complete throughput (single queue vs multi-queue)
//! - Weighted fairness (shares=200 vs shares=100 actual CPU ratio)
//! - Budget enforcement (limited vs unlimited budget)
//! - Queue creation and spawn_on_queue overhead
//!
//! Usage:
//!   cargo bench --bench queues

use std::sync::Arc;
use std::time::Instant;

use monterey::{spawn, spawn_on_queue, yield_now, Runtime, RuntimeConfig, TaskQueue};

const TASKS: u64 = 500_000;
const WARMUP: u64 = 10_000;

include!("bench_util.rs");

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_queue_bench());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_queue_bench() {
    let mut results = Vec::new();

    results.push(bench_single_queue_throughput().await);
    results.push(bench_multi_queue_throughput().await);
    results.push(bench_spawn_on_queue_overhead().await);
    results.push(bench_queue_scope_overhead().await);
    results.push(bench_yield_multi_queue().await);
    let (r1, r2) = bench_weighted_fairness().await;
    results.push(r1);
    results.push(r2);
    let (r1, r2) = bench_budget_enforcement().await;
    results.push(r1);
    results.push(r2);

    print_table("task queue benchmark", &results);
    write_json("bench-queues-results.json", &results);

    std::process::exit(0);
}

// ── Single queue: baseline spawn+complete ──────────────────────────────────

async fn bench_single_queue_throughput() -> BenchResult {
    // Warmup
    for _ in 0..WARMUP {
        spawn(async {}).await;
    }

    let t0 = Instant::now();
    for _ in 0..TASKS {
        spawn(async {}).await;
    }
    bench_result("single_queue", "throughput", TASKS, t0.elapsed())
}

// ── Multi-queue: spawn into 4 queues round-robin ───────────────────────────

async fn bench_multi_queue_throughput() -> BenchResult {
    let q1 = TaskQueue::build("q1").shares(100).create();
    let q2 = TaskQueue::build("q2").shares(100).create();
    let q3 = TaskQueue::build("q3").shares(100).create();

    let queues = [
        monterey::DEFAULT_QUEUE,
        q1.id(),
        q2.id(),
        q3.id(),
    ];

    // Warmup
    for i in 0..WARMUP {
        let qid = queues[i as usize % 4];
        spawn_on_queue(qid, async {}).await;
    }

    let t0 = Instant::now();
    for i in 0..TASKS {
        let qid = queues[i as usize % 4];
        spawn_on_queue(qid, async {}).await;
    }
    bench_result("multi_queue_4", "throughput", TASKS, t0.elapsed())
}

// ── spawn_on_queue overhead vs plain spawn ────────────────────────────────

async fn bench_spawn_on_queue_overhead() -> BenchResult {
    let q = TaskQueue::build("explicit").shares(100).create();
    let qid = q.id();

    // Warmup
    for _ in 0..WARMUP {
        spawn_on_queue(qid, async {}).await;
    }

    let t0 = Instant::now();
    for _ in 0..TASKS {
        spawn_on_queue(qid, async {}).await;
    }
    bench_result("spawn_on_queue", "throughput", TASKS, t0.elapsed())
}

// ── TaskQueue::run() scope overhead ────────────────────────────────────────

async fn bench_queue_scope_overhead() -> BenchResult {
    let q = TaskQueue::build("scoped").shares(100).create();

    // Warmup
    for _ in 0..WARMUP {
        q.run(async {
            spawn(async {}).await;
        })
        .await;
    }

    let t0 = Instant::now();
    for _ in 0..TASKS {
        q.run(async {
            spawn(async {}).await;
        })
        .await;
    }
    bench_result("queue_scope", "throughput", TASKS, t0.elapsed())
}

// ── Yield with multi-queue contention ────────────────────────────────────

async fn bench_yield_multi_queue() -> BenchResult {
    let bg = TaskQueue::build("bg_yield").shares(50).create();

    // Warmup
    for _ in 0..WARMUP / 2 {
        spawn(yield_now()).await;
        bg.spawn(yield_now()).await;
    }

    let iters = TASKS / 2;
    let t0 = Instant::now();
    for _ in 0..iters {
        spawn(yield_now()).await;
        bg.spawn(yield_now()).await;
    }
    bench_result("yield_multi_q", "throughput", iters * 2, t0.elapsed())
}

// ── Weighted fairness measurement ────────────────────────────────────────

async fn bench_weighted_fairness() -> (BenchResult, BenchResult) {
    // Create two queues: heavy (shares=200) and light (shares=100).
    // Spawn equal work into both and measure actual completion time.
    // The heavy queue should finish faster because it gets 2x CPU share.

    let heavy = TaskQueue::build("heavy").shares(200).budget(0).create();
    let light = TaskQueue::build("light").shares(100).budget(0).create();

    let fairness_tasks: u64 = 100_000;

    // Each task does a small amount of "work" (yield once).
    // We batch-spawn all tasks then await all handles.

    // Warmup both queues
    let warmup: Vec<_> = (0..1000)
        .map(|i| {
            if i % 2 == 0 {
                heavy.spawn(yield_now())
            } else {
                light.spawn(yield_now())
            }
        })
        .collect();
    for h in warmup {
        h.await;
    }

    // Spawn equal number of yielding tasks into each queue simultaneously
    let heavy_handles: Vec<_> = (0..fairness_tasks)
        .map(|_| heavy.spawn(yield_now()))
        .collect();
    let light_handles: Vec<_> = (0..fairness_tasks)
        .map(|_| light.spawn(yield_now()))
        .collect();

    // Time how long it takes for each set to complete
    let t0 = Instant::now();
    for h in heavy_handles {
        h.await;
    }
    let heavy_elapsed = t0.elapsed();

    // Light queue tasks should still be running (or just finishing)
    for h in light_handles {
        h.await;
    }
    let light_elapsed = t0.elapsed(); // total from t0

    let r1 = bench_result(
        "fair_heavy_200",
        "fairness",
        fairness_tasks,
        heavy_elapsed,
    );
    let r2 = bench_result(
        "fair_light_100",
        "fairness",
        fairness_tasks,
        light_elapsed,
    );

    // Print ratio for clarity
    let ratio = light_elapsed.as_nanos() as f64 / heavy_elapsed.as_nanos().max(1) as f64;
    println!(
        "  fairness ratio (light_total/heavy): {:.2}x (ideal ~1.5x)",
        ratio
    );

    (r1, r2)
}

// ── Budget enforcement measurement ──────────────────────────────────────

async fn bench_budget_enforcement() -> (BenchResult, BenchResult) {
    // Compare throughput with tight budget (budget=32) vs unlimited (budget=0).
    // Budget enforcement adds per-poll overhead and forces queue rotation.

    let budget_tasks: u64 = 200_000;

    // Tight budget queue
    let tight = TaskQueue::build("tight").shares(100).budget(32).create();

    // Warmup
    let warmup: Vec<_> = (0..1000).map(|_| tight.spawn(async {})).collect();
    for h in warmup {
        h.await;
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..budget_tasks).map(|_| tight.spawn(async {})).collect();
    for h in handles {
        h.await;
    }
    let tight_elapsed = t0.elapsed();

    // Unlimited budget queue
    let unlimited = TaskQueue::build("unlimited").shares(100).budget(0).create();

    // Warmup
    let warmup: Vec<_> = (0..1000).map(|_| unlimited.spawn(async {})).collect();
    for h in warmup {
        h.await;
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..budget_tasks)
        .map(|_| unlimited.spawn(async {}))
        .collect();
    for h in handles {
        h.await;
    }
    let unlimited_elapsed = t0.elapsed();

    let r1 = bench_result("budget_32", "budget", budget_tasks, tight_elapsed);
    let r2 = bench_result("budget_unlimited", "budget", budget_tasks, unlimited_elapsed);

    let overhead =
        (tight_elapsed.as_nanos() as f64 / unlimited_elapsed.as_nanos().max(1) as f64 - 1.0)
            * 100.0;
    println!(
        "  budget overhead: {:.1}% (tight_32 vs unlimited)",
        overhead
    );

    (r1, r2)
}
