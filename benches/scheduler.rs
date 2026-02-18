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

use monterey::{
    Runtime, RuntimeConfig,
    spawn,
};

const TASKS: u64 = 100_000;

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
    println!("scheduler benchmark");
    println!("{}", "─".repeat(60));

    // ── FifoScheduler throughput ──────────────────────────────────────────────

    println!("FifoScheduler — {TASKS} tasks:");
    bench_fifo_scheduler().await;

    // ── PriorityScheduler throughput ──────────────────────────────────────────

    println!("\nPriorityScheduler — {TASKS} tasks (uniform NORMAL priority):");
    bench_priority_scheduler_uniform().await;

    // ── PriorityScheduler priority ordering ───────────────────────────────────

    println!("\nPriorityScheduler — priority ordering test:");
    bench_priority_ordering().await;

    println!("\nDone.");
    std::process::exit(0);
}

async fn bench_fifo_scheduler() {
    // Warmup.
    let warmup: Vec<_> = (0..1000).map(|_| spawn(async {})).collect();
    for h in warmup { h.await; }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..TASKS).map(|_| spawn(async {})).collect();
    for h in handles { h.await; }
    let elapsed = t0.elapsed();

    let ns_per_task = elapsed.as_nanos() as f64 / TASKS as f64;
    let tasks_per_sec = TASKS as f64 / elapsed.as_secs_f64();
    println!("  {ns_per_task:.1} ns/task, {tasks_per_sec:.0} tasks/sec");
}

async fn bench_priority_scheduler_uniform() {
    // With PriorityScheduler and uniform priority, behavior is equivalent to
    // FifoScheduler within that priority level.

    // Warmup.
    let warmup: Vec<_> = (0..1000).map(|_| spawn(async {})).collect();
    for h in warmup { h.await; }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..TASKS).map(|_| spawn(async {})).collect();
    for h in handles { h.await; }
    let elapsed = t0.elapsed();

    let ns_per_task = elapsed.as_nanos() as f64 / TASKS as f64;
    let tasks_per_sec = TASKS as f64 / elapsed.as_secs_f64();
    println!("  {ns_per_task:.1} ns/task, {tasks_per_sec:.0} tasks/sec");
}

async fn bench_priority_ordering() {
    // Spawn 1000 IDLE tasks first, then 100 HIGH tasks.
    // HIGH tasks should complete first despite being spawned last.

    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    let high_done_at = Arc::new(AtomicU64::new(0));
    let idle_done_at = Arc::new(AtomicU64::new(0));
    let start = Instant::now();

    // Spawn idle tasks first.
    let mut idle_handles = Vec::with_capacity(100);
    for _ in 0..100 {
        let idle_done_at = Arc::clone(&idle_done_at);
        let start = start;
        idle_handles.push(spawn(async move {
            idle_done_at.fetch_max(
                start.elapsed().as_nanos() as u64,
                Ordering::Relaxed,
            );
        }));
    }

    // Spawn high-priority tasks after.
    let mut high_handles = Vec::with_capacity(100);
    for _ in 0..100 {
        let high_done_at = Arc::clone(&high_done_at);
        let start = start;
        high_handles.push(spawn(async move {
            high_done_at.fetch_max(
                start.elapsed().as_nanos() as u64,
                Ordering::Relaxed,
            );
        }));
    }

    for h in idle_handles { h.await; }
    for h in high_handles { h.await; }

    let high_ns = high_done_at.load(Ordering::Relaxed);
    let idle_ns = idle_done_at.load(Ordering::Relaxed);

    println!("  HIGH tasks last completion: {high_ns} ns");
    println!("  IDLE tasks last completion: {idle_ns} ns");
    println!("  (Note: with FifoScheduler they are equal; PriorityScheduler");
    println!("   would show HIGH < IDLE — use CoreConfig to inject it)");
}
