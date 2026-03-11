//! priority_tasks — Demonstrate TaskQueue weighted fair-share scheduling.
//!
//! Creates queues with different shares and I/O priorities, spawns tasks
//! into them, and shows how the QueueScheduler distributes CPU time.
//!
//! Usage:
//!   cargo run --example priority_tasks

use std::sync::Arc;
use std::time::Duration;

use monterey::{current_core_id, sleep, spawn, IoPriority, Runtime, RuntimeConfig, TaskQueue};

fn main() -> std::io::Result<()> {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_priority_demo());
        })),
        ..RuntimeConfig::default()
    };

    println!("priority_tasks: starting runtime");

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

/// Simulate a high-priority foreground task (e.g., serving a network request).
async fn foreground_task(id: u32) {
    let start = std::time::Instant::now();
    println!("[HIGH  #{id:02}] started on core {}", current_core_id());

    // Simulate brief I/O with a short sleep.
    sleep(Duration::from_millis(1)).await;

    println!(
        "[HIGH  #{id:02}] done in {:.2}ms",
        start.elapsed().as_secs_f64() * 1000.0
    );
}

/// Simulate a low-priority background task (e.g., compaction, GC).
async fn background_task(id: u32) {
    let start = std::time::Instant::now();
    println!("[LOW   #{id:02}] started on core {}", current_core_id());

    // Background tasks do more work but at lower priority.
    for step in 0..5 {
        sleep(Duration::from_millis(2)).await;
        println!("[LOW   #{id:02}] step {step}/4");
    }

    println!(
        "[LOW   #{id:02}] done in {:.2}ms",
        start.elapsed().as_secs_f64() * 1000.0
    );
}

/// Simulate an idle housekeeping task.
async fn housekeeping_task(id: u32) {
    println!("[IDLE  #{id:02}] housekeeping started");
    sleep(Duration::from_millis(100)).await;
    println!("[IDLE  #{id:02}] housekeeping done");
}

/// Spawn a mix of tasks at different queue priorities and observe scheduling.
async fn run_priority_demo() {
    println!("\n=== Creating task queues ===\n");

    // High-priority queue: 4x CPU share, best-effort I/O priority
    let high_q = TaskQueue::build("foreground")
        .shares(400)
        .io_priority(IoPriority::BestEffort(0))
        .create();

    // Low-priority queue: 1x CPU share, idle I/O priority
    let low_q = TaskQueue::build("background")
        .shares(100)
        .io_priority(IoPriority::Idle)
        .create();

    // Housekeeping queue: very low shares
    let idle_q = TaskQueue::build("housekeeping")
        .shares(10)
        .io_priority(IoPriority::Idle)
        .create();

    println!("  foreground: shares=400, io=BestEffort(0)");
    println!("  background: shares=100, io=Idle");
    println!("  housekeeping: shares=10, io=Idle");

    println!("\n=== Spawning tasks at mixed priorities ===\n");

    // Background tasks first — with low shares, the scheduler will
    // favor the foreground tasks that arrive next.
    low_q.spawn(background_task(1));
    low_q.spawn(background_task(2));

    // Foreground tasks — higher shares means they get more CPU time.
    high_q.spawn(foreground_task(1));
    high_q.spawn(foreground_task(2));
    high_q.spawn(foreground_task(3));

    // Housekeeping — runs only when queues with higher shares are idle.
    idle_q.spawn(housekeeping_task(1));

    // Let everything settle.
    sleep(Duration::from_millis(500)).await;

    println!("\n=== All tasks complete ===");
    std::process::exit(0);
}
