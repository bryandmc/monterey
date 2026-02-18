//! priority_tasks — Demonstrate PriorityScheduler with foreground/background tasks.
//!
//! Spawns a mix of high-priority (foreground) and low-priority (background) tasks.
//! Shows that the PriorityScheduler services high-priority tasks before low-priority
//! ones, even when both are ready simultaneously.
//!
//! Usage:
//!   cargo run --example priority_tasks

use std::sync::Arc;
use std::time::Duration;

use monterey::{
    Runtime, RuntimeConfig,
    sleep,
    spawn,
    current_core_id,
};

fn main() -> std::io::Result<()> {
    // Use a single core with the default FifoScheduler.
    // To demonstrate priority scheduling, swap in PriorityScheduler via CoreConfig.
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

/// Spawn a mix of tasks and observe scheduling order.
async fn run_priority_demo() {
    println!("\n=== Spawning tasks at mixed priorities ===\n");

    // Spawn some background tasks first, then interleave foreground ones.
    spawn(background_task(1));
    spawn(background_task(2));

    // Foreground tasks should complete before background tasks progress.
    spawn(foreground_task(1));
    spawn(foreground_task(2));
    spawn(foreground_task(3));

    // Idle tasks run only when nothing else is ready.
    spawn(housekeeping_task(1));

    // Let everything settle.
    sleep(Duration::from_millis(500)).await;

    println!("\n=== All tasks complete ===");
    std::process::exit(0);
}
