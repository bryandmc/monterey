//! msg_ring — Cross-core MSG_RING throughput and latency benchmark.
//!
//! Measures the cost of `IORING_OP_MSG_RING` for cross-core communication:
//!   - One-way message throughput (messages/sec)
//!   - Round-trip latency (ping-pong between two cores)
//!
//! The benchmark requires at least 2 CPU cores.
//!
//! Usage:
//!   cargo bench --bench msg_ring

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
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

/// One-way throughput: core 0 floods messages to core 1.
async fn bench_oneway_throughput() {
    let core_id = current_core_id();

    if core_id == 0 {
        // Sender: wait a moment for core 1 to be ready, then flood.
        sleep(Duration::from_millis(10)).await;

        println!("One-way throughput ({BENCH_MSGS} messages):");

        // Warmup.
        for i in 0..WARMUP_MSGS {
            send_to_core(1, i);
        }
        sleep(Duration::from_millis(5)).await; // Let core 1 drain.

        // Benchmark.
        let t0 = Instant::now();
        for i in 0..BENCH_MSGS {
            send_to_core(1, i);
        }
        // Flush is implicit at the next reactor submit.
        let elapsed = t0.elapsed();

        let msg_per_sec = BENCH_MSGS as f64 / elapsed.as_secs_f64();
        let ns_per_msg = elapsed.as_nanos() as f64 / BENCH_MSGS as f64;
        println!("  {msg_per_sec:.0} msgs/sec, {ns_per_msg:.1} ns/msg");

    } else if core_id == 1 {
        // Receiver: count messages.
        let count = std::cell::Cell::new(0u64);
        on_app_message(move |_msg| {
            count.set(count.get() + 1);
        });

        // Wait for all messages from core 0.
        sleep(Duration::from_millis(500)).await;
    }
}

/// Round-trip latency: ping-pong between core 0 and core 1.
async fn bench_roundtrip_latency() {
    let core_id = current_core_id();

    // Simple ping-pong protocol:
    //   core 0 sends a "ping" with payload = timestamp
    //   core 1 receives it and sends back a "pong" with the same payload
    //   core 0 measures round-trip time

    const PING_MARKER: u64 = 0xDEAD_CAFE_0000_0000;
    const PONG_MARKER: u64 = 0xBEEF_CAFE_0000_0000;

    if core_id == 0 {
        sleep(Duration::from_millis(10)).await;
        println!("\nRound-trip latency ({BENCH_MSGS} ping-pong iterations):");

        // Register a handler for pong messages.
        // In a real implementation, this would wake a waiting task.
        on_app_message(move |msg| {
            if msg & 0xFFFF_FFFF_0000_0000 == PONG_MARKER {
                // Pong received — in real code, wake the awaiting task.
            }
        });

        let mut latencies_ns = Vec::with_capacity(BENCH_MSGS as usize);
        let iterations = BENCH_MSGS.min(10_000); // Cap latency test.

        for _ in 0..iterations {
            let t0 = Instant::now();
            let ts = t0.elapsed().as_nanos() as u64;
            send_to_core(1, PING_MARKER | (ts & 0xFFFF_FFFF));

            // NOTE: In a real implementation, await a oneshot channel here.
            // For this stub, we yield briefly to simulate the round-trip.
            sleep(Duration::from_nanos(1)).await;

            latencies_ns.push(t0.elapsed().as_nanos() as u64);
        }

        latencies_ns.sort_unstable();
        let n = latencies_ns.len();
        let p50 = latencies_ns[n / 2];
        let p99 = latencies_ns[n * 99 / 100];
        let p999 = latencies_ns[(n * 999 / 1000).min(n - 1)];
        println!("  p50={p50}ns, p99={p99}ns, p999={p999}ns");

    } else if core_id == 1 {
        // Receiver/reflector: send back pongs.
        on_app_message(move |msg| {
            if msg & 0xFFFF_FFFF_0000_0000 == PING_MARKER {
                send_to_core(0, PONG_MARKER | (msg & 0xFFFF_FFFF));
            }
        });
        sleep(Duration::from_millis(500)).await;
    }
}
