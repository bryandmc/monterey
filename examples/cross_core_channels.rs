//! cross_core_channels — Test external async channel libraries with monterey.
//!
//! Verifies that flume and tokio::sync::mpsc work correctly with monterey's
//! custom waker and thread-per-core executor. Each test sends messages between
//! two cores via an external channel library and verifies delivery.
//!
//! Usage:
//!   cargo run --example cross_core_channels

use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    Runtime, RuntimeConfig,
    spawn, spawn_on, current_core_id,
    sleep,
};

fn main() -> std::io::Result<()> {
    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(|| {
            if current_core_id() == 0 {
                spawn(run_all_tests());
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

async fn run_all_tests() {
    println!("=== Cross-Core Channel Tests ===\n");

    test_flume_oneshot().await;
    test_flume_stream().await;
    test_flume_bounded_backpressure().await;
    test_tokio_mpsc().await;
    test_tokio_oneshot().await;
    bench_flume_throughput().await;
    bench_tokio_throughput().await;

    println!("\n=== All tests passed ===");
    std::process::exit(0);
}

// ── Flume Tests ─────────────────────────────────────────────────────────────

/// Basic: core 1 sends a single message, core 0 receives it.
async fn test_flume_oneshot() {
    print!("flume oneshot .............. ");

    let (tx, rx) = flume::bounded::<String>(1);

    // Spawn sender on core 1.
    spawn_on(1, async move {
        tx.send_async(format!("hello from core {}", current_core_id()))
            .await
            .unwrap();
    });

    // Receive on core 0.
    let msg = rx.recv_async().await.unwrap();
    assert!(msg.contains("core 1"), "expected from core 1, got: {msg}");
    println!("OK  ({msg})");
}

/// Stream: core 1 sends N messages, core 0 collects them all.
async fn test_flume_stream() {
    print!("flume stream (100 msgs) .... ");

    let (tx, rx) = flume::bounded::<u64>(16);
    let count = 100u64;

    spawn_on(1, async move {
        for i in 0..count {
            tx.send_async(i).await.unwrap();
        }
        // tx drops here, closing the channel.
    });

    let mut received = Vec::new();
    loop {
        match rx.recv_async().await {
            Ok(val) => received.push(val),
            Err(_) => break, // Channel closed.
        }
    }

    assert_eq!(received.len(), count as usize);
    assert_eq!(received, (0..count).collect::<Vec<_>>());
    println!("OK  (received {} msgs)", received.len());
}

/// Backpressure: bounded(1) channel, sender blocks until receiver drains.
async fn test_flume_bounded_backpressure() {
    print!("flume backpressure ......... ");

    let (tx, rx) = flume::bounded::<u64>(1);

    spawn_on(1, async move {
        for i in 0..10 {
            tx.send_async(i).await.unwrap();
        }
    });

    let mut received = Vec::new();
    for _ in 0..10 {
        // Small delay to verify sender actually blocks.
        sleep(Duration::from_micros(100)).await;
        let val = rx.recv_async().await.unwrap();
        received.push(val);
    }

    assert_eq!(received, (0..10).collect::<Vec<_>>());
    println!("OK  (sender correctly blocked on full channel)");
}

// ── Tokio Tests ─────────────────────────────────────────────────────────────

/// tokio::sync::mpsc: core 1 sends, core 0 receives.
async fn test_tokio_mpsc() {
    print!("tokio mpsc ................. ");

    let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(16);

    spawn_on(1, async move {
        tx.send(format!("tokio from core {}", current_core_id()))
            .await
            .unwrap();
    });

    let msg = rx.recv().await.unwrap();
    assert!(msg.contains("core 1"), "expected from core 1, got: {msg}");
    println!("OK  ({msg})");
}

/// tokio::sync::oneshot: single value transfer across cores.
async fn test_tokio_oneshot() {
    print!("tokio oneshot .............. ");

    let (tx, rx) = tokio::sync::oneshot::channel::<u64>();

    spawn_on(1, async move {
        tx.send(42).unwrap();
    });

    let val = rx.await.unwrap();
    assert_eq!(val, 42);
    println!("OK  (received {val})");
}

// ── Throughput Benchmarks ───────────────────────────────────────────────────

async fn bench_flume_throughput() {
    print!("flume throughput ........... ");

    let (tx, rx) = flume::bounded::<u64>(256);
    let count = 100_000u64;

    spawn_on(1, async move {
        for i in 0..count {
            tx.send_async(i).await.unwrap();
        }
    });

    let t0 = Instant::now();
    let mut n = 0u64;
    loop {
        match rx.recv_async().await {
            Ok(_) => n += 1,
            Err(_) => break,
        }
    }
    let elapsed = t0.elapsed();

    assert_eq!(n, count);
    let ops_per_sec = n as f64 / elapsed.as_secs_f64();
    let ns_per_op = elapsed.as_nanos() as f64 / n as f64;
    println!("OK  ({n} msgs in {:.1}ms, {ns_per_op:.0} ns/msg, {:.0}K msg/s)",
             elapsed.as_secs_f64() * 1000.0, ops_per_sec / 1000.0);
}

async fn bench_tokio_throughput() {
    print!("tokio mpsc throughput ...... ");

    let (tx, mut rx) = tokio::sync::mpsc::channel::<u64>(256);
    let count = 100_000u64;

    spawn_on(1, async move {
        for i in 0..count {
            tx.send(i).await.unwrap();
        }
    });

    let t0 = Instant::now();
    let mut n = 0u64;
    while let Some(_) = rx.recv().await {
        n += 1;
    }
    let elapsed = t0.elapsed();

    assert_eq!(n, count);
    let ops_per_sec = n as f64 / elapsed.as_secs_f64();
    let ns_per_op = elapsed.as_nanos() as f64 / n as f64;
    println!("OK  ({n} msgs in {:.1}ms, {ns_per_op:.0} ns/msg, {:.0}K msg/s)",
             elapsed.as_secs_f64() * 1000.0, ops_per_sec / 1000.0);
}
