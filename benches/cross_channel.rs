//! Cross-core channel throughput benchmark.
//!
//! All benchmarks run in a single 2-core runtime to avoid global state
//! interference between runtime instances.
//!
//! Usage:
//!   cargo bench --bench cross_channel

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use monterey::{current_core_id, spawn, BufferPool, Runtime, RuntimeConfig, DEFAULT_POOL};

const MESSAGES: u64 = 2_000_000;
const BUF_MESSAGES: u64 = 10_000;

fn main() {
    let core_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    if core_count < 2 {
        eprintln!("cross_channel bench requires >= 2 cores (found {core_count})");
        return;
    }

    let done = Arc::new(AtomicBool::new(false));
    let done2 = done.clone();

    let config = RuntimeConfig {
        core_count: 2,
        init_fn: Some(Arc::new(move || {
            if current_core_id() == 0 {
                let done = done2.clone();
                spawn(async move {
                    run_all_benchmarks().await;
                    done.store(true, Ordering::SeqCst);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).unwrap();
    while !done.load(Ordering::SeqCst) {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    std::thread::sleep(std::time::Duration::from_millis(50));
}

struct Payload {
    _id: u64,
    _data: [u8; 64],
}

async fn run_all_benchmarks() {
    println!("Cross-core channel benchmark (async producer + async consumer, 2 cores)");
    println!("{}", "=".repeat(72));
    println!(
        "{:<30} {:>12} {:>12} {:>12}",
        "Benchmark", "ns/msg", "M msg/sec", "messages"
    );
    println!("{}", "-".repeat(72));

    // ── SPSC u64 ─────────────────────────────────────────────────────────
    {
        let (tx, mut rx) = monterey::spsc_channel::<u64>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for i in 0..MESSAGES {
                    while tx.try_send(i).is_err() {
                        monterey::yield_now().await;
                    }
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("monterey spsc u64", n, t0.elapsed());
    }

    // ── SPSC struct ──────────────────────────────────────────────────────
    {
        let (tx, mut rx) = monterey::spsc_channel::<Payload>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for i in 0..MESSAGES {
                    loop {
                        match tx.try_send(Payload {
                            _id: i,
                            _data: [0xAB; 64],
                        }) {
                            Ok(()) => break,
                            Err(monterey::spsc::TrySendError::Full(_)) => {
                                monterey::yield_now().await
                            }
                            Err(_) => break,
                        }
                    }
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("monterey spsc struct", n, t0.elapsed());
    }

    // ── Flume bounded u64 ────────────────────────────────────────────────
    {
        let (tx, rx) = flume::bounded::<u64>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                for i in 0..MESSAGES {
                    let _ = tx.send_async(i).await;
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < MESSAGES {
            if rx.recv_async().await.is_ok() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("flume bounded u64", n, t0.elapsed());
    }

    // ── Flume bounded struct ─────────────────────────────────────────────
    {
        let (tx, rx) = flume::bounded::<Payload>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                for i in 0..MESSAGES {
                    let _ = tx
                        .send_async(Payload {
                            _id: i,
                            _data: [0xAB; 64],
                        })
                        .await;
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < MESSAGES {
            if rx.recv_async().await.is_ok() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("flume bounded struct", n, t0.elapsed());
    }

    println!("{}", "-".repeat(72));
    println!("  Buffer transfer ({BUF_MESSAGES} msgs: acquire + fill + send + recv + return)");
    println!("{}", "-".repeat(72));

    // ── monterey buffer_channel ──────────────────────────────────────────
    {
        let (tx, mut rx) = monterey::buffer_channel();
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for _ in 0..BUF_MESSAGES {
                    let mut buf = monterey::acquire_buf().await;
                    buf.as_mut_slice()[..8].copy_from_slice(&42u64.to_le_bytes());
                    buf.set_len(8);
                    tx.send(buf, DEFAULT_POOL);
                }
            });
        });
        // Give spawn_on a moment to deliver.
        monterey::yield_now().await;
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < BUF_MESSAGES {
            match rx.recv().await {
                Some(_) => n += 1,
                None => break,
            }
        }
        print_result("monterey buffer_channel", n, t0.elapsed());
    }

    println!("{}", "=".repeat(72));

    std::process::exit(0);
}

fn print_result(name: &str, count: u64, elapsed: std::time::Duration) {
    let ns = elapsed.as_nanos() as f64 / count as f64;
    let mps = count as f64 / elapsed.as_secs_f64() / 1_000_000.0;
    println!("{:<30} {:>12.1} {:>12.1} {:>12}", name, ns, mps, count);
}
