//! Unified channel benchmark — all monterey channel types head-to-head.
//!
//! Tests intra-core (!Send) and cross-core (Send) channels with consistent
//! methodology for direct comparison.
//!
//! Usage:
//!   cargo bench --bench channels --features full

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{current_core_id, spawn, BufferPool, Runtime, RuntimeConfig, DEFAULT_POOL};

const INTRA_MESSAGES: u64 = 2_000_000;
const CROSS_MESSAGES: u64 = 2_000_000;
const CROSS_MSGRING: u64 = 10_000; // MSG_RING is ~600ns/msg, keep count low
const BUF_MESSAGES: u64 = 10_000;

fn main() {
    let core_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);

    if core_count < 2 {
        eprintln!("channels bench requires >= 2 cores (found {core_count})");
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
                    run_all().await;
                    done.store(true, Ordering::SeqCst);
                });
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_h, _j) = Runtime::start(config).unwrap();
    while !done.load(Ordering::SeqCst) {
        std::thread::sleep(Duration::from_millis(10));
    }
    std::thread::sleep(Duration::from_millis(50));
}

#[repr(C)]
struct Payload {
    _id: u64,
    _data: [u8; 56], // 64 bytes total
}

fn print_header(section: &str) {
    println!();
    println!("  {section}");
    println!(
        "{:<40} {:>10} {:>12} {:>12}",
        "  Channel", "ns/msg", "M msg/sec", "messages"
    );
    println!("{}", "-".repeat(78));
}

fn print_result(name: &str, count: u64, elapsed: Duration) {
    let ns = elapsed.as_nanos() as f64 / count as f64;
    let mps = count as f64 / elapsed.as_secs_f64() / 1_000_000.0;
    println!("  {name:<38} {ns:>10.1} {mps:>12.2} {count:>12}");
}

async fn run_all() {
    println!();
    println!("Monterey Channel Benchmark");
    println!("{}", "=".repeat(78));

    // ── A. Intra-core (same core, !Send) ─────────────────────────────────

    print_header("A. Intra-core (!Send, zero atomics) — sender & receiver on same core");

    // bounded(64)
    {
        let (tx, mut rx) = monterey::bounded::<u64>(64);
        spawn(async move {
            for i in 0..INTRA_MESSAGES {
                tx.send(i).await;
            }
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < INTRA_MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("bounded(64) u64", n, t0.elapsed());
    }

    // bounded(1024)
    {
        let (tx, mut rx) = monterey::bounded::<u64>(1024);
        spawn(async move {
            for i in 0..INTRA_MESSAGES {
                tx.send(i).await;
            }
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < INTRA_MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("bounded(1024) u64", n, t0.elapsed());
    }

    // unbounded
    {
        let (tx, mut rx) = monterey::unbounded::<u64>();
        spawn(async move {
            for i in 0..INTRA_MESSAGES {
                tx.send(i);
            }
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < INTRA_MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("unbounded u64", n, t0.elapsed());
    }

    // oneshot (create+send+recv per iteration)
    {
        let oneshot_count = 100_000u64;
        let t0 = Instant::now();
        for i in 0..oneshot_count {
            let (tx, rx) = monterey::oneshot::<u64>();
            tx.send(i).ok();
            let _ = rx.await;
        }
        print_result("oneshot u64 (create+send+recv)", oneshot_count, t0.elapsed());
    }

    // ── B. Cross-core (Send, 2 cores) ────────────────────────────────────

    print_header("B. Cross-core (Send, core 1 → core 0)");

    // spsc u64
    {
        let (tx, mut rx) = monterey::spsc_channel::<u64>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for i in 0..CROSS_MESSAGES {
                    while tx.try_send(i).is_err() {
                        monterey::yield_now().await;
                    }
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < CROSS_MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("spsc(8192) u64", n, t0.elapsed());
    }

    // spsc struct
    {
        let (tx, mut rx) = monterey::spsc_channel::<Payload>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for i in 0..CROSS_MESSAGES {
                    loop {
                        match tx.try_send(Payload {
                            _id: i,
                            _data: [0xAB; 56],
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
        while n < CROSS_MESSAGES {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("spsc(8192) 64B struct", n, t0.elapsed());
    }

    // cross_channel SPSC u64 (MSG_RING based)
    {
        let (tx, rx) = monterey::cross_channel::<u64>(0);
        monterey::spawn_on(1, async move {
            spawn(async move {
                for i in 0..CROSS_MSGRING {
                    tx.send(i);
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < CROSS_MSGRING {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("cross_channel (MSG_RING) u64", n, t0.elapsed());
    }

    // cross_channel MPSC u64 (MSG_RING based)
    {
        let (tx, rx) = monterey::cross_channel_mpsc::<u64>(0);
        let tx2 = tx.clone();
        let half = CROSS_MSGRING / 2;
        monterey::spawn_on(1, async move {
            spawn(async move {
                for i in 0..half {
                    tx.send(i);
                }
            });
            spawn(async move {
                for i in half..CROSS_MSGRING {
                    tx2.send(i);
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < CROSS_MSGRING {
            if rx.recv().await.is_some() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("cross_channel_mpsc (MSG_RING) u64", n, t0.elapsed());
    }

    // ── C. Buffer transfer (lease_channel) ───────────────────────────────

    print_header("C. Buffer transfer (acquire + fill + send + recv + drop)");

    // lease_channel
    {
        let (tx, mut rx) = monterey::lease_channel(4096);
        monterey::spawn_on(1, async move {
            spawn(async move {
                let mut tx = tx;
                for _ in 0..BUF_MESSAGES {
                    let mut buf = monterey::acquire_buf().await;
                    buf.as_mut_slice()[..8].copy_from_slice(&42u64.to_le_bytes());
                    buf.set_len(8);
                    tx.send(buf).ok();
                }
            });
        });
        monterey::yield_now().await;
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < BUF_MESSAGES {
            match rx.recv().await {
                Some(local) => {
                    assert_eq!(local.len(), 8);
                    n += 1;
                }
                None => break,
            }
        }
        // Wait for buffers to return to origin pool.
        monterey::sleep(Duration::from_millis(100)).await;
        let avail = monterey::waiting_pool(DEFAULT_POOL).borrow().available();
        let total = monterey::waiting_pool(DEFAULT_POOL).borrow().capacity();
        print_result("lease_channel (zero-copy)", n, t0.elapsed());
        println!("  Pool recovery: {avail}/{total} buffers returned");
    }

    // ── D. Flume baseline (third-party, cross-core) ──────────────────────

    print_header("D. Flume baseline (third-party, cross-core)");

    {
        let (tx, rx) = flume::bounded::<u64>(8192);
        monterey::spawn_on(1, async move {
            spawn(async move {
                for i in 0..CROSS_MESSAGES {
                    let _ = tx.send_async(i).await;
                }
            });
        });
        let t0 = Instant::now();
        let mut n = 0u64;
        while n < CROSS_MESSAGES {
            if rx.recv_async().await.is_ok() {
                n += 1;
            } else {
                break;
            }
        }
        print_result("flume bounded(8192) u64", n, t0.elapsed());
    }

    println!();
    println!("{}", "=".repeat(78));
    println!("  Legend:");
    println!("    Intra-core: !Send, zero atomics, single-threaded (fastest possible)");
    println!("    SPSC:       Send, lock-free atomic ring, ~5-15ns (cross-core fast path)");
    println!("    MSG_RING:   Send, kernel-mediated, ~600ns (fire-and-forget, any topology)");
    println!("    lease:      SPSC + buffer registration (zero-copy I/O transfer)");
    println!();
}
