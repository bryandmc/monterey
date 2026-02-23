//! Benchmark suite for sync primitives.
//!
//! Compares userspace locks (Mutex, RwLock, Semaphore, Notify) with
//! kernel futex-backed locks (FutexMutex, FutexCondvar).
//!
//! Categories:
//!   sync_uncontended — fast-path lock/unlock with no waiters
//!   sync_contended   — multiple tasks competing for the same lock
//!   sync_signal      — notification / condvar ping-pong
//!
//! Usage:
//!   cargo bench --bench sync

use std::sync::Arc;
use std::time::Instant;

use monterey::{
    FutexCondvar, FutexMutex, Mutex, Notify, RwLock, Runtime, RuntimeConfig, Semaphore, spawn,
};

const WARMUP_ITERS: u64 = 10_000;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_suite());
        })),
        ..RuntimeConfig::default()
    };
    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_suite() {
    let mut results = Vec::new();

    // ── Uncontended ──────────────────────────────────────────────────────
    eprintln!("[sync] mutex_uncontended...");
    results.push(bench_mutex_uncontended().await);
    eprintln!("[sync] futex_mutex_uncontended...");
    results.push(bench_futex_mutex_uncontended().await);
    eprintln!("[sync] rwlock_read_uncontended...");
    results.push(bench_rwlock_read_uncontended().await);
    eprintln!("[sync] rwlock_write_uncontended...");
    results.push(bench_rwlock_write_uncontended().await);
    eprintln!("[sync] semaphore_uncontended...");
    results.push(bench_semaphore_uncontended().await);

    // ── Contended ────────────────────────────────────────────────────────
    eprintln!("[sync] mutex_contended_2...");
    results.push(bench_mutex_contended(2).await);
    eprintln!("[sync] futex_mutex_contended_2...");
    results.push(bench_futex_mutex_contended(2).await);
    eprintln!("[sync] mutex_contended_10...");
    results.push(bench_mutex_contended(10).await);
    eprintln!("[sync] futex_mutex_contended_10...");
    results.push(bench_futex_mutex_contended(10).await);

    // ── Signal ───────────────────────────────────────────────────────────
    eprintln!("[sync] notify_ping_pong...");
    results.push(bench_notify_ping_pong().await);
    eprintln!("[sync] condvar_ping_pong...");
    results.push(bench_condvar_ping_pong().await);

    print_table("monterey sync benchmark", &results);
    write_json("bench-sync-results.json", &results);

    std::process::exit(0);
}

// ── Uncontended benchmarks ───────────────────────────────────────────────────

async fn bench_mutex_uncontended() -> BenchResult {
    const ITERS: u64 = 1_000_000;
    let m = Mutex::new(0u64);

    // Warmup.
    for _ in 0..WARMUP_ITERS {
        let mut g = m.lock().await;
        *g += 1;
        drop(g);
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let mut g = m.lock().await;
        *g += 1;
        drop(g);
    }
    bench_result("mutex_uncontended", "sync_uncontended", ITERS, t0.elapsed())
}

async fn bench_futex_mutex_uncontended() -> BenchResult {
    const ITERS: u64 = 1_000_000;
    let m = FutexMutex::new(0u64);

    // Warmup.
    for _ in 0..WARMUP_ITERS {
        let mut g = m.lock().await;
        *g += 1;
        drop(g);
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let mut g = m.lock().await;
        *g += 1;
        drop(g);
    }
    bench_result("futex_mutex_uncontended", "sync_uncontended", ITERS, t0.elapsed())
}

async fn bench_rwlock_read_uncontended() -> BenchResult {
    const ITERS: u64 = 1_000_000;
    let lock = RwLock::new(42u64);

    for _ in 0..WARMUP_ITERS {
        let g = lock.read().await;
        std::hint::black_box(*g);
        drop(g);
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let g = lock.read().await;
        std::hint::black_box(*g);
        drop(g);
    }
    bench_result("rwlock_read_uncontended", "sync_uncontended", ITERS, t0.elapsed())
}

async fn bench_rwlock_write_uncontended() -> BenchResult {
    const ITERS: u64 = 1_000_000;
    let lock = RwLock::new(0u64);

    for _ in 0..WARMUP_ITERS {
        let mut g = lock.write().await;
        *g += 1;
        drop(g);
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let mut g = lock.write().await;
        *g += 1;
        drop(g);
    }
    bench_result("rwlock_write_uncontended", "sync_uncontended", ITERS, t0.elapsed())
}

async fn bench_semaphore_uncontended() -> BenchResult {
    const ITERS: u64 = 1_000_000;
    let sem = Semaphore::new(1);

    for _ in 0..WARMUP_ITERS {
        let p = sem.acquire(1).await;
        drop(p);
    }

    let t0 = Instant::now();
    for _ in 0..ITERS {
        let p = sem.acquire(1).await;
        drop(p);
    }
    bench_result("semaphore_uncontended", "sync_uncontended", ITERS, t0.elapsed())
}

// ── Contended benchmarks ─────────────────────────────────────────────────────

async fn bench_mutex_contended(n_tasks: u64) -> BenchResult {
    const OPS_PER_TASK: u64 = 100_000;
    let total_ops = OPS_PER_TASK * n_tasks;
    let m = Mutex::new(0u64);
    // Alias via raw pointer — all tasks live on the same single-threaded core.
    let m_ptr = &m as *const Mutex<u64>;

    // Warmup.
    {
        let handles: Vec<_> = (0..n_tasks)
            .map(|_| {
                let mp = m_ptr;
                spawn(async move {
                    let m = unsafe { &*mp };
                    for _ in 0..1_000u64 {
                        let mut g = m.lock().await;
                        *g += 1;
                        drop(g);
                    }
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..n_tasks)
        .map(|_| {
            let mp = m_ptr;
            spawn(async move {
                let m = unsafe { &*mp };
                for _ in 0..OPS_PER_TASK {
                    let mut g = m.lock().await;
                    *g += 1;
                    drop(g);
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    assert_eq!(*m.lock().await, total_ops + n_tasks * 1_000);

    bench_result(
        &format!("mutex_contended_{n_tasks}"),
        "sync_contended",
        total_ops,
        elapsed,
    )
}

async fn bench_futex_mutex_contended(n_tasks: u64) -> BenchResult {
    const OPS_PER_TASK: u64 = 100_000;
    let total_ops = OPS_PER_TASK * n_tasks;
    let m = FutexMutex::new(0u64);
    let m_ptr = &m as *const FutexMutex<u64>;

    // Warmup.
    {
        let handles: Vec<_> = (0..n_tasks)
            .map(|_| {
                let mp = m_ptr;
                spawn(async move {
                    let m = unsafe { &*mp };
                    for _ in 0..1_000u64 {
                        let mut g = m.lock().await;
                        *g += 1;
                        drop(g);
                    }
                })
            })
            .collect();
        for h in handles {
            h.await;
        }
    }

    let t0 = Instant::now();
    let handles: Vec<_> = (0..n_tasks)
        .map(|_| {
            let mp = m_ptr;
            spawn(async move {
                let m = unsafe { &*mp };
                for _ in 0..OPS_PER_TASK {
                    let mut g = m.lock().await;
                    *g += 1;
                    drop(g);
                }
            })
        })
        .collect();
    for h in handles {
        h.await;
    }
    let elapsed = t0.elapsed();

    assert_eq!(*m.lock().await, total_ops + n_tasks * 1_000);

    bench_result(
        &format!("futex_mutex_contended_{n_tasks}"),
        "sync_contended",
        total_ops,
        elapsed,
    )
}

// ── Helpers ──────────────────────────────────────────────────────────────────

/// Yield once so the executor can run other ready tasks.
async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

// ── Signal benchmarks ────────────────────────────────────────────────────────

async fn bench_notify_ping_pong() -> BenchResult {
    const ROUNDS: u64 = 100_000;
    let a = Notify::new();
    let b = Notify::new();
    let a_ptr = &a as *const Notify;
    let b_ptr = &b as *const Notify;

    // Helper: run one round of ping-pong.
    // Pinger yields first so ponger can register on `a.notified()`.
    async fn run_ping_pong(a_ptr: *const Notify, b_ptr: *const Notify, rounds: u64) {
        let ponger = spawn(async move {
            let a = unsafe { &*a_ptr };
            let b = unsafe { &*b_ptr };
            for _ in 0..rounds {
                a.notified().await;
                b.notify_one();
            }
        });
        let pinger = spawn(async move {
            let a = unsafe { &*a_ptr };
            let b = unsafe { &*b_ptr };
            // Yield so ponger registers on a.notified() first.
            yield_now().await;
            for _ in 0..rounds {
                a.notify_one();
                b.notified().await;
            }
        });
        ponger.await;
        pinger.await;
    }

    // Warmup.
    run_ping_pong(a_ptr, b_ptr, 1_000).await;

    let t0 = Instant::now();
    run_ping_pong(a_ptr, b_ptr, ROUNDS).await;
    let elapsed = t0.elapsed();

    // Each round = 2 signal ops (notify + notified on each side).
    bench_result("notify_ping_pong", "sync_signal", ROUNDS * 2, elapsed)
}

async fn bench_condvar_ping_pong() -> BenchResult {
    const ROUNDS: u64 = 100_000;
    let m = FutexMutex::new(false);
    let cv = FutexCondvar::new();
    let m_ptr = &m as *const FutexMutex<bool>;
    let cv_ptr = &cv as *const FutexCondvar;

    // Protocol:
    //   Pinger: set flag=true, notify, wait for flag=false
    //   Ponger: wait for flag=true, set flag=false, notify
    // The condvar's while-loop handles the initial race (pinger runs first,
    // sets flag before ponger has called wait — ponger sees flag=true and
    // proceeds without blocking).
    async fn run_condvar_ping_pong(
        m_ptr: *const FutexMutex<bool>,
        cv_ptr: *const FutexCondvar,
        rounds: u64,
    ) {
        let pinger = spawn(async move {
            let m = unsafe { &*m_ptr };
            let cv = unsafe { &*cv_ptr };
            for _ in 0..rounds {
                let mut g = m.lock().await;
                *g = true;
                cv.notify_one();
                while *g {
                    g = cv.wait(g).await;
                }
            }
        });
        let ponger = spawn(async move {
            let m = unsafe { &*m_ptr };
            let cv = unsafe { &*cv_ptr };
            for _ in 0..rounds {
                let mut g = m.lock().await;
                while !*g {
                    g = cv.wait(g).await;
                }
                *g = false;
                cv.notify_one();
            }
        });
        ponger.await;
        pinger.await;
    }

    // Warmup.
    run_condvar_ping_pong(m_ptr, cv_ptr, 1_000).await;

    let t0 = Instant::now();
    run_condvar_ping_pong(m_ptr, cv_ptr, ROUNDS).await;
    let elapsed = t0.elapsed();

    bench_result("condvar_ping_pong", "sync_signal", ROUNDS * 2, elapsed)
}
