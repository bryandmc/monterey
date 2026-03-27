//! nvme_latency — QD=1 latency comparison: IOPOLL vs interrupt-driven.
//!
//! Runs the same NVMe read workloads under IOPOLL mode (kernel spin-polls the
//! device CQ) and interrupt-driven mode (completions via IRQ), comparing
//! per-I/O latency distributions at QD=1.
//!
//! **READ ONLY** — every I/O operation is an NVM Read (opcode 0x02).
//!
//! Usage:
//!   sudo cargo bench --bench nvme_latency -- /dev/ng0n1

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use monterey::{
    nvme_read, spawn, BufferConfig, IoPollConfig, NvmeDevice, NvmeError, RingConfig, Runtime,
    RuntimeConfig,
};

include!("bench_util.rs");

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_ITERS: u64 = 2_000;
const SEQ_ITERS: u64 = 100_000;
const RAND_ITERS: u64 = 100_000;
const SUSTAINED_ITERS: u64 = 200_000;

// ── PRNG ─────────────────────────────────────────────────────────────────────

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn random_lba(state: &mut u64, ns_size: u64, blocks_per_io: u16) -> u64 {
    let max_lba = ns_size.saturating_sub(blocks_per_io as u64);
    if max_lba == 0 {
        return 0;
    }
    xorshift64(state) % max_lba
}

// ── Percentile helpers ───────────────────────────────────────────────────────

fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = ((sorted.len() as f64 * p) as usize).min(sorted.len() - 1);
    sorted[idx]
}

fn print_latency_dist(label: &str, prefix: &str, latencies: &[u64]) {
    let n = latencies.len();
    let total: u64 = latencies.iter().sum();
    let avg = total / n as u64;
    let p50 = percentile(latencies, 0.50);
    let p99 = percentile(latencies, 0.99);
    let p999 = percentile(latencies, 0.999);
    let p9999 = percentile(latencies, 0.9999);
    println!("[{prefix}] {label} (QD=1):");
    println!("  n={n}  avg={avg}ns  p50={p50}ns  p99={p99}ns  p999={p999}ns  p9999={p9999}ns");
    println!();
}

// ── Benchmark functions ──────────────────────────────────────────────────────

async fn bench_seq_read_latency(
    dev: &NvmeDevice,
    prefix: &str,
    blocks_per_4k: u16,
    ns_size: u64,
) -> BenchResult {
    // Warmup.
    for i in 0..WARMUP_ITERS {
        let lba = i % ns_size;
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => {}
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  [{prefix}] seq warmup error: {e}");
                break;
            }
        }
    }

    // Timed run with per-op latency.
    let mut latencies_ns = Vec::with_capacity(SEQ_ITERS as usize);
    for i in 0..SEQ_ITERS {
        let lba = i % ns_size;
        let t0 = Instant::now();
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => latencies_ns.push(t0.elapsed().as_nanos() as u64),
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  [{prefix}] seq read error at LBA {lba}: {e}");
                break;
            }
        }
    }

    if latencies_ns.is_empty() {
        return bench_result(
            &format!("{prefix}_seq_4k"),
            "nvme_latency",
            0,
            Duration::ZERO,
        );
    }

    latencies_ns.sort_unstable();
    let total_ns: u64 = latencies_ns.iter().sum();
    print_latency_dist("Sequential 4K read latency", prefix, &latencies_ns);

    let mut r = bench_result_with_throughput(
        &format!("{prefix}_seq_4k"),
        "nvme_latency",
        latencies_ns.len() as u64,
        Duration::from_nanos(total_ns),
        4096,
    );
    r.p50_ns = Some(percentile_f64(&latencies_ns, 0.50));
    r.p99_ns = Some(percentile_f64(&latencies_ns, 0.99));
    r.p999_ns = Some(percentile_f64(&latencies_ns, 0.999));
    r
}

async fn bench_rand_read_latency(
    dev: &NvmeDevice,
    prefix: &str,
    blocks_per_4k: u16,
    ns_size: u64,
) -> BenchResult {
    let mut rng = 0xDEAD_BEEF_CAFE_BABEu64;

    // Warmup.
    for _ in 0..WARMUP_ITERS {
        let lba = random_lba(&mut rng, ns_size, blocks_per_4k);
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => {}
            Err(NvmeError::LbaOutOfRange { .. }) => {}
            Err(e) => {
                eprintln!("  [{prefix}] rand warmup error: {e}");
                break;
            }
        }
    }

    // Timed run with per-op latency.
    let mut latencies_ns = Vec::with_capacity(RAND_ITERS as usize);
    for _ in 0..RAND_ITERS {
        let lba = random_lba(&mut rng, ns_size, blocks_per_4k);
        let t0 = Instant::now();
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => latencies_ns.push(t0.elapsed().as_nanos() as u64),
            Err(NvmeError::LbaOutOfRange { .. }) => {}
            Err(e) => {
                eprintln!("  [{prefix}] rand read error: {e}");
                break;
            }
        }
    }

    if latencies_ns.is_empty() {
        return bench_result(
            &format!("{prefix}_rand_4k"),
            "nvme_latency",
            0,
            Duration::ZERO,
        );
    }

    latencies_ns.sort_unstable();
    let total_ns: u64 = latencies_ns.iter().sum();
    print_latency_dist("Random 4K read latency", prefix, &latencies_ns);

    let mut r = bench_result_with_throughput(
        &format!("{prefix}_rand_4k"),
        "nvme_latency",
        latencies_ns.len() as u64,
        Duration::from_nanos(total_ns),
        4096,
    );
    r.p50_ns = Some(percentile_f64(&latencies_ns, 0.50));
    r.p99_ns = Some(percentile_f64(&latencies_ns, 0.99));
    r.p999_ns = Some(percentile_f64(&latencies_ns, 0.999));
    r
}

async fn bench_sustained_qd1(
    dev: &NvmeDevice,
    prefix: &str,
    blocks_per_4k: u16,
    ns_size: u64,
) -> BenchResult {
    // Warmup.
    for i in 0..WARMUP_ITERS {
        let lba = i % ns_size;
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => {}
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  [{prefix}] sustained warmup error: {e}");
                break;
            }
        }
    }

    // Wall-clock only — no per-I/O timing overhead.
    let mut completed = 0u64;
    let t0 = Instant::now();
    for i in 0..SUSTAINED_ITERS {
        let lba = i % ns_size;
        match nvme_read(dev, lba, blocks_per_4k).await {
            Ok(_) => completed += 1,
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  [{prefix}] sustained read error: {e}");
                break;
            }
        }
    }
    let elapsed = t0.elapsed();

    let iops = completed as f64 / elapsed.as_secs_f64();
    println!(
        "[{prefix}] Sustained QD=1 IOPS: {iops:.0} ({completed} ops in {:.3}s)",
        elapsed.as_secs_f64()
    );
    println!();

    bench_result_with_throughput(
        &format!("{prefix}_sustained_4k"),
        "nvme_latency",
        completed,
        elapsed,
        4096,
    )
}

// ── Phase orchestration ──────────────────────────────────────────────────────

async fn run_latency_tests(
    prefix: &str,
    dev_path: PathBuf,
    print_params: bool,
) -> Vec<BenchResult> {
    let dev = match NvmeDevice::open(&dev_path).await {
        Ok(d) => d,
        Err(e) => {
            eprintln!("[{prefix}] Failed to open {}: {e}", dev_path.display());
            return Vec::new();
        }
    };

    if print_params {
        let params = dev.params();
        println!("Device parameters:");
        println!("  LBA size:  {} B", params.lba_size);
        println!(
            "  Namespace: {} blocks ({:.1} GiB)",
            params.ns_size,
            params.ns_size as f64 * params.lba_size as f64 / (1024.0 * 1024.0 * 1024.0)
        );
        println!("  MDTS:      {} B", params.mdts);
        println!();
    }

    let params = dev.params();
    let blocks_per_4k = (4096 / params.lba_size).max(1) as u16;
    let ns_size = params.ns_size;

    let mut results = Vec::new();
    results.push(bench_seq_read_latency(&dev, prefix, blocks_per_4k, ns_size).await);
    results.push(bench_rand_read_latency(&dev, prefix, blocks_per_4k, ns_size).await);
    results.push(bench_sustained_qd1(&dev, prefix, blocks_per_4k, ns_size).await);
    results
}

fn run_phase(
    config: RuntimeConfig,
    prefix: &'static str,
    dev_path: PathBuf,
    print_params: bool,
) -> Option<Vec<BenchResult>> {
    let results = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));

    let results2 = results.clone();
    let done2 = done.clone();

    let mut cfg = config;
    cfg.core_count = 1;
    cfg.buffers = BufferConfig {
        pools: vec![monterey::FixedPoolTier {
            name: "test",
            count: 256,
            buf_size: 4096,
        }],
        alignment: 4096,
        ..BufferConfig::default()
    };
    cfg.init_fn = Some(Arc::new(move || {
        let results = results2.clone();
        let done = done2.clone();
        let dev_path = dev_path.clone();
        spawn(async move {
            let r = run_latency_tests(prefix, dev_path, print_params).await;
            *results.lock().unwrap() = r;
            done.store(true, Ordering::SeqCst);
        });
    }));

    let (_handle, _join) = match Runtime::start(cfg) {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("[nvme_latency] skipping {prefix} phase: {e}");
            return None;
        }
    };

    let start = Instant::now();
    while !done.load(Ordering::SeqCst) {
        if start.elapsed() > Duration::from_secs(120) {
            eprintln!("[nvme_latency] {prefix} phase timed out");
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }

    std::thread::sleep(Duration::from_millis(100));

    let r = std::mem::take(&mut *results.lock().unwrap());
    Some(r)
}

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let dev_path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/dev/ng0n1"));

    // Skip if the device doesn't exist or isn't accessible (e.g. needs sudo).
    if let Err(e) = std::fs::File::open(&dev_path) {
        println!("Skipping nvme_latency: {} ({})", dev_path.display(), e);
        return;
    }

    println!("nvme_latency — QD=1 latency: IOPOLL vs interrupt-driven");
    println!("device: {}", dev_path.display());
    println!("{}", "─".repeat(72));

    let mut all_results = Vec::new();

    // Phase 1: IOPOLL — NVMe I/O routes to the IOPOLL ring, kernel spin-polls.
    println!("\n[nvme_latency] Phase 1: IOPOLL mode");
    let iopoll_config = RuntimeConfig {
        ring: RingConfig {
            iopoll: Some(IoPollConfig::default()),
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };
    if let Some(results) = run_phase(iopoll_config, "iopoll", dev_path.clone(), true) {
        all_results.extend(results);
    }

    // Phase 2: Interrupt — NVMe I/O falls back to main ring, IRQ-driven.
    println!("[nvme_latency] Phase 2: interrupt mode");
    let intr_config = RuntimeConfig {
        ring: RingConfig {
            iopoll: None,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    };
    if let Some(results) = run_phase(intr_config, "intr", dev_path, false) {
        all_results.extend(results);
    }

    if all_results.is_empty() {
        println!("[nvme_latency] No results collected — skipping.");
        return;
    }

    print_table("nvme_latency — IOPOLL vs interrupt (QD=1)", &all_results);
    write_json("bench-nvme-latency-results.json", &all_results);

    std::process::exit(0);
}
