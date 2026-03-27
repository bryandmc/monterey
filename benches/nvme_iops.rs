//! nvme_iops — Read-only NVMe passthrough IOPS benchmark.
//!
//! Measures sustained **read** IOPS through io_uring NVMe passthrough
//! (`IORING_OP_URING_CMD`) on a single core.
//!
//! **READ ONLY** — every I/O operation is an NVM Read (opcode 0x02).
//! No writes, flushes, trims, or any other mutating commands are issued.
//!
//! Usage:
//!   cargo bench --bench nvme_iops -- /dev/ng0n1
//!
//! Reports:
//!   - QD=1 sequential read latency with percentile distribution
//!   - Queue depth sweep (QD=1 to QD=128) throughput and IOPS

use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Instant;

use monterey::{nvme_read, spawn, BufferConfig, NvmeDevice, NvmeError, Runtime, RuntimeConfig};

include!("bench_util.rs");

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_ITERS: u64 = 1_000;
const QD1_ITERS: u64 = 50_000;
const QD_SWEEP_ITERS: u64 = 100_000;

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let dev_path = std::env::args()
        .nth(1)
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/dev/ng0n1"));

    // Skip if the device doesn't exist or isn't accessible (e.g. needs sudo).
    if let Err(e) = std::fs::File::open(&dev_path) {
        println!("Skipping nvme_iops: {} ({})", dev_path.display(), e);
        return;
    }

    println!("nvme_iops — read-only NVMe passthrough benchmark");
    println!("device: {}", dev_path.display());
    println!("{}", "─".repeat(72));

    let path = dev_path.clone();
    let config = RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            pools: vec![monterey::FixedPoolTier {
                name: "test",
                count: 256,
                buf_size: 4096,
            }],
            alignment: 4096,
            ..BufferConfig::default()
        },
        init_fn: Some(Arc::new(move || {
            let p = path.clone();
            spawn(run_benchmarks(p));
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start failed");
    join.join().expect("runtime error");
}

// ── Benchmark orchestration ──────────────────────────────────────────────────

async fn run_benchmarks(dev_path: PathBuf) {
    let dev = match NvmeDevice::open(&dev_path).await {
        Ok(d) => d,
        Err(e) => {
            println!("Skipping nvme_iops: {} ({e})", dev_path.display());
            std::process::exit(0);
        }
    };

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

    let blocks_per_4k = (4096 / params.lba_size).max(1) as u16;
    let ns_size = params.ns_size;

    let dev = Rc::new(dev);
    let mut results = Vec::new();

    // ── QD=1 latency distribution ───────────────────────────────────────
    results.push(bench_qd1_latency(&dev, blocks_per_4k, ns_size).await);

    // ── Queue depth sweep ───────────────────────────────────────────────
    for qd in [1, 2, 4, 8, 16, 32, 64, 128] {
        results.push(bench_queue_depth(dev.clone(), qd, blocks_per_4k, ns_size).await);
    }

    // ── Output ──────────────────────────────────────────────────────────
    print_table("nvme_iops — read-only NVMe passthrough", &results);
    write_json("bench-nvme-iops-results.json", &results);

    std::process::exit(0);
}

// ── QD=1 latency ─────────────────────────────────────────────────────────────

/// Measure per-I/O latency distribution at QD=1 (one read at a time).
async fn bench_qd1_latency(dev: &NvmeDevice, blocks_per_io: u16, ns_size: u64) -> BenchResult {
    // Warmup.
    for i in 0..WARMUP_ITERS {
        let lba = i % ns_size;
        match nvme_read(dev, lba, blocks_per_io).await {
            Ok(_) => {}
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  Warmup read error: {e}");
                break;
            }
        }
    }

    // Timed run with per-op latency tracking.
    let mut latencies_ns = Vec::with_capacity(QD1_ITERS as usize);

    for i in 0..QD1_ITERS {
        let lba = i % ns_size;
        let t0 = Instant::now();
        match nvme_read(dev, lba, blocks_per_io).await {
            Ok(_buf) => {
                latencies_ns.push(t0.elapsed().as_nanos() as u64);
            }
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  Read error at LBA {lba}: {e}");
                break;
            }
        }
    }

    if latencies_ns.is_empty() {
        eprintln!("  No successful reads — skipping QD=1 latency.");
        return bench_result("qd1_read_4k", "nvme_read", 0, std::time::Duration::ZERO);
    }

    latencies_ns.sort_unstable();
    let n = latencies_ns.len();
    let total_ns: u64 = latencies_ns.iter().sum();
    let p50 = latencies_ns[n / 2];
    let p99 = latencies_ns[n * 99 / 100];
    let p999 = latencies_ns[n * 999 / 1000];
    let avg = total_ns / n as u64;

    println!("QD=1 sequential read latency (4 KiB):");
    println!("  n={n}  avg={avg}ns  p50={p50}ns  p99={p99}ns  p999={p999}ns");
    println!();

    bench_result_with_throughput(
        "qd1_read_4k",
        "nvme_read",
        n as u64,
        std::time::Duration::from_nanos(total_ns),
        4096,
    )
}

// ── Queue depth sweep ────────────────────────────────────────────────────────

/// Measure throughput at a given queue depth using pipelined reads.
///
/// Spawns `qd` concurrent tasks, each performing sequential reads across
/// a distinct LBA range. All operations are NVM Read — no writes.
async fn bench_queue_depth(
    dev: Rc<NvmeDevice>,
    qd: usize,
    blocks_per_io: u16,
    ns_size: u64,
) -> BenchResult {
    let ios_per_task = QD_SWEEP_ITERS / qd as u64;
    let label = format!("qd{qd}_read_4k");

    if ios_per_task == 0 {
        return bench_result(&label, "nvme_read", 0, std::time::Duration::ZERO);
    }

    // Warmup: sequential reads on the main task.
    let warmup_count = (WARMUP_ITERS / qd as u64).max(16);
    for i in 0..warmup_count {
        let lba = i % ns_size;
        match nvme_read(&dev, lba, blocks_per_io).await {
            Ok(_) => {}
            Err(NvmeError::LbaOutOfRange { .. }) => break,
            Err(e) => {
                eprintln!("  Warmup error: {e}");
                break;
            }
        }
    }

    // Timed run: spawn `qd` tasks, each doing `ios_per_task` sequential reads
    // from a distinct region of the namespace.
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(qd);

    for task_id in 0..qd {
        let d = dev.clone();
        let start_lba = (task_id as u64 * ns_size / qd as u64) % ns_size;

        let handle = spawn(async move {
            let mut completed = 0u64;
            for i in 0..ios_per_task {
                let lba = (start_lba + i * blocks_per_io as u64) % ns_size;
                match nvme_read(&d, lba, blocks_per_io).await {
                    Ok(_) => completed += 1,
                    Err(NvmeError::LbaOutOfRange { .. }) => {
                        // Wrap around if we hit the end.
                        continue;
                    }
                    Err(_) => break,
                }
            }
            completed
        });
        handles.push(handle);
    }

    let mut total_completed: u64 = 0;
    for h in handles {
        total_completed += h.await;
    }
    let elapsed = t0.elapsed();

    bench_result_with_throughput(&label, "nvme_read", total_completed, elapsed, 4096)
}
