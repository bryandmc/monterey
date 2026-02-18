//! multi_core_nvme — Parallel NVMe I/O across all available cores.
//!
//! Each core independently opens the NVMe device and issues read I/O
//! in parallel. This demonstrates the shared-nothing architecture:
//! no cross-core synchronization, no shared buffer pools, each core
//! has its own io_uring and buffer pool.
//!
//! Usage:
//!   cargo run --example multi_core_nvme -- /dev/ng0n1 [lba_count]
//!   Default: /dev/ng0n1, 64 LBAs per core

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    Runtime, RuntimeConfig,
    NvmeDevice, NvmeError,
    nvme_read,
    spawn,
    current_core_id,
    sleep,
};

fn main() -> std::io::Result<()> {
    let dev_path = PathBuf::from(
        std::env::args()
            .nth(1)
            .unwrap_or_else(|| "/dev/ng0n1".to_string()),
    );
    let lba_count: u64 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(64);

    let core_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(2)
        .min(8); // Cap at 8 for demo.

    println!(
        "multi_core_nvme: {core_count} cores × {lba_count} LBAs on {}",
        dev_path.display()
    );

    let dev_path = Arc::new(dev_path);
    let config = RuntimeConfig {
        core_count,
        init_fn: Some(Arc::new({
            let dev_path = Arc::clone(&dev_path);
            move || {
                let dev_path = (*dev_path).clone();
                spawn(nvme_bench_core(dev_path, lba_count));
            }
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config)?;
    join.join()
}

/// Per-core NVMe benchmark workload.
///
/// Each core independently opens the device and issues sequential reads
/// starting from LBA 0, measuring throughput and latency.
async fn nvme_bench_core(dev_path: PathBuf, lba_count: u64) {
    let core_id = current_core_id();

    // Open the NVMe device on this core.
    let dev = match NvmeDevice::open(&dev_path).await {
        Ok(d) => d,
        Err(e) => {
            eprintln!("[core {core_id}] Failed to open device: {e:?}");
            return;
        }
    };

    let params = dev.params();
    let lba_size = params.lba_size;

    println!(
        "[core {core_id}] Device open — LBA size: {lba_size} B, \
         namespace: {} blocks",
        params.ns_size,
    );

    // ── Sequential reads ──────────────────────────────────────────────────────

    let start = Instant::now();
    let mut total_bytes: u64 = 0;
    let mut errors: u64 = 0;

    for lba in 0..lba_count {
        match nvme_read(&dev, lba, 1).await {
            Ok(buf) => {
                total_bytes += buf.len() as u64;
            }
            Err(NvmeError::LbaOutOfRange { .. }) => break, // Past end of device.
            Err(e) if e.is_retryable() => {
                // Back off briefly and retry (application controls retry policy).
                sleep(Duration::from_micros(100)).await;
                errors += 1;
            }
            Err(e) => {
                eprintln!("[core {core_id}] Read LBA {lba} failed: {e:?}");
                errors += 1;
            }
        }
    }

    let elapsed = start.elapsed();
    let throughput_mb = (total_bytes as f64) / elapsed.as_secs_f64() / 1024.0 / 1024.0;
    let iops = (lba_count as f64) / elapsed.as_secs_f64();

    println!(
        "[core {core_id}] {lba_count} reads in {:.2}ms — \
         {throughput_mb:.1} MiB/s, {iops:.0} IOPS, {errors} errors",
        elapsed.as_secs_f64() * 1000.0,
    );
}
