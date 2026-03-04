//! nvme_bench — Standalone NVMe benchmark tool.
//!
//! A full-featured CLI tool for benchmarking NVMe devices through the
//! monterey io_uring passthrough path. Reports IOPS, throughput, and
//! latency percentiles for a variety of access patterns.
//!
//! Usage:
//!   nvme_bench [OPTIONS] <device>
//!
//! Options:
//!   --read              Read-only workload (default)
//!   --write             Write-only workload
//!   --readwrite <R:W>   Mixed read/write (e.g., "70:30")
//!   --bs <bytes>        I/O block size (default: 4096)
//!   --qd <n>            Queue depth (default: 32)
//!   --iodepth <n>       Alias for --qd
//!   --duration <secs>   Benchmark duration in seconds (default: 30)
//!   --warmup <secs>     Warmup duration in seconds (default: 5)
//!   --cores <n>         Number of cores to use (default: 1)
//!   --sequential        Sequential access pattern (default)
//!   --random            Random access pattern
//!   --fua               Force-unit-access on writes (bypass VWC)
//!   --json              JSON output for scripting

use std::path::PathBuf;
use std::time::{Duration, Instant};

use monterey::{
    acquire_buf, current_core_id, nvme_read, nvme_write, nvme_write_fua, BufferConfig,
    FixedBufferPool, NvmeDevice, NvmeError, Runtime, RuntimeConfig, SharedBufferPool,
};

fn main() {
    let config = parse_args();
    run_bench(config);
}

/// Parsed benchmark configuration.
#[derive(Debug)]
struct BenchConfig {
    device: PathBuf,
    mode: IoMode,
    block_size: usize,
    queue_depth: usize,
    duration: Duration,
    warmup: Duration,
    cores: usize,
    access_pattern: AccessPattern,
    fua: bool,
    json_output: bool,
}

#[derive(Debug, Clone, Copy)]
enum IoMode {
    Read,
    Write,
    Mixed { read_pct: u8 },
}

#[derive(Debug, Clone, Copy)]
enum AccessPattern {
    Sequential,
    Random,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            device: PathBuf::from("/dev/ng0n1"),
            mode: IoMode::Read,
            block_size: 4096,
            queue_depth: 32,
            duration: Duration::from_secs(30),
            warmup: Duration::from_secs(5),
            cores: 1,
            access_pattern: AccessPattern::Sequential,
            fua: false,
            json_output: false,
        }
    }
}

fn parse_args() -> BenchConfig {
    let mut cfg = BenchConfig::default();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;

    while i < args.len() {
        match args[i].as_str() {
            "--read" => cfg.mode = IoMode::Read,
            "--write" => cfg.mode = IoMode::Write,
            "--sequential" => cfg.access_pattern = AccessPattern::Sequential,
            "--random" => cfg.access_pattern = AccessPattern::Random,
            "--fua" => cfg.fua = true,
            "--json" => cfg.json_output = true,
            "--readwrite" => {
                i += 1;
                let parts: Vec<&str> = args[i].split(':').collect();
                if parts.len() == 2 {
                    let r: u8 = parts[0].parse().expect("invalid read%");
                    cfg.mode = IoMode::Mixed { read_pct: r };
                }
            }
            "--bs" => {
                i += 1;
                cfg.block_size = parse_size(&args[i]);
            }
            "--qd" | "--iodepth" => {
                i += 1;
                cfg.queue_depth = args[i].parse().expect("invalid queue depth");
            }
            "--duration" => {
                i += 1;
                let secs: u64 = args[i].parse().expect("invalid duration");
                cfg.duration = Duration::from_secs(secs);
            }
            "--warmup" => {
                i += 1;
                let secs: u64 = args[i].parse().expect("invalid warmup");
                cfg.warmup = Duration::from_secs(secs);
            }
            "--cores" => {
                i += 1;
                cfg.cores = args[i].parse().expect("invalid core count");
            }
            arg if !arg.starts_with("--") => {
                cfg.device = PathBuf::from(arg);
            }
            unknown => eprintln!("Unknown option: {unknown}"),
        }
        i += 1;
    }

    cfg
}

/// Parse size strings like "4k", "128k", "1m", or plain bytes.
fn parse_size(s: &str) -> usize {
    let s = s.to_lowercase();
    if let Some(n) = s.strip_suffix('k') {
        n.parse::<usize>().expect("invalid size") * 1024
    } else if let Some(n) = s.strip_suffix('m') {
        n.parse::<usize>().expect("invalid size") * 1024 * 1024
    } else {
        s.parse().expect("invalid size")
    }
}

fn run_bench(cfg: BenchConfig) {
    if !cfg.json_output {
        println!("monterey nvme_bench");
        println!("{}", "═".repeat(72));
        println!("Device:   {}", cfg.device.display());
        println!("Mode:     {:?}", cfg.mode);
        println!("BS:       {} B", cfg.block_size);
        println!("QD:       {}", cfg.queue_depth);
        println!("Pattern:  {:?}", cfg.access_pattern);
        println!(
            "Duration: {}s (+{}s warmup)",
            cfg.duration.as_secs(),
            cfg.warmup.as_secs()
        );
        println!("Cores:    {}", cfg.cores);
        println!("{}", "─".repeat(72));
    }

    let rt_config = RuntimeConfig {
        core_count: cfg.cores,
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(rt_config).expect("runtime start failed");
    join.join().expect("runtime error");
}

/// Per-core benchmark workload.
async fn bench_core(cfg: std::sync::Arc<BenchConfig>) {
    let core_id = current_core_id();

    // Create a per-core buffer pool.
    let buf_config = BufferConfig::default();
    let buf_pool_rc = FixedBufferPool::new_shared(&buf_config, buf_config.ring_count);
    let buf_pool: SharedBufferPool = buf_pool_rc.clone();

    let dev = match NvmeDevice::open(&cfg.device).await {
        Ok(d) => d,
        Err(e) => {
            eprintln!(
                "[core {core_id}] Cannot open {}: {e:?}",
                cfg.device.display()
            );
            return;
        }
    };

    let params = dev.params();
    let lba_count = params.ns_size;
    let lba_size = params.lba_size;
    let blocks_per_io = (cfg.block_size / lba_size).max(1) as u16;

    if core_id == 0 && !cfg.json_output {
        println!(
            "[core {core_id}] LBA size={lba_size}, namespace={lba_count} blocks, \
             effective BS={} B",
            blocks_per_io as usize * lba_size
        );
    }

    // ── Warmup ────────────────────────────────────────────────────────────────

    let warmup_deadline = Instant::now() + cfg.warmup;
    let mut lba: u64 = 0;
    while Instant::now() < warmup_deadline {
        let _ = do_io(&dev, &buf_pool, lba, blocks_per_io, &cfg).await;
        lba = next_lba(lba, blocks_per_io, lba_count, &cfg);
    }

    // ── Benchmark ─────────────────────────────────────────────────────────────

    let bench_deadline = Instant::now() + cfg.duration;
    let t0 = Instant::now();
    let mut ios: u64 = 0;
    let mut bytes: u64 = 0;
    let mut errors: u64 = 0;
    let mut latencies_us: Vec<u64> = Vec::with_capacity(100_000);

    while Instant::now() < bench_deadline {
        let io_start = Instant::now();
        match do_io(&dev, &buf_pool, lba, blocks_per_io, &cfg).await {
            Ok(n) => {
                ios += 1;
                bytes += n as u64;
                let lat = io_start.elapsed().as_micros() as u64;
                if latencies_us.len() < latencies_us.capacity() {
                    latencies_us.push(lat);
                }
            }
            Err(NvmeError::LbaOutOfRange { .. }) => {
                lba = 0; // Wrap around.
                continue;
            }
            Err(_) => {
                errors += 1;
            }
        }
        lba = next_lba(lba, blocks_per_io, lba_count, &cfg);
    }

    let elapsed = t0.elapsed();

    // ── Report ────────────────────────────────────────────────────────────────

    let iops = ios as f64 / elapsed.as_secs_f64();
    let throughput_mb = bytes as f64 / elapsed.as_secs_f64() / 1024.0 / 1024.0;

    latencies_us.sort_unstable();
    let (p50, p99, p999) = if latencies_us.is_empty() {
        (0, 0, 0)
    } else {
        let n = latencies_us.len();
        (
            latencies_us[n / 2],
            latencies_us[n * 99 / 100],
            latencies_us[(n * 999 / 1000).min(n - 1)],
        )
    };

    if cfg.json_output {
        println!(
            r#"{{"core":{core_id},"iops":{iops:.0},"throughput_mb":{throughput_mb:.2},"p50_us":{p50},"p99_us":{p99},"p999_us":{p999},"errors":{errors}}}"#,
        );
    } else {
        println!(
            "[core {core_id}] IOPS: {iops:.0} | Throughput: {throughput_mb:.1} MiB/s | \
             Lat p50={p50}µs p99={p99}µs p999={p999}µs | Errors: {errors}"
        );
    }
}

/// Issue one I/O to the device. Returns bytes transferred on success.
async fn do_io(
    dev: &NvmeDevice,
    pool: &SharedBufferPool,
    lba: u64,
    blocks: u16,
    cfg: &BenchConfig,
) -> Result<usize, NvmeError> {
    match cfg.mode {
        IoMode::Read => {
            let buf = nvme_read(dev, lba, blocks).await?;
            Ok(buf.len())
        }
        IoMode::Write => {
            let buf = acquire_buf(pool).ok_or(NvmeError::NoBufferAvailable)?;
            let byte_len = buf.capacity();
            if cfg.fua {
                nvme_write_fua(dev, lba, &buf).await?;
            } else {
                nvme_write(dev, lba, &buf).await?;
            }
            Ok(byte_len)
        }
        IoMode::Mixed { read_pct } => {
            // Simple deterministic mixed I/O: use the LBA to decide.
            if (lba % 100) < read_pct as u64 {
                let buf = nvme_read(dev, lba, blocks).await?;
                Ok(buf.len())
            } else {
                let buf = acquire_buf(pool).ok_or(NvmeError::NoBufferAvailable)?;
                let byte_len = buf.capacity();
                nvme_write(dev, lba, &buf).await?;
                Ok(byte_len)
            }
        }
    }
}

/// Advance the LBA to the next position based on the access pattern.
fn next_lba(current: u64, blocks: u16, total: u64, cfg: &BenchConfig) -> u64 {
    match cfg.access_pattern {
        AccessPattern::Sequential => {
            let next = current + blocks as u64;
            if next >= total {
                0
            } else {
                next
            }
        }
        AccessPattern::Random => {
            // Simple LCG for pseudo-random LBA selection.
            const A: u64 = 6_364_136_223_846_793_005;
            const C: u64 = 1_442_695_040_888_963_407;
            (current.wrapping_mul(A).wrapping_add(C)) % (total / blocks as u64) * blocks as u64
        }
    }
}
