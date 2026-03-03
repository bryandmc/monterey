//! XDP receive benchmark — `try_recv()` vs `drain_batch()`.
//!
//! Self-contained via re-exec pattern: the benchmark binary re-invokes itself
//! as a UDP sender inside the `monterey-xdp` network namespace.
//!
//! Usage:
//!   sudo tools/xdp_setup.sh up
//!   sudo cargo bench --bench xdp
//!   sudo tools/xdp_setup.sh down

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    sleep, spawn, yield_now, Runtime, RuntimeConfig, XdpConfig, XdpPollMode, XdpRxStream,
    XdpSocket,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_SECS: u64 = 1;
const MEASURE_SECS: u64 = 5;
const PACKET_SIZE: usize = 64;
const UDP_PORT: u16 = 9999;
const DEST_ADDR: &str = "10.99.0.1";

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    // Re-exec sender mode.
    if std::env::args().any(|a| a == "--sender") {
        run_sender();
        return;
    }

    // Check if veth interface exists — skip gracefully if not set up.
    if !interface_exists("xdp0") {
        eprintln!("xdp: skipping — xdp0 interface not found");
        eprintln!("  Run: sudo tools/xdp_setup.sh up");
        return;
    }

    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(|| {
            spawn(run_benchmarks());
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

fn interface_exists(name: &str) -> bool {
    std::fs::metadata(format!("/sys/class/net/{name}")).is_ok()
}

// ── Sender (runs in namespace as child process) ──────────────────────────────

fn run_sender() {
    let sock = std::net::UdpSocket::bind("0.0.0.0:0").expect("bind sender");
    let dest = format!("{DEST_ADDR}:{UDP_PORT}");
    let payload = [0xABu8; PACKET_SIZE];

    loop {
        if sock.send_to(&payload, &dest).is_err() {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn spawn_sender() -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    std::process::Command::new("ip")
        .args([
            "netns",
            "exec",
            "monterey-xdp",
            &exe.to_string_lossy(),
            "--sender",
        ])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn sender")
}

// ── Benchmarks ───────────────────────────────────────────────────────────────

async fn run_benchmarks() {
    let xdp_config = XdpConfig {
        interface: "xdp0".into(),
        queue_id: 0,
        poll_mode: XdpPollMode::BusyPoll,
        ..XdpConfig::default()
    };

    let socket = match XdpSocket::open(&xdp_config).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("XdpSocket::open failed: {e}");
            eprintln!("Make sure you are running as root and the veth pair is set up.");
            std::process::exit(1);
        }
    };

    let socket = Rc::new(RefCell::new(socket));
    let mut rx = XdpRxStream::new(socket, XdpPollMode::BusyPoll);

    let mut sender = spawn_sender();

    // Give the sender time to start and begin generating traffic.
    sleep(Duration::from_millis(200)).await;

    let mut results = Vec::new();

    results.push(bench_try_recv(&mut rx).await);
    results.push(bench_drain_batch(&mut rx).await);

    // Kill sender.
    let _ = sender.kill();
    let _ = sender.wait();

    print_table("monterey XDP receive benchmark", &results);
    write_json("bench-xdp-results.json", &results);

    std::process::exit(0);
}

async fn bench_try_recv(rx: &mut XdpRxStream) -> BenchResult {
    // Warmup.
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        if rx.try_recv().is_none() {
            yield_now().await;
        }
    }

    // Measure.
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        if rx.try_recv().is_some() {
            count += 1;
        } else {
            yield_now().await;
        }
    }
    let elapsed = start.elapsed();

    bench_result_with_throughput("try_recv", "xdp_rx", count, elapsed, PACKET_SIZE)
}

async fn bench_drain_batch(rx: &mut XdpRxStream) -> BenchResult {
    // Warmup.
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        if rx.drain_batch(|_| {}) == 0 {
            yield_now().await;
        }
    }

    // Measure.
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        let n = rx.drain_batch(|_| {});
        count += n as u64;
        if n == 0 {
            yield_now().await;
        }
    }
    let elapsed = start.elapsed();

    bench_result_with_throughput("drain_batch", "xdp_rx", count, elapsed, PACKET_SIZE)
}
