//! XDP receive benchmark — `try_recv()` vs `drain_batch()`.
//!
//! Self-contained via re-exec pattern: the benchmark binary re-invokes itself
//! as a UDP sender inside the `monterey-xdp` network namespace.
//!
//! Usage:
//!   sudo tools/xdp_setup.sh up
//!   sudo cargo bench --bench xdp                     # run all
//!   sudo cargo bench --bench xdp -- try_recv         # run one
//!   sudo cargo bench --bench xdp -- drain_batch      # run one
//!   sudo tools/xdp_setup.sh down
//!
//! Each benchmark runs in a separate child process so that kernel/NAPI state
//! from one benchmark doesn't contaminate the next.

use std::cell::RefCell;
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{spawn, Runtime, RuntimeConfig, XdpConfig, XdpPollMode, XdpRxStream, XdpSocket};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_SECS: u64 = 2;
const MEASURE_SECS: u64 = 5;
const PACKET_SIZES: &[usize] = &[64, 1024, 4096];
const UDP_PORT: u16 = 9999;
const DEST_ADDR: &str = "10.99.0.1";
const SEND_BATCH: usize = 64;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let args: Vec<String> = std::env::args().collect();

    // Re-exec sender mode.
    if args.iter().any(|a| a == "--sender") {
        run_sender();
        return;
    }

    // Re-exec single-benchmark mode (forked by the parent).
    if let Some(pos) = args.iter().position(|a| a == "--run") {
        let bench_name = args.get(pos + 1).expect("--run requires a benchmark name");
        let size = parse_arg_usize(&args, "--size").expect("--size requires a packet size");
        run_single_benchmark(bench_name, size);
        return;
    }

    // Check if veth interface exists — skip gracefully if not set up.
    if !interface_exists("xdp0") {
        eprintln!("xdp: skipping — xdp0 interface not found");
        eprintln!("  Run: sudo tools/xdp_setup.sh up");
        return;
    }

    // Determine which benchmarks to run.
    let filter = args.iter().skip(1).find(|a| !a.starts_with('-'));
    let benchmarks: Vec<&str> = match filter.map(|s| s.as_str()) {
        Some("try_recv") => vec!["try_recv"],
        Some("drain_batch") => vec!["drain_batch"],
        _ => vec!["try_recv", "drain_batch"],
    };

    // Fork each benchmark into its own process for clean kernel state.
    let mut results = Vec::new();
    let exe = std::env::current_exe().expect("current_exe");

    for name in &benchmarks {
        for &size in PACKET_SIZES {
            let mut result = None;

            // Retry up to 10 times if the child fails (e.g. EBUSY from XDP cleanup).
            for attempt in 0..10 {
                if attempt > 0 {
                    std::thread::sleep(Duration::from_secs(1));
                }

                let output = std::process::Command::new(&exe)
                    .args(["--run", name, "--size", &size.to_string()])
                    .output()
                    .expect("fork benchmark");

                let stderr = String::from_utf8_lossy(&output.stderr);

                let stdout = String::from_utf8_lossy(&output.stdout);
                if let Some(r) = parse_bench_output(&stdout) {
                    if !stderr.is_empty() {
                        eprint!("{stderr}");
                    }
                    result = Some(r);
                    break;
                }

                // Child failed — check if retryable.
                if stderr.contains("Device or resource busy") && attempt < 9 {
                    continue; // XDP not yet cleaned up, retry.
                }

                eprint!("{stderr}");
                eprintln!(
                    "{name}/{size}B: failed (exit code {:?})",
                    output.status.code()
                );
                break;
            }

            if let Some(r) = result {
                results.push(r);
            }
        }
    }

    if !results.is_empty() {
        print_xdp_table(&results);
        write_json("bench-xdp-results.json", &results);
    }
}

fn format_pps(pps: f64) -> String {
    if pps >= 1_000_000.0 {
        format!("{:.2}M pps", pps / 1_000_000.0)
    } else if pps >= 1_000.0 {
        format!("{:.1}K pps", pps / 1_000.0)
    } else {
        format!("{:.0} pps", pps)
    }
}

fn print_xdp_table(results: &[BenchResult]) {
    let width = 98;
    println!();
    println!("monterey XDP receive benchmark");
    println!("{}", "=".repeat(width));
    println!(
        "{:<20}{:>12}{:>10}{:>14}{:>14}{:>12}{:>13}",
        "Benchmark", "Packets", "pkt size", "ns/pkt", "pps", "MB/s", "ops/sec"
    );
    println!("{}", "-".repeat(width));
    for r in results {
        let pkts = format_commas(r.iterations);
        let pps = format_pps(r.ops_per_sec);
        let mbps = r
            .mb_per_sec
            .map(|v| format!("{v:.1}"))
            .unwrap_or("-".into());
        let pkt_size = r
            .bytes_per_op
            .map(|b| format!("{b}B"))
            .unwrap_or("-".into());
        println!(
            "{:<20}{:>12}{:>10}{:>14.1}{:>14}{:>12}{:>13.0}",
            r.name, pkts, pkt_size, r.ns_per_op, pps, mbps, r.ops_per_sec,
        );
    }
    println!("{}", "=".repeat(width));
    println!();
}

fn interface_exists(name: &str) -> bool {
    std::fs::metadata(format!("/sys/class/net/{name}")).is_ok()
}

/// Set permanent ARP entries so the sender can reach the receiver even after
/// the XDP BPF program is attached (which redirects all packets including ARP).
fn set_static_arp() {
    // Read xdp0's MAC (receiver side, in default namespace).
    let mac = match std::fs::read_to_string("/sys/class/net/xdp0/address") {
        Ok(m) => m.trim().to_string(),
        Err(_) => return,
    };
    // Set permanent neighbor entry in the sender's namespace so it can
    // resolve 10.99.0.1 without ARP.
    let _ = std::process::Command::new("ip")
        .args([
            "netns",
            "exec",
            "monterey-xdp",
            "ip",
            "neigh",
            "replace",
            DEST_ADDR,
            "lladdr",
            &mac,
            "nud",
            "permanent",
            "dev",
            "xdp1",
        ])
        .output();
}

/// Parse a single-line result from the child process.
fn parse_bench_output(output: &str) -> Option<BenchResult> {
    // Format: name|category|iterations|total_ns|bytes_per_op
    let line = output.lines().find(|l| l.contains('|'))?;
    let parts: Vec<&str> = line.split('|').collect();
    if parts.len() < 5 {
        return None;
    }
    let iterations: u64 = parts[2].parse().ok()?;
    let total_ns: u64 = parts[3].parse().ok()?;
    let bytes_per_op: usize = parts[4].parse().ok()?;
    let elapsed = Duration::from_nanos(total_ns);
    Some(bench_result_with_throughput(
        parts[0],
        parts[1],
        iterations,
        elapsed,
        bytes_per_op,
    ))
}

// ── Single benchmark runner (child process) ─────────────────────────────────

fn run_single_benchmark(name: &str, size: usize) {
    if !interface_exists("xdp0") {
        eprintln!("xdp: skipping — xdp0 interface not found");
        std::process::exit(1);
    }

    // XDP BPF program redirects ALL packets (including ARP) to UMEM, so the
    // kernel never sees ARP requests and can't reply. Set permanent neighbor
    // entries BEFORE the XDP program is attached to avoid ARP resolution failure.
    set_static_arp();

    let bench_name = name.to_string();
    let config = RuntimeConfig {
        core_count: 1,
        init_fn: Some(Arc::new(move || {
            let name = bench_name.clone();
            spawn(async move {
                run_one_benchmark(&name, size).await;
            });
        })),
        ..RuntimeConfig::default()
    };

    let (_handle, join) = Runtime::start(config).expect("runtime start");
    join.join().expect("runtime error");
}

async fn run_one_benchmark(name: &str, size: usize) {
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
            std::process::exit(1);
        }
    };

    let socket = Rc::new(RefCell::new(socket));
    let mut rx = XdpRxStream::new(socket, XdpPollMode::BusyPoll);

    let mut sender = spawn_sender(size);

    // Synchronous warmup: drain while sender ramps up (no async yield).
    let warmup_end = Instant::now() + Duration::from_millis(500);
    while Instant::now() < warmup_end {
        rx.drain_batch(|_| {});
    }

    let result = match name {
        "try_recv" => bench_try_recv(&mut rx, size),
        "drain_batch" => bench_drain_batch(&mut rx, size),
        other => {
            eprintln!("unknown benchmark: {other}");
            std::process::exit(1);
        }
    };

    let _ = sender.kill();
    let _ = sender.wait();

    // Output result in parseable format for parent.
    println!(
        "{}|{}|{}|{}|{}",
        result.name,
        result.category,
        result.iterations,
        result.total_ns,
        result.bytes_per_op.unwrap_or(0),
    );

    std::process::exit(0);
}

// ── Sender (runs in namespace as child process) ──────────────────────────────

fn run_sender() {
    pin_sender_away_from_receiver();

    let args: Vec<String> = std::env::args().collect();
    let size = parse_arg_usize(&args, "--size").unwrap_or(64);

    let sock = std::net::UdpSocket::bind("0.0.0.0:0").expect("bind sender");
    sock.connect(format!("{DEST_ADDR}:{UDP_PORT}"))
        .expect("connect sender");
    let fd = sock.as_raw_fd();
    // Batch-send via sendmmsg — one syscall per SEND_BATCH packets.
    let mut payload = vec![0xABu8; size];
    let mut iovecs: [libc::iovec; SEND_BATCH] = unsafe { std::mem::zeroed() };
    for iov in iovecs.iter_mut() {
        iov.iov_base = payload.as_mut_ptr() as *mut libc::c_void;
        iov.iov_len = size;
    }

    let mut msgs: [libc::mmsghdr; SEND_BATCH] = unsafe { std::mem::zeroed() };
    for (i, msg) in msgs.iter_mut().enumerate() {
        msg.msg_hdr.msg_iov = &mut iovecs[i] as *mut _;
        msg.msg_hdr.msg_iovlen = 1;
    }

    loop {
        let sent = unsafe { libc::sendmmsg(fd, msgs.as_mut_ptr(), SEND_BATCH as u32, 0) };
        if sent <= 0 {
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

/// Pin sender to any core EXCEPT core 0 (where the receiver is pinned).
fn pin_sender_away_from_receiver() {
    unsafe {
        let nprocs = libc::sysconf(libc::_SC_NPROCESSORS_ONLN) as usize;
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        if nprocs > 1 {
            for i in 1..nprocs {
                libc::CPU_SET(i, &mut set);
            }
        } else {
            libc::CPU_SET(0, &mut set);
        }
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

fn spawn_sender(size: usize) -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(&exe);
    cmd.args(["--sender", "--size", &size.to_string()]);
    cmd.stdout(std::process::Stdio::null());
    cmd.stderr(std::process::Stdio::inherit());
    // Enter the network namespace directly via setns() in pre_exec,
    // bypassing `ip netns exec` which forks internally (making kill unreliable).
    unsafe {
        cmd.pre_exec(|| {
            let path = b"/var/run/netns/monterey-xdp\0";
            let fd = libc::open(path.as_ptr() as *const _, libc::O_RDONLY | libc::O_CLOEXEC);
            if fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            let ret = libc::setns(fd, libc::CLONE_NEWNET);
            libc::close(fd);
            if ret < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    cmd.spawn().expect("spawn sender")
}

// ── Benchmark functions ─────────────────────────────────────────────────────

// BusyPoll benchmarks: pure spin, no yielding. XDP Rx is direct ring polling
// (shared-memory producer/consumer), not io_uring CQE-driven, so the event
// loop has nothing to contribute. Yielding would cause the event loop's idle
// path to block on submit_and_wait, killing throughput.

fn bench_try_recv(rx: &mut XdpRxStream, size: usize) -> BenchResult {
    // Warmup.
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        let _ = rx.try_recv();
    }

    // Measure.
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        if rx.try_recv().is_some() {
            count += 1;
        }
    }
    let elapsed = start.elapsed();

    let name = format!("try_recv/{size}B");
    bench_result_with_throughput(&name, "xdp_rx", count, elapsed, size)
}

fn bench_drain_batch(rx: &mut XdpRxStream, size: usize) -> BenchResult {
    // Warmup.
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        rx.drain_batch(|_| {});
    }

    // Measure.
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        let n = rx.drain_batch(|_| {});
        count += n as u64;
    }
    let elapsed = start.elapsed();

    let name = format!("drain_batch/{size}B");
    bench_result_with_throughput(&name, "xdp_rx", count, elapsed, size)
}
