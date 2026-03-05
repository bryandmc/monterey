//! XDP UDP vs kernel UDP benchmark — throughput and latency.
//!
//! Compares the XDP userspace network stack (`monterey-xdp-net`) against
//! the kernel UDP path (`monterey-net`) for both throughput and latency.
//!
//! Usage:
//!   sudo tools/xdp_setup.sh up
//!   sudo cargo bench --bench xdp_udp                    # run all
//!   sudo cargo bench --bench xdp_udp -- throughput      # throughput only
//!   sudo cargo bench --bench xdp_udp -- latency         # latency only
//!   sudo tools/xdp_setup.sh down

use std::net::{Ipv4Addr, SocketAddr};
use std::os::unix::io::AsRawFd;
use std::os::unix::process::CommandExt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use monterey::{
    recv_from, send_to, spawn, udp_bind, Runtime, RuntimeConfig, XdpConfig, XdpNetConfig,
    XdpNetStack, XdpPollMode,
};

// ── Constants ────────────────────────────────────────────────────────────────

const WARMUP_SECS: u64 = 2;
const MEASURE_SECS: u64 = 5;
const LATENCY_ITERS: u64 = 50_000;
const PACKET_SIZES: &[usize] = &[64, 512, 1024];
const UDP_PORT: u16 = 9998;
const DEST_IP: Ipv4Addr = Ipv4Addr::new(10, 99, 0, 1);
const DEST_ADDR: &str = "10.99.0.1";
const SEND_BATCH: usize = 64;

include!("bench_util.rs");

// ── Entry point ──────────────────────────────────────────────────────────────

fn main() {
    let args: Vec<String> = std::env::args().collect();

    // Re-exec: sender blast mode (throughput).
    if args.iter().any(|a| a == "--sender-blast") {
        run_sender_blast();
        return;
    }

    // Re-exec: sender echo mode (latency).
    if args.iter().any(|a| a == "--sender-echo") {
        run_sender_echo();
        return;
    }

    // Re-exec: single benchmark mode (forked by parent).
    if let Some(pos) = args.iter().position(|a| a == "--run") {
        let bench_name = args.get(pos + 1).expect("--run requires a benchmark name");
        let size = parse_arg_usize(&args, "--size").expect("--size requires a packet size");
        run_single_benchmark(bench_name, size);
        return;
    }

    // Check veth interface.
    if !interface_exists("xdp0") {
        eprintln!("xdp_udp: skipping — xdp0 interface not found");
        eprintln!("  Run: sudo tools/xdp_setup.sh up");
        return;
    }

    // Determine which benchmarks to run.
    let filter = args.iter().skip(1).find(|a| !a.starts_with('-'));

    let throughput = match filter.map(|s| s.as_str()) {
        Some("throughput") => true,
        Some("latency") => false,
        _ => true,
    };
    let latency = match filter.map(|s| s.as_str()) {
        Some("throughput") => false,
        Some("latency") => true,
        _ => true,
    };

    let mut benchmarks = Vec::new();
    if throughput {
        for &size in PACKET_SIZES {
            benchmarks.push(("kernel-throughput", size));
            benchmarks.push(("xdp-throughput", size));
            benchmarks.push(("xdp-int-throughput", size));
        }
    }
    if latency {
        for &size in PACKET_SIZES {
            benchmarks.push(("kernel-latency", size));
            benchmarks.push(("xdp-latency", size));
            benchmarks.push(("xdp-int-latency", size));
        }
    }

    // Fork each benchmark into its own process for clean state.
    let mut results = Vec::new();
    let exe = std::env::current_exe().expect("current_exe");

    for (name, size) in &benchmarks {
        eprint!("  {name}/{size}B ... ");
        let mut result = None;

        for attempt in 0..10 {
            if attempt > 0 {
                std::thread::sleep(Duration::from_secs(1));
            }

            let output = run_child_with_timeout(&exe, name, *size, Duration::from_secs(30));

            let Some(output) = output else {
                eprintln!("TIMEOUT (30s) — increase timeout or check child stderr");
                break;
            };

            let stderr = String::from_utf8_lossy(&output.stderr);
            let stdout = String::from_utf8_lossy(&output.stdout);

            if let Some(r) = parse_bench_output(&stdout) {
                if !stderr.is_empty() {
                    eprint!("{stderr}");
                }
                result = Some(r);
                break;
            }

            if stderr.contains("Device or resource busy") && attempt < 9 {
                eprint!("(busy, retry) ");
                continue;
            }

            eprint!("{stderr}");
            eprintln!(
                "FAILED (exit code {:?})",
                output.status.code()
            );
            break;
        }

        if let Some(r) = result {
            eprintln!("ok ({:.0} ops/sec)", r.ops_per_sec);
            results.push(r);
        }
    }

    if !results.is_empty() {
        print_udp_table(&results);
        write_json("bench-xdp-udp-results.json", &results);
    }
}

// ── Output formatting ────────────────────────────────────────────────────────

fn format_pps(pps: f64) -> String {
    if pps >= 1_000_000.0 {
        format!("{:.2}M pps", pps / 1_000_000.0)
    } else if pps >= 1_000.0 {
        format!("{:.1}K pps", pps / 1_000.0)
    } else {
        format!("{:.0} pps", pps)
    }
}

fn print_udp_table(results: &[BenchResult]) {
    let has_latency = results.iter().any(|r| r.p99_ns.is_some());
    let width = if has_latency { 112 } else { 98 };
    println!();
    println!("monterey XDP UDP vs kernel UDP benchmark");
    println!("{}", "=".repeat(width));
    if has_latency {
        println!(
            "{:<24}{:>12}{:>10}{:>14}{:>14}{:>12}{:>12}{:>12}",
            "Benchmark", "Packets", "pkt size", "ns/pkt", "pps", "MB/s", "p50", "p99"
        );
    } else {
        println!(
            "{:<24}{:>12}{:>10}{:>14}{:>14}{:>12}{:>13}",
            "Benchmark", "Packets", "pkt size", "ns/pkt", "pps", "MB/s", "ops/sec"
        );
    }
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
        if has_latency {
            let p50 = r
                .p50_ns
                .map(|v| format_latency(v))
                .unwrap_or("-".into());
            let p99 = r
                .p99_ns
                .map(|v| format_latency(v))
                .unwrap_or("-".into());
            println!(
                "{:<24}{:>12}{:>10}{:>14.1}{:>14}{:>12}{:>12}{:>12}",
                r.name, pkts, pkt_size, r.ns_per_op, pps, mbps, p50, p99,
            );
        } else {
            println!(
                "{:<24}{:>12}{:>10}{:>14.1}{:>14}{:>12}{:>13.0}",
                r.name, pkts, pkt_size, r.ns_per_op, pps, mbps, r.ops_per_sec,
            );
        }
    }
    println!("{}", "=".repeat(width));
    println!();
}

fn interface_exists(name: &str) -> bool {
    std::fs::metadata(format!("/sys/class/net/{name}")).is_ok()
}

/// Run a child benchmark process with a timeout. Returns None if it times out.
fn run_child_with_timeout(
    exe: &std::path::Path,
    name: &str,
    size: usize,
    timeout: Duration,
) -> Option<std::process::Output> {
    let mut child = std::process::Command::new(exe)
        .args(["--run", name, "--size", &size.to_string()])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("fork benchmark");

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                // Child finished — collect output.
                let mut stdout = Vec::new();
                let mut stderr = Vec::new();
                if let Some(mut out) = child.stdout.take() {
                    std::io::Read::read_to_end(&mut out, &mut stdout).ok();
                }
                if let Some(mut err) = child.stderr.take() {
                    std::io::Read::read_to_end(&mut err, &mut stderr).ok();
                }
                return Some(std::process::Output {
                    status,
                    stdout,
                    stderr,
                });
            }
            Ok(None) => {
                // Still running.
                if Instant::now() > deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    // Print child stderr for debugging.
                    let mut stderr = Vec::new();
                    if let Some(mut err) = child.stderr.take() {
                        std::io::Read::read_to_end(&mut err, &mut stderr).ok();
                    }
                    if !stderr.is_empty() {
                        eprint!("{}", String::from_utf8_lossy(&stderr));
                    }
                    return None;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            Err(_) => return None,
        }
    }
}

/// Set permanent ARP entries before XDP program redirects all packets.
fn set_static_arp() {
    let mac = match std::fs::read_to_string("/sys/class/net/xdp0/address") {
        Ok(m) => m.trim().to_string(),
        Err(_) => return,
    };
    let _ = std::process::Command::new("ip")
        .args([
            "netns", "exec", "monterey-xdp", "ip", "neigh", "replace", DEST_ADDR, "lladdr", &mac,
            "nud", "permanent", "dev", "xdp1",
        ])
        .output();
}

/// Parse a single-line result from the child process.
fn parse_bench_output(output: &str) -> Option<BenchResult> {
    // Format: name|category|iterations|total_ns|bytes_per_op[|p50_ns|p99_ns|p999_ns]
    let line = output.lines().find(|l| l.contains('|'))?;
    let parts: Vec<&str> = line.split('|').collect();
    if parts.len() < 5 {
        return None;
    }
    let iterations: u64 = parts[2].parse().ok()?;
    let total_ns: u64 = parts[3].parse().ok()?;
    let bytes_per_op: usize = parts[4].parse().ok()?;
    let elapsed = Duration::from_nanos(total_ns);
    let mut r = bench_result_with_throughput(parts[0], parts[1], iterations, elapsed, bytes_per_op);

    // Optional latency percentiles.
    if parts.len() >= 8 {
        r.p50_ns = parts[5].parse().ok();
        r.p99_ns = parts[6].parse().ok();
        r.p999_ns = parts[7].parse().ok();
    }

    Some(r)
}

// ── Single benchmark runner (child process) ──────────────────────────────────

fn run_single_benchmark(name: &str, size: usize) {
    if !interface_exists("xdp0") {
        eprintln!("xdp_udp: skipping — xdp0 interface not found");
        std::process::exit(1);
    }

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
    eprintln!("[child] starting {name}/{size}B");
    let result = match name {
        "xdp-throughput" => bench_xdp_throughput(size, XdpPollMode::BusyPoll, "xdp").await,
        "xdp-int-throughput" => {
            bench_xdp_throughput(size, XdpPollMode::Interrupt, "xdp-int").await
        }
        "xdp-latency" => bench_xdp_latency(size, XdpPollMode::BusyPoll, "xdp").await,
        "xdp-int-latency" => bench_xdp_latency(size, XdpPollMode::Interrupt, "xdp-int").await,
        "kernel-throughput" => bench_kernel_throughput(size).await,
        "kernel-latency" => bench_kernel_latency(size).await,
        other => {
            eprintln!("unknown benchmark: {other}");
            std::process::exit(1);
        }
    };

    // Output result in parseable format for parent.
    let mut line = format!(
        "{}|{}|{}|{}|{}",
        result.name,
        result.category,
        result.iterations,
        result.total_ns,
        result.bytes_per_op.unwrap_or(0),
    );

    // Append latency percentiles if present.
    if let (Some(p50), Some(p99), Some(p999)) = (result.p50_ns, result.p99_ns, result.p999_ns) {
        line.push_str(&format!("|{p50:.1}|{p99:.1}|{p999:.1}"));
    }

    println!("{line}");
    std::process::exit(0);
}

// ── Sender processes (run in namespace) ──────────────────────────────────────

/// Blast sender: send as fast as possible (throughput mode).
fn run_sender_blast() {
    pin_sender_away_from_receiver();

    let args: Vec<String> = std::env::args().collect();
    let size = parse_arg_usize(&args, "--size").unwrap_or(64);

    let sock = std::net::UdpSocket::bind("0.0.0.0:0").expect("bind sender");
    sock.connect(format!("{DEST_ADDR}:{UDP_PORT}"))
        .expect("connect sender");
    let fd = sock.as_raw_fd();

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

/// Echo sender: send one packet, wait for reply, measure RTT (latency mode).
fn run_sender_echo() {
    pin_sender_away_from_receiver();

    let args: Vec<String> = std::env::args().collect();
    let size = parse_arg_usize(&args, "--size").unwrap_or(64);
    let iters = parse_arg_usize(&args, "--iters").unwrap_or(LATENCY_ITERS as usize) as u64;

    let sock = std::net::UdpSocket::bind("0.0.0.0:0").expect("bind sender");
    sock.connect(format!("{DEST_ADDR}:{UDP_PORT}"))
        .expect("connect sender");

    let payload = vec![0xABu8; size];
    let mut recv_buf = vec![0u8; size + 128];

    // Warmup — short timeout so we don't block forever if echo isn't working.
    sock.set_read_timeout(Some(Duration::from_millis(200)))
        .expect("set_read_timeout");
    for _ in 0..1000 {
        let _ = sock.send(&payload);
        let _ = sock.recv(&mut recv_buf);
    }

    // Measure RTTs — use a slightly longer timeout for measurement accuracy.
    sock.set_read_timeout(Some(Duration::from_millis(500)))
        .expect("set_read_timeout");
    let mut latencies = Vec::with_capacity(iters as usize);
    let mut timeouts = 0u64;
    for _ in 0..iters {
        let start = Instant::now();
        if sock.send(&payload).is_err() {
            continue;
        }
        match sock.recv(&mut recv_buf) {
            Ok(_) => {
                latencies.push(start.elapsed().as_nanos() as u64);
                timeouts = 0; // Reset consecutive timeout counter.
            }
            Err(_) => {
                timeouts += 1;
                if timeouts > 100 {
                    // Too many consecutive timeouts — echo server likely down.
                    break;
                }
            }
        }
    }

    // Output latencies as a single line: count|total_ns|p50|p99|p999
    if latencies.is_empty() {
        eprintln!("sender-echo: no successful round-trips");
        std::process::exit(1);
    }
    latencies.sort_unstable();
    let total_ns: u64 = latencies.iter().sum();
    let count = latencies.len();
    let p50 = percentile_f64(&latencies, 0.50);
    let p99 = percentile_f64(&latencies, 0.99);
    let p999 = percentile_f64(&latencies, 0.999);

    // Output format: count|total_ns|p50|p99|p999
    println!("{count}|{total_ns}|{p50:.1}|{p99:.1}|{p999:.1}");
}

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

fn spawn_sender_blast(size: usize) -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(&exe);
    cmd.args(["--sender-blast", "--size", &size.to_string()]);
    cmd.stdout(std::process::Stdio::null());
    cmd.stderr(std::process::Stdio::inherit());
    enter_namespace(&mut cmd);
    cmd.spawn().expect("spawn sender blast")
}

fn spawn_sender_echo(size: usize) -> std::process::Child {
    let exe = std::env::current_exe().expect("current_exe");
    let mut cmd = std::process::Command::new(&exe);
    cmd.args([
        "--sender-echo",
        "--size",
        &size.to_string(),
        "--iters",
        &LATENCY_ITERS.to_string(),
    ]);
    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::inherit());
    enter_namespace(&mut cmd);
    cmd.spawn().expect("spawn sender echo")
}

fn enter_namespace(cmd: &mut std::process::Command) {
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
}

// ── Throughput benchmarks ────────────────────────────────────────────────────

async fn bench_xdp_throughput(size: usize, poll_mode: XdpPollMode, label: &str) -> BenchResult {
    eprintln!("[child] {label}-throughput: creating stack");
    let stack = XdpNetStack::new(XdpNetConfig {
        xdp: XdpConfig {
            interface: "xdp0".into(),
            queue_id: 0,
            poll_mode,
            ..XdpConfig::default()
        },
        ip: DEST_IP,
        ..XdpNetConfig::default()
    })
    .await
    .expect("failed to create XDP network stack");

    let mut udp = stack.bind_udp(UDP_PORT).expect("bind UDP");
    eprintln!("[child] {label}-throughput: spawning sender");
    let mut sender = spawn_sender_blast(size);

    // Warmup.
    eprintln!("[child] {label}-throughput: warmup");
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        match monterey::timeout(Duration::from_secs(10), udp.recv_from()).await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                eprintln!("{label}-throughput: recv error during warmup: {e}");
                break;
            }
            Err(_) => {
                eprintln!("{label}-throughput: no packets received within 10s");
                let _ = sender.kill();
                let _ = sender.wait();
                std::process::exit(1);
            }
        }
    }

    // Measure.
    eprintln!("[child] {label}-throughput: measuring");
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        if udp.recv_from().await.is_ok() {
            count += 1;
        }
    }
    let elapsed = start.elapsed();

    let _ = sender.kill();
    let _ = sender.wait();

    let name = format!("{label}/{size}B");
    bench_result_with_throughput(&name, "throughput", count, elapsed, size)
}

async fn bench_kernel_throughput(size: usize) -> BenchResult {
    eprintln!("[child] kernel-throughput: binding");
    let addr: SocketAddr = format!("10.99.0.1:{UDP_PORT}").parse().unwrap();
    let fd = udp_bind(addr).await.expect("udp_bind");

    eprintln!("[child] kernel-throughput: spawning sender");
    let mut sender = spawn_sender_blast(size);

    let mut buf = vec![0u8; size + 128];

    // Wait for the first packet (with timeout to avoid hanging forever).
    eprintln!("[child] kernel-throughput: waiting for first packet");
    if monterey::timeout(Duration::from_secs(10), recv_from(fd, &mut buf))
        .await
        .is_err()
    {
        eprintln!("kernel-throughput: no packets received within 10s");
        let _ = sender.kill();
        let _ = sender.wait();
        std::process::exit(1);
    }

    // Warmup: use timeout-bounded recv so we don't hang if packets stop.
    eprintln!("[child] kernel-throughput: warmup");
    let warmup_end = Instant::now() + Duration::from_secs(WARMUP_SECS);
    while Instant::now() < warmup_end {
        let _ = monterey::timeout(Duration::from_secs(1), recv_from(fd, &mut buf)).await;
    }

    // Measure.
    eprintln!("[child] kernel-throughput: measuring");
    let mut count: u64 = 0;
    let start = Instant::now();
    let measure_end = start + Duration::from_secs(MEASURE_SECS);
    while Instant::now() < measure_end {
        match monterey::timeout(Duration::from_millis(100), recv_from(fd, &mut buf)).await {
            Ok(Ok(_)) => count += 1,
            _ => {} // Timeout — check time and retry.
        }
    }
    let elapsed = start.elapsed();

    let _ = sender.kill();
    let _ = sender.wait();

    let name = format!("kernel/{size}B");
    bench_result_with_throughput(&name, "throughput", count, elapsed, size)
}

// ── Latency benchmarks ──────────────────────────────────────────────────────

async fn bench_xdp_latency(size: usize, poll_mode: XdpPollMode, label: &str) -> BenchResult {
    eprintln!("[child] {label}-latency: creating stack");
    let stack = XdpNetStack::new(XdpNetConfig {
        xdp: XdpConfig {
            interface: "xdp0".into(),
            queue_id: 0,
            poll_mode,
            ..XdpConfig::default()
        },
        ip: DEST_IP,
        ..XdpNetConfig::default()
    })
    .await
    .expect("failed to create XDP network stack");

    let mut udp = stack.bind_udp(UDP_PORT).expect("bind UDP");

    // Spawn the echo sender. It sends packets and measures RTT itself.
    // We just need to echo back what we receive.
    eprintln!("[child] {label}-latency: spawning sender");
    let mut sender = spawn_sender_echo(size);

    // Echo loop: receive datagrams and send them back.
    // The sender measures RTT; we just echo until the sender finishes.
    eprintln!("[child] {label}-latency: echoing (waiting for first packet)");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut echo_count: u64 = 0;
    let mut send_errors: u64 = 0;
    let mut last_log = Instant::now();
    while Instant::now() < deadline {
        match monterey::timeout(Duration::from_secs(5), udp.recv_from()).await {
            Ok(Ok(msg)) => {
                if echo_count == 0 {
                    eprintln!(
                        "[child] {label}-latency: first packet from {}:{} mac={} payload={}B",
                        msg.peer.ip, msg.peer.port, msg.peer.mac, msg.payload.len()
                    );
                }
                match udp.send_to_with_mac(&msg.payload, &msg.peer) {
                    Ok(_) => {}
                    Err(e) => {
                        send_errors += 1;
                        if send_errors <= 3 {
                            eprintln!(
                                "[child] {label}-latency: send error #{send_errors}: {e}"
                            );
                        }
                    }
                }
                echo_count += 1;
                if last_log.elapsed() >= Duration::from_secs(2) {
                    eprintln!(
                        "[child] {label}-latency: echoed {echo_count} packets ({send_errors} send errors)"
                    );
                    last_log = Instant::now();
                }
            }
            Ok(Err(e)) => {
                eprintln!("[child] {label}-latency: recv error: {e}");
                break;
            }
            Err(_) => {
                eprintln!("[child] {label}-latency: recv timeout after {echo_count} packets");
                break;
            }
        }
    }
    eprintln!(
        "[child] {label}-latency: done — echoed {echo_count} packets, {send_errors} send errors"
    );

    // Kill sender (no-op if already exited) and collect output.
    let _ = sender.kill();
    let output = sender.wait_with_output().expect("wait sender");
    let stdout = String::from_utf8_lossy(&output.stdout);
    eprintln!("[child] {label}-latency: sender stdout={stdout:?}");

    parse_sender_latency(&stdout, size, label)
}

async fn bench_kernel_latency(size: usize) -> BenchResult {
    eprintln!("[child] kernel-latency: binding");
    let addr: SocketAddr = format!("10.99.0.1:{UDP_PORT}").parse().unwrap();
    let fd = udp_bind(addr).await.expect("udp_bind");

    // Spawn the echo sender.
    eprintln!("[child] kernel-latency: spawning sender");
    let mut sender = spawn_sender_echo(size);

    let mut buf = vec![0u8; size + 128];

    // Echo loop with timeout. Sender finishes → no more packets → timeout → break.
    eprintln!("[child] kernel-latency: echoing");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut echo_count: u64 = 0;
    while Instant::now() < deadline {
        match monterey::timeout(Duration::from_secs(5), recv_from(fd, &mut buf)).await {
            Ok(Ok((n, peer))) => {
                let _ = send_to(fd, &buf[..n], peer).await;
                echo_count += 1;
            }
            _ => break,
        }
    }
    eprintln!("[child] kernel-latency: echoed {echo_count} packets, collecting sender output");

    // Kill sender (no-op if already exited) and collect output.
    let _ = sender.kill();
    let output = sender.wait_with_output().expect("wait sender");
    let stdout = String::from_utf8_lossy(&output.stdout);

    parse_sender_latency(&stdout, size, "kernel")
}

/// Parse the sender-echo output and construct a BenchResult.
fn parse_sender_latency(output: &str, size: usize, stack: &str) -> BenchResult {
    // Format: count|total_ns|p50|p99|p999
    let line = output.lines().find(|l| l.contains('|'));
    let parts: Vec<&str> = line.unwrap_or("").split('|').collect();

    if parts.len() >= 5 {
        let count: u64 = parts[0].parse().unwrap_or(0);
        let total_ns: u64 = parts[1].parse().unwrap_or(0);
        let p50: f64 = parts[2].parse().unwrap_or(0.0);
        let p99: f64 = parts[3].parse().unwrap_or(0.0);
        let p999: f64 = parts[4].parse().unwrap_or(0.0);

        let elapsed = Duration::from_nanos(total_ns);
        let name = format!("{stack}/{size}B");
        let mut r = bench_result_with_throughput(&name, "latency", count, elapsed, size);
        r.p50_ns = Some(p50);
        r.p99_ns = Some(p99);
        r.p999_ns = Some(p999);
        r
    } else {
        eprintln!("failed to parse sender latency output: {output:?}");
        let name = format!("{stack}/{size}B");
        bench_result(&name, "latency", 0, Duration::ZERO)
    }
}
