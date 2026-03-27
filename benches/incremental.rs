//! Benchmark comparing incremental vs non-incremental provided buffer rings.
//!
//! Runs identical TCP recv workloads under both modes and reports throughput
//! side-by-side so the incremental buffer reuse win (or cost) is visible.
//!
//! Each mode runs in a subprocess (since the runtime uses `process::exit`),
//! results are serialized as JSON via a temp file and merged for the final table.
//!
//! Usage:
//!   cargo bench --bench incremental

use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Instant;

use monterey::{
    accept_once, close, oneshot, recv, recv_once, send, shutdown, spawn, tcp_connect, tcp_listen,
    BufferConfig, FixedFd, IoStrategy, RingConfig, Runtime, RuntimeConfig, Shutdown,
};

include!("bench_util.rs");

// ── Configuration ──────────────────────────────────────────────────────────────

/// (message_size, total_bytes_to_transfer)
const THROUGHPUT_CASES: &[(usize, usize)] = &[
    (64, 10_000_000),    // 64 B msgs  — ~10 MB
    (512, 50_000_000),   // 512 B msgs — ~50 MB
    (1024, 100_000_000), // 1 KiB msgs — ~100 MB
    (4096, 100_000_000), // 4 KiB msgs — ~100 MB
];

const WARMUP_BYTES: usize = 1_000_000; // 1 MB warmup per case

/// Single-shot recv_once iterations for latency measurement.
const RECV_ONCE_ITERS: u64 = 100_000;

// ── Helpers ────────────────────────────────────────────────────────────────────

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn make_config(incremental: bool) -> RuntimeConfig {
    RuntimeConfig {
        core_count: 1,
        buffers: BufferConfig {
            incremental_ring: incremental,
            ..BufferConfig::default()
        },
        ring: RingConfig {
            io_strategy: IoStrategy::LowLatency,
            ..RingConfig::default()
        },
        ..RuntimeConfig::default()
    }
}

fn mode_label(incremental: bool) -> &'static str {
    if incremental {
        "inc"
    } else {
        "std"
    }
}

async fn loopback_pair() -> (FixedFd, FixedFd, FixedFd) {
    let port = free_port();
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
    let listener = tcp_listen(addr, 128).await.expect("tcp_listen");
    let client = tcp_connect(addr).await.expect("tcp_connect");
    let (server, _) = accept_once(listener).await.expect("accept_once");
    (listener, client, server)
}

fn format_size(bytes: usize) -> String {
    if bytes >= 1_048_576 {
        format!("{}MiB", bytes / 1_048_576)
    } else if bytes >= 1024 {
        format!("{}KiB", bytes / 1024)
    } else {
        format!("{}B", bytes)
    }
}

// ── Multishot recv throughput ──────────────────────────────────────────────────

async fn bench_multishot_throughput(
    incremental: bool,
    msg_size: usize,
    total_bytes: usize,
) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let send_buf = vec![0xABu8; msg_size];
    let total_send = WARMUP_BYTES + total_bytes;

    let (done_tx, done_rx) = oneshot::<()>();

    // Sender: blast data until done.
    spawn(async move {
        let mut remaining = total_send;
        while remaining > 0 {
            match send(client, &send_buf).await {
                Ok(n) => remaining = remaining.saturating_sub(n),
                Err(_) => break,
            }
        }
        let _ = shutdown(client, Shutdown::Write).await;
        done_tx.send(()).ok();
        let _ = close(client).await;
    });

    let mut stream = recv(server, 0);

    // Warmup.
    let mut remaining = WARMUP_BYTES;
    while remaining > 0 {
        let item = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        match item {
            Some(Ok(buf)) => remaining = remaining.saturating_sub(buf.len()),
            Some(Err(e)) => panic!("warmup recv error: {e}"),
            None => break,
        }
    }

    // Measured.
    let mut remaining = total_bytes;
    let t0 = Instant::now();
    while remaining > 0 {
        let item = poll_fn(|cx| Pin::new(&mut stream).poll_next(cx)).await;
        match item {
            Some(Ok(buf)) => remaining = remaining.saturating_sub(buf.len()),
            Some(Err(e)) => panic!("measured recv error: {e}"),
            None => break,
        }
    }
    let elapsed = t0.elapsed();

    drop(stream);
    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    let iters = (total_bytes / msg_size) as u64;
    let label = format!(
        "multi_{}_{}",
        format_size(msg_size),
        mode_label(incremental)
    );
    bench_result_with_throughput(&label, "multishot_recv", iters, elapsed, msg_size)
}

// ── Single-shot recv_once latency ──────────────────────────────────────────────

async fn bench_recv_once_latency(incremental: bool) -> BenchResult {
    let (listener, client, server) = loopback_pair().await;
    let msg = [0xCDu8; 64];
    let warmup = RECV_ONCE_ITERS / 100;
    let total = warmup + RECV_ONCE_ITERS;

    let (done_tx, done_rx) = oneshot::<()>();

    // Sender: one message per iteration, paced by receiver.
    spawn(async move {
        for _ in 0..total {
            if send(client, &msg).await.is_err() {
                break;
            }
        }
        let _ = shutdown(client, Shutdown::Write).await;
        done_tx.send(()).ok();
        let _ = close(client).await;
    });

    // Warmup.
    for _ in 0..warmup {
        let _ = recv_once(server, 0).await.expect("warmup recv_once");
    }

    // Measured.
    let mut recorder = LatencyRecorder::with_capacity(RECV_ONCE_ITERS as usize);
    for _ in 0..RECV_ONCE_ITERS {
        let t0 = Instant::now();
        let _ = recv_once(server, 0).await.expect("recv_once");
        recorder.record(t0.elapsed().as_nanos() as u64);
    }

    done_rx.recv().await.ok();
    let _ = close(server).await;
    let _ = close(listener).await;

    let label = format!("recv_once_{}", mode_label(incremental));
    recorder.finish(&label, "recv_once", Some(64))
}

// ── Run all benchmarks for one mode ────────────────────────────────────────────

async fn run_suite(incremental: bool) -> Vec<BenchResult> {
    let mut results = Vec::new();

    for &(msg_size, total_bytes) in THROUGHPUT_CASES {
        results.push(bench_multishot_throughput(incremental, msg_size, total_bytes).await);
    }

    results.push(bench_recv_once_latency(incremental).await);

    results
}

// ── Serialization for cross-process result passing ─────────────────────────────

fn results_to_json_lines(results: &[BenchResult]) -> String {
    let mut out = String::new();
    for r in results {
        // One JSON object per line — easy to parse, no serde needed.
        out.push_str(&format!(
            "{{\"name\":\"{}\",\"cat\":\"{}\",\"iters\":{},\"total_ns\":{},\"ns_op\":{:.1},\"ops_sec\":{:.1}",
            r.name, r.category, r.iterations, r.total_ns, r.ns_per_op, r.ops_per_sec,
        ));
        if let Some(bpo) = r.bytes_per_op {
            out.push_str(&format!(",\"bpo\":{bpo}"));
        }
        if let Some(mbps) = r.mb_per_sec {
            out.push_str(&format!(",\"mbps\":{mbps:.1}"));
        }
        if let Some(p50) = r.p50_ns {
            out.push_str(&format!(",\"p50\":{p50:.1}"));
        }
        if let Some(p99) = r.p99_ns {
            out.push_str(&format!(",\"p99\":{p99:.1}"));
        }
        if let Some(p999) = r.p999_ns {
            out.push_str(&format!(",\"p999\":{p999:.1}"));
        }
        out.push_str("}\n");
    }
    out
}

fn parse_json_lines(input: &str) -> Vec<BenchResult> {
    let mut results = Vec::new();
    for line in input.lines() {
        let line = line.trim();
        if line.is_empty() || !line.starts_with('{') {
            continue;
        }
        // Minimal JSON field extraction — no serde dependency.
        let get_str = |key: &str| -> String {
            let pat = format!("\"{}\":\"", key);
            line.find(&pat)
                .map(|i| {
                    let start = i + pat.len();
                    let end = line[start..].find('"').unwrap() + start;
                    line[start..end].to_string()
                })
                .unwrap_or_default()
        };
        let get_f64 = |key: &str| -> Option<f64> {
            let pat = format!("\"{}\":", key);
            line.find(&pat).and_then(|i| {
                let start = i + pat.len();
                let rest = &line[start..];
                let end = rest
                    .find(|c: char| c == ',' || c == '}')
                    .unwrap_or(rest.len());
                rest[..end].parse().ok()
            })
        };
        let get_u64 = |key: &str| -> u64 { get_f64(key).unwrap_or(0.0) as u64 };

        results.push(BenchResult {
            name: get_str("name"),
            category: get_str("cat"),
            iterations: get_u64("iters"),
            total_ns: get_u64("total_ns"),
            ns_per_op: get_f64("ns_op").unwrap_or(0.0),
            ops_per_sec: get_f64("ops_sec").unwrap_or(0.0),
            bytes_per_op: get_f64("bpo").map(|v| v as usize),
            mb_per_sec: get_f64("mbps"),
            p50_ns: get_f64("p50"),
            p99_ns: get_f64("p99"),
            p999_ns: get_f64("p999"),
        });
    }
    results
}

// ── Entry point ────────────────────────────────────────────────────────────────

fn main() {
    let args: Vec<String> = std::env::args().collect();

    // Subprocess mode: run one suite and write results to a temp file.
    if let Some(pos) = args.iter().position(|a| a == "--mode") {
        let mode = args.get(pos + 1).expect("--mode requires std|inc");
        let out_path = args
            .iter()
            .position(|a| a == "--out")
            .and_then(|p| args.get(p + 1))
            .expect("--out <path> required in subprocess mode");

        let incremental = match mode.as_str() {
            "std" => false,
            "inc" => true,
            other => panic!("unknown mode: {other}"),
        };

        let out_path = out_path.clone();
        let config = RuntimeConfig {
            init_fn: Some(Arc::new(move || {
                let out_path = out_path.clone();
                spawn(async move {
                    let results = run_suite(incremental).await;
                    let json = results_to_json_lines(&results);
                    std::fs::write(&out_path, json).expect("write results");
                    std::process::exit(0);
                });
            })),
            ..make_config(incremental)
        };
        let (_handle, join) = Runtime::start(config).expect("runtime start");
        let _ = join.join();
        return;
    }

    // Parent mode: spawn two subprocesses and merge results.
    let exe = std::env::current_exe().expect("current_exe");
    let tmp_dir = std::env::temp_dir();
    let std_out = tmp_dir.join("monterey_bench_inc_std.jsonl");
    let inc_out = tmp_dir.join("monterey_bench_inc_inc.jsonl");

    println!("Running standard (non-incremental) provided buffer ring...");
    let status = std::process::Command::new(&exe)
        .args(["--mode", "std", "--out"])
        .arg(&std_out)
        .status()
        .expect("spawn std subprocess");
    assert!(status.success(), "std subprocess failed: {status}");

    println!("Running incremental provided buffer ring...");
    let status = std::process::Command::new(&exe)
        .args(["--mode", "inc", "--out"])
        .arg(&inc_out)
        .status()
        .expect("spawn inc subprocess");
    assert!(status.success(), "inc subprocess failed: {status}");

    // Merge results: interleave std/inc for same benchmark side-by-side.
    let std_results = parse_json_lines(&std::fs::read_to_string(&std_out).expect("read std"));
    let inc_results = parse_json_lines(&std::fs::read_to_string(&inc_out).expect("read inc"));

    let mut all_results = Vec::new();
    let n = std_results.len().max(inc_results.len());
    for i in 0..n {
        if let Some(r) = std_results.get(i) {
            all_results.push(BenchResult { ..clone_result(r) });
        }
        if let Some(r) = inc_results.get(i) {
            all_results.push(BenchResult { ..clone_result(r) });
        }
    }

    print_table("incremental vs standard provided buffer ring", &all_results);
    write_json("bench-incremental-results.json", &all_results);

    // Cleanup temp files.
    let _ = std::fs::remove_file(&std_out);
    let _ = std::fs::remove_file(&inc_out);
}

fn clone_result(r: &BenchResult) -> BenchResult {
    BenchResult {
        name: r.name.clone(),
        category: r.category.clone(),
        iterations: r.iterations,
        total_ns: r.total_ns,
        ns_per_op: r.ns_per_op,
        ops_per_sec: r.ops_per_sec,
        bytes_per_op: r.bytes_per_op,
        mb_per_sec: r.mb_per_sec,
        p50_ns: r.p50_ns,
        p99_ns: r.p99_ns,
        p999_ns: r.p999_ns,
    }
}
