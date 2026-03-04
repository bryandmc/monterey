// Shared benchmark utilities — included via `include!("bench_util.rs")`.
//
// Provides `BenchResult`, `LatencyRecorder`, JSON output, and formatting
// helpers used by all benchmark harnesses.

struct BenchResult {
    name: String,
    category: String,
    iterations: u64,
    total_ns: u64,
    ns_per_op: f64,
    ops_per_sec: f64,
    bytes_per_op: Option<usize>,
    mb_per_sec: Option<f64>,
    p50_ns: Option<f64>,
    p99_ns: Option<f64>,
    p999_ns: Option<f64>,
}

fn bench_result(
    name: &str,
    category: &str,
    iterations: u64,
    elapsed: std::time::Duration,
) -> BenchResult {
    let total_ns = elapsed.as_nanos() as u64;
    let ns_per_op = total_ns as f64 / iterations as f64;
    let ops_per_sec = iterations as f64 / elapsed.as_secs_f64();
    BenchResult {
        name: name.to_string(),
        category: category.to_string(),
        iterations,
        total_ns,
        ns_per_op,
        ops_per_sec,
        bytes_per_op: None,
        mb_per_sec: None,
        p50_ns: None,
        p99_ns: None,
        p999_ns: None,
    }
}

fn bench_result_with_throughput(
    name: &str,
    category: &str,
    iterations: u64,
    elapsed: std::time::Duration,
    bytes_per_op: usize,
) -> BenchResult {
    let mut r = bench_result(name, category, iterations, elapsed);
    r.bytes_per_op = Some(bytes_per_op);
    r.mb_per_sec = Some(bytes_per_op as f64 * r.ops_per_sec / 1_000_000.0);
    r
}

// ── LatencyRecorder ─────────────────────────────────────────────────────────

struct LatencyRecorder {
    samples: Vec<u64>,
}

impl LatencyRecorder {
    fn with_capacity(n: usize) -> Self {
        Self {
            samples: Vec::with_capacity(n),
        }
    }

    fn record(&mut self, elapsed_ns: u64) {
        self.samples.push(elapsed_ns);
    }

    fn finish(
        mut self,
        name: &str,
        category: &str,
        bytes_per_op: Option<usize>,
    ) -> BenchResult {
        let n = self.samples.len() as u64;
        let total_ns: u64 = self.samples.iter().sum();
        let elapsed = std::time::Duration::from_nanos(total_ns);

        let mut r = match bytes_per_op {
            Some(bpo) => bench_result_with_throughput(name, category, n, elapsed, bpo),
            None => bench_result(name, category, n, elapsed),
        };

        if !self.samples.is_empty() {
            self.samples.sort_unstable();
            r.p50_ns = Some(percentile_f64(&self.samples, 0.50));
            r.p99_ns = Some(percentile_f64(&self.samples, 0.99));
            r.p999_ns = Some(percentile_f64(&self.samples, 0.999));
        }

        r
    }
}

fn percentile_f64(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * p) as usize).min(sorted.len() - 1);
    sorted[idx] as f64
}

// ── Argument parsing helpers ──────────────────────────────────────────────────

fn parse_arg_usize(args: &[String], flag: &str) -> Option<usize> {
    args.iter()
        .position(|a| a == flag)
        .and_then(|p| args.get(p + 1))
        .and_then(|s| s.parse().ok())
}

// ── Formatting helpers ──────────────────────────────────────────────────────

fn format_commas(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            out.push(',');
        }
        out.push(c);
    }
    out.chars().rev().collect()
}

fn format_latency(ns: f64) -> String {
    if ns >= 1_000_000.0 {
        format!("{:.2}ms", ns / 1_000_000.0)
    } else if ns >= 1_000.0 {
        format!("{:.1}\u{00b5}s", ns / 1_000.0)
    } else {
        format!("{:.1}ns", ns)
    }
}

fn print_table(title: &str, results: &[BenchResult]) {
    let has_throughput = results.iter().any(|r| r.mb_per_sec.is_some());
    let has_p99 = results.iter().any(|r| r.p99_ns.is_some());
    let width = match (has_throughput, has_p99) {
        (true, true) => 106,
        (true, false) => 92,
        (false, true) => 94,
        (false, false) => 80,
    };
    println!();
    println!("{title}");
    println!("{}", "=".repeat(width));
    match (has_throughput, has_p99) {
        (true, true) => println!(
            "{:<16}{:<24}{:>12}{:>12}{:>14}{:>12}{:>13}",
            "Category", "Benchmark", "Iterations", "ns/op", "p99", "MB/s", "ops/sec"
        ),
        (true, false) => println!(
            "{:<16}{:<24}{:>12}{:>12}{:>12}{:>13}",
            "Category", "Benchmark", "Iterations", "ns/op", "MB/s", "ops/sec"
        ),
        (false, true) => println!(
            "{:<16}{:<24}{:>12}{:>12}{:>14}{:>13}",
            "Category", "Benchmark", "Iterations", "ns/op", "p99", "ops/sec"
        ),
        (false, false) => println!(
            "{:<16}{:<24}{:>12}{:>12}{:>13}",
            "Category", "Benchmark", "Iterations", "ns/op", "ops/sec"
        ),
    }
    println!("{}", "-".repeat(width));
    for r in results {
        let iters = format_commas(r.iterations);
        let p99_col = if has_p99 {
            match r.p99_ns {
                Some(v) => format!("{:>14}", format_latency(v)),
                None => format!("{:>14}", "-"),
            }
        } else {
            String::new()
        };
        let tp_col = if has_throughput {
            match r.mb_per_sec {
                Some(v) => format!("  {:>10.1}", v),
                None => format!("  {:>10}", "-"),
            }
        } else {
            String::new()
        };
        println!(
            "{:<16}{:<24}{:>12}{:>12.1}{p99_col}{tp_col}{:>13.0}",
            r.category, r.name, iters, r.ns_per_op, r.ops_per_sec,
        );
    }
    println!("{}", "=".repeat(width));
    println!();
}

fn workspace_target_dir() -> std::path::PathBuf {
    if let Ok(dir) = std::env::var("CARGO_TARGET_DIR") {
        return std::path::PathBuf::from(dir);
    }
    if let Ok(manifest) = std::env::var("CARGO_MANIFEST_DIR") {
        let mut p = std::path::PathBuf::from(manifest);
        while p.parent().is_some() {
            if p.join("Cargo.lock").exists() {
                return p.join("target");
            }
            p = p.parent().unwrap().to_path_buf();
        }
    }
    std::path::PathBuf::from("target")
}

fn write_json(filename: &str, results: &[BenchResult]) {
    let target = workspace_target_dir();
    let _ = std::fs::create_dir_all(&target);

    let timestamp = {
        let dur = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap();
        let secs = dur.as_secs();
        let days = secs / 86400;
        let time_of_day = secs % 86400;
        let hours = time_of_day / 3600;
        let minutes = (time_of_day % 3600) / 60;
        let seconds = time_of_day % 60;
        let (year, month, day) = days_to_ymd(days);
        format!("{year:04}-{month:02}-{day:02}T{hours:02}:{minutes:02}:{seconds:02}Z")
    };

    let git_commit = std::process::Command::new("git")
        .args(["rev-parse", "--short", "HEAD"])
        .output()
        .ok()
        .and_then(|o| {
            if o.status.success() {
                String::from_utf8(o.stdout)
                    .ok()
                    .map(|s| s.trim().to_string())
            } else {
                None
            }
        })
        .unwrap_or_default();

    let mut json = String::from("{\n");
    json.push_str(&format!("  \"timestamp\": \"{timestamp}\",\n"));
    if !git_commit.is_empty() {
        json.push_str(&format!("  \"git_commit\": \"{git_commit}\",\n"));
    }
    json.push_str("  \"benchmarks\": [\n");

    for (i, r) in results.iter().enumerate() {
        json.push_str("    {\n");
        json.push_str(&format!("      \"name\": \"{}\",\n", r.name));
        json.push_str(&format!("      \"category\": \"{}\",\n", r.category));
        json.push_str(&format!("      \"iterations\": {},\n", r.iterations));
        json.push_str(&format!("      \"total_ns\": {},\n", r.total_ns));
        json.push_str(&format!("      \"ns_per_op\": {:.1},\n", r.ns_per_op));
        json.push_str(&format!("      \"ops_per_sec\": {:.1}", r.ops_per_sec));
        if let (Some(bpo), Some(mbps)) = (r.bytes_per_op, r.mb_per_sec) {
            json.push_str(&format!(",\n      \"bytes_per_op\": {bpo}"));
            json.push_str(&format!(",\n      \"mb_per_sec\": {mbps:.1}"));
        }
        if let Some(p50) = r.p50_ns {
            json.push_str(&format!(",\n      \"p50_ns\": {p50:.1}"));
        }
        if let Some(p99) = r.p99_ns {
            json.push_str(&format!(",\n      \"p99_ns\": {p99:.1}"));
        }
        if let Some(p999) = r.p999_ns {
            json.push_str(&format!(",\n      \"p999_ns\": {p999:.1}"));
        }
        json.push('\n');
        if i < results.len() - 1 {
            json.push_str("    },\n");
        } else {
            json.push_str("    }\n");
        }
    }

    json.push_str("  ]\n");
    json.push_str("}\n");

    let path = target.join(filename);
    std::fs::write(&path, &json).expect("write benchmark JSON");
    println!("Results written to {}", path.display());
}

fn days_to_ymd(mut days: u64) -> (u64, u64, u64) {
    days += 719468;
    let era = days / 146097;
    let doe = days % 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m, d)
}
