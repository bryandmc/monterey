#!/usr/bin/env python3
"""Track benchmark results across commits.

Usage:
    python3 tools/bench_track.py save [--bench net,fs | --all]
    python3 tools/bench_track.py compare [baseline_ref] [--threshold 10]
    python3 tools/bench_track.py list
    python3 tools/bench_track.py run [--bench net,fs | --all] [--baseline HEAD~1] [--runs 3]
"""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

# ── Constants ────────────────────────────────────────────────────────────────

HISTORY_DIR = Path("target/bench-history")
RUNS_DIR = HISTORY_DIR / "runs"
INDEX_FILE = HISTORY_DIR / "index.json"

# Per-category thresholds (%) before flagging a regression.  Benchmarks in
# these categories are inherently noisier due to kernel scheduling, connection
# setup, etc.
NOISY_CATEGORIES = {
    "connection": 20,
    "accept": 20,
    "tcp_latency": 15,
    "udp_latency": 15,
    "proxy": 15,
}
DEFAULT_THRESHOLD = 10

# All known bench binaries (names match benches/*.rs without extension).
ALL_BENCHES = [
    "buffers", "chain", "channel", "fs", "msg_ring", "net",
    "nvme_iops", "nvme_latency", "scheduler", "sqpoll", "suite",
    "sync", "task_spawn",
]


# ── Git helpers ──────────────────────────────────────────────────────────────

def git_short_hash() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"],
            stderr=subprocess.DEVNULL,
        ).decode().strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unknown"


def git_full_hash() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            stderr=subprocess.DEVNULL,
        ).decode().strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "unknown"


def git_subject(ref: str = "HEAD") -> str:
    try:
        return subprocess.check_output(
            ["git", "log", "-1", "--format=%s", ref],
            stderr=subprocess.DEVNULL,
        ).decode().strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return ""


def git_is_dirty() -> bool:
    try:
        out = subprocess.check_output(
            ["git", "status", "--porcelain"],
            stderr=subprocess.DEVNULL,
        ).decode().strip()
        return len(out) > 0
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False


def git_resolve_ref(ref: str) -> str:
    """Resolve a git ref (e.g. HEAD~1) to a short hash."""
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", ref],
            stderr=subprocess.DEVNULL,
        ).decode().strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return ref


# ── Result file helpers ──────────────────────────────────────────────────────

def find_result_files(benches: list[str] | None = None) -> list[Path]:
    """Find bench result JSON files in target/."""
    if benches:
        paths = []
        for b in benches:
            p = Path(f"target/bench-{b}-results.json")
            if p.exists():
                paths.append(p)
            else:
                print(f"Warning: {p} not found, skipping.", file=sys.stderr)
        return paths
    return sorted(Path("target").glob("bench-*-results.json"))


def load_results(paths: list[Path]) -> dict:
    """Load and merge benchmark results into a flat {name: {...}} map."""
    benchmarks = {}
    for path in paths:
        with open(path) as f:
            data = json.load(f)
        for b in data.get("benchmarks", []):
            benchmarks[b["name"]] = {
                "category": b["category"],
                "iterations": b["iterations"],
                "ns_per_op": b["ns_per_op"],
                "ops_per_sec": b["ops_per_sec"],
                "bytes_per_op": b.get("bytes_per_op"),
                "mb_per_sec": b.get("mb_per_sec"),
            }
    return benchmarks


def merge_min(existing: dict, new: dict) -> dict:
    """Merge new results into existing, keeping minimum ns_per_op per benchmark."""
    merged = dict(existing)
    for name, data in new.items():
        if name not in merged or data["ns_per_op"] < merged[name]["ns_per_op"]:
            merged[name] = data
    return merged


# ── Snapshot I/O ─────────────────────────────────────────────────────────────

def load_index() -> dict:
    if INDEX_FILE.exists():
        with open(INDEX_FILE) as f:
            return json.load(f)
    return {"snapshots": []}


def save_index(index: dict):
    HISTORY_DIR.mkdir(parents=True, exist_ok=True)
    with open(INDEX_FILE, "w") as f:
        json.dump(index, f, indent=2)
        f.write("\n")


def load_snapshot(commit_short: str) -> dict | None:
    path = RUNS_DIR / f"{commit_short}.json"
    if path.exists():
        with open(path) as f:
            return json.load(f)
    return None


def save_snapshot(snapshot: dict):
    RUNS_DIR.mkdir(parents=True, exist_ok=True)
    path = RUNS_DIR / f"{snapshot['commit']}.json"
    with open(path, "w") as f:
        json.dump(snapshot, f, indent=2)
        f.write("\n")


def find_baseline(index: dict, current_commit: str) -> dict | None:
    """Find the most recent snapshot that isn't the current commit."""
    for snap in reversed(index["snapshots"]):
        if snap["commit"] != current_commit:
            return load_snapshot(snap["commit"])
    return None


# ── Subcommands ──────────────────────────────────────────────────────────────

def cmd_save(args):
    benches = args.bench.split(",") if args.bench else None
    paths = find_result_files(benches)

    if not paths:
        print("Error: no benchmark result files found. Run `cargo bench` first.",
              file=sys.stderr)
        sys.exit(1)

    benchmarks = load_results(paths)
    if not benchmarks:
        print("Error: no benchmarks found in result files.", file=sys.stderr)
        sys.exit(1)

    commit = git_short_hash()
    commit_full = git_full_hash()
    subject = git_subject()
    dirty = git_is_dirty()

    # Detect bench names from filenames: bench-{name}-results.json
    benches_run = [p.stem.replace("bench-", "").replace("-results", "") for p in paths]

    # Check for existing snapshot — merge if present
    existing = load_snapshot(commit)
    num_runs = 1
    if existing:
        num_runs = existing.get("num_runs", 1) + 1
        benchmarks = merge_min(existing["benchmarks"], benchmarks)

    # Get timestamp from first result file
    with open(paths[0]) as f:
        data = json.load(f)
    timestamp = data.get("timestamp", "")

    snapshot = {
        "commit": commit,
        "commit_full": commit_full,
        "subject": subject,
        "timestamp": timestamp,
        "dirty": dirty,
        "num_runs": num_runs,
        "benchmarks": benchmarks,
    }
    save_snapshot(snapshot)

    # Update index
    index = load_index()
    # Remove existing entry for this commit if present
    index["snapshots"] = [s for s in index["snapshots"] if s["commit"] != commit]
    index["snapshots"].append({
        "commit": commit,
        "commit_full": commit_full,
        "subject": subject,
        "timestamp": timestamp,
        "benches_run": benches_run,
        "num_runs": num_runs,
        "dirty": dirty,
    })
    save_index(index)

    dirty_flag = " (dirty)" if dirty else ""
    print(f"Saved snapshot: {commit}{dirty_flag} — {subject}")
    print(f"  {len(benchmarks)} benchmarks from {len(paths)} file(s), run #{num_runs}")


def cmd_list(args):
    index = load_index()
    if not index["snapshots"]:
        print("No snapshots stored yet. Run `bench_track.py save` after benchmarking.")
        return

    # Header
    print(f"\n{'Commit':<10} {'Date':<12} {'Runs':>4}  {'Dirty':>5}  {'Benches':<20}  Subject")
    print("=" * 90)

    for snap in index["snapshots"]:
        commit = snap["commit"]
        date = snap.get("timestamp", "")[:10]
        runs = snap.get("num_runs", 1)
        dirty = "yes" if snap.get("dirty") else ""
        benches = ",".join(snap.get("benches_run", []))
        if len(benches) > 20:
            benches = benches[:17] + "..."
        subject = snap.get("subject", "")
        if len(subject) > 40:
            subject = subject[:37] + "..."
        print(f"{commit:<10} {date:<12} {runs:>4}  {dirty:>5}  {benches:<20}  {subject}")

    print()


def cmd_compare(args):
    threshold_override = args.threshold

    # Load current results
    current_commit = git_short_hash()
    current_snap = load_snapshot(current_commit)

    if current_snap is None:
        # No saved snapshot — try loading from target/ directly
        paths = find_result_files()
        if not paths:
            print("Error: no current results. Run benchmarks or `bench_track.py save` first.",
                  file=sys.stderr)
            sys.exit(1)
        current_benchmarks = load_results(paths)
        current_label = f"{current_commit} (unsaved, from target/)"
        current_runs = "?"
    else:
        current_benchmarks = current_snap["benchmarks"]
        current_label = f"{current_snap['commit']} ({current_snap.get('subject', '')[:40]})"
        current_runs = current_snap.get("num_runs", 1)

    # Load baseline
    if args.baseline:
        baseline_short = git_resolve_ref(args.baseline)
        baseline_snap = load_snapshot(baseline_short)
        if baseline_snap is None:
            print(f"Error: no snapshot for '{args.baseline}' (resolved to {baseline_short}).",
                  file=sys.stderr)
            print("Available snapshots:", file=sys.stderr)
            index = load_index()
            for s in index["snapshots"]:
                print(f"  {s['commit']}  {s.get('subject', '')[:50]}", file=sys.stderr)
            sys.exit(1)
    else:
        index = load_index()
        baseline_snap = find_baseline(index, current_commit)
        if baseline_snap is None:
            print("Error: no baseline snapshot found. Save at least two snapshots.",
                  file=sys.stderr)
            sys.exit(1)

    baseline_benchmarks = baseline_snap["benchmarks"]
    baseline_label = f"{baseline_snap['commit']} ({baseline_snap.get('subject', '')[:40]})"
    baseline_runs = baseline_snap.get("num_runs", 1)

    # Compare
    print_comparison(
        baseline_label, baseline_runs, baseline_benchmarks,
        current_label, current_runs, current_benchmarks,
        threshold_override,
    )


def print_comparison(
    baseline_label: str, baseline_runs, baseline_benchmarks: dict,
    current_label: str, current_runs, current_benchmarks: dict,
    threshold_override: float | None,
):
    """Print a comparison table and return exit code (1 if regressions)."""
    print()
    print("monterey benchmark comparison")
    print(f"baseline: {baseline_label} — {baseline_runs} run(s)")
    print(f"current:  {current_label} — {current_runs} run(s)")
    print()

    # Collect all benchmark names present in both
    all_names = sorted(
        set(baseline_benchmarks.keys()) | set(current_benchmarks.keys())
    )

    rows = []
    faster = slower = unchanged = new_count = removed_count = 0

    for name in all_names:
        base = baseline_benchmarks.get(name)
        curr = current_benchmarks.get(name)

        if base is None:
            new_count += 1
            continue
        if curr is None:
            removed_count += 1
            continue

        category = curr.get("category", base.get("category", ""))
        base_ns = base["ns_per_op"]
        curr_ns = curr["ns_per_op"]

        if base_ns == 0:
            pct = 0.0
        else:
            pct = ((curr_ns - base_ns) / base_ns) * 100

        if threshold_override is not None:
            threshold = threshold_override
        else:
            threshold = NOISY_CATEGORIES.get(category, DEFAULT_THRESHOLD)

        if pct < -threshold:
            status = "FASTER"
            faster += 1
        elif pct > threshold:
            noisy = " (noisy)" if category in NOISY_CATEGORIES else ""
            status = f"SLOWER{noisy}"
            slower += 1
        else:
            status = "--"
            unchanged += 1

        rows.append((name, category, base_ns, curr_ns, pct, status))

    # Print table
    hdr = f"  {'Benchmark':<28} {'Category':<16} {'Baseline':>12} {'Current':>12} {'Change':>9}  Status"
    print(hdr)
    print("  " + "=" * (len(hdr) - 2))

    for name, category, base_ns, curr_ns, pct, status in rows:
        sign = "+" if pct >= 0 else ""
        print(
            f"  {name:<28} {category:<16} {base_ns:>10.1f} ns {curr_ns:>10.1f} ns "
            f"{sign}{pct:>6.1f}%  {status}"
        )

    print()
    parts = []
    if faster:
        parts.append(f"{faster} faster")
    if slower:
        parts.append(f"{slower} slower")
    if unchanged:
        parts.append(f"{unchanged} unchanged")
    if new_count:
        parts.append(f"{new_count} new")
    if removed_count:
        parts.append(f"{removed_count} removed")
    print(f"  Summary: {', '.join(parts)}")
    print()

    if slower > 0:
        sys.exit(1)


def cmd_run(args):
    benches = args.bench.split(",") if args.bench else None
    bench_list = benches if benches else ALL_BENCHES
    num_runs = args.runs

    # Run benchmarks
    for run_idx in range(num_runs):
        if num_runs > 1:
            print(f"\n{'='*60}")
            print(f"Run {run_idx + 1}/{num_runs}")
            print(f"{'='*60}")

        for bench in bench_list:
            print(f"\nRunning: cargo bench --bench {bench}")
            result = subprocess.run(
                ["cargo", "bench", "--bench", bench],
                capture_output=False,
            )
            if result.returncode != 0:
                print(f"Warning: bench '{bench}' failed (exit {result.returncode}), skipping.",
                      file=sys.stderr)

        # Save after each run (merge_min accumulates minimums)
        save_args = argparse.Namespace(bench=args.bench)
        cmd_save(save_args)

    # Compare
    if args.baseline:
        compare_args = argparse.Namespace(baseline=args.baseline, threshold=args.threshold)
    else:
        compare_args = argparse.Namespace(baseline=None, threshold=args.threshold)
    cmd_compare(compare_args)


# ── CLI ──────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Track monterey benchmark results across commits",
    )
    sub = parser.add_subparsers(dest="command")

    # save
    p_save = sub.add_parser("save", help="Save current results as a snapshot")
    p_save.add_argument("--bench", default=None,
                        help="Comma-separated bench names (default: all in target/)")
    p_save.add_argument("--all", action="store_true",
                        help="Include all result files in target/")

    # list
    sub.add_parser("list", help="List stored snapshots")

    # compare
    p_cmp = sub.add_parser("compare", help="Compare current vs baseline")
    p_cmp.add_argument("baseline", nargs="?", default=None,
                       help="Baseline git ref (default: most recent non-HEAD snapshot)")
    p_cmp.add_argument("--threshold", type=float, default=None,
                       help="Override all category thresholds (%%)")

    # run
    p_run = sub.add_parser("run", help="Build, run, save, and compare benchmarks")
    p_run.add_argument("--bench", default=None,
                       help="Comma-separated bench names (default: all)")
    p_run.add_argument("--all", action="store_true",
                       help="Run all benchmarks")
    p_run.add_argument("--baseline", default=None,
                       help="Baseline git ref for comparison")
    p_run.add_argument("--runs", type=int, default=1,
                       help="Number of runs (keep minimum ns_per_op)")
    p_run.add_argument("--threshold", type=float, default=None,
                       help="Override all category thresholds (%%)")

    args = parser.parse_args()

    if args.command == "save":
        cmd_save(args)
    elif args.command == "list":
        cmd_list(args)
    elif args.command == "compare":
        cmd_compare(args)
    elif args.command == "run":
        cmd_run(args)
    else:
        parser.print_help()
        sys.exit(1)


if __name__ == "__main__":
    main()
