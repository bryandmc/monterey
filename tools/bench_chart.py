#!/usr/bin/env python3
"""Generate an HTML report with SVG bar charts from benchmark results.

Usage:
    python3 tools/bench_chart.py                        # default: all bench-*-results.json in target/
    python3 tools/bench_chart.py path/to/results.json   # single input
    python3 tools/bench_chart.py a.json b.json c.json   # merge multiple inputs
    python3 tools/bench_chart.py target/*.json --output report.html
"""

import argparse
import glob
import json
import sys
from pathlib import Path

# ── Color scheme per category ─────────────────────────────────────────────────

COLORS = {
    "executor": "#4A90D9",
    "channel":  "#50C878",
    "timer":    "#E8963E",
    "io":       "#9B59B6",
    "buffered": "#4A90D9",
    "direct":   "#E05555",
    "metadata": "#50C878",
    "sync":     "#E8963E",
    "splice":   "#9B59B6",
    "task_spawn": "#4A90D9",
    "scheduler": "#E8963E",
    "chain":    "#9B59B6",
    "msg_ring": "#E05555",
    "tcp":      "#4A90D9",
    "udp":      "#50C878",
    "accept":   "#E8963E",
    "net":      "#9B59B6",
    "connection": "#E8963E",
    "tcp_send": "#E05555",
    "recv_buf": "#E05555",
    "read_buf": "#E05555",
    "tcp_throughput": "#4A90D9",
    "tcp_latency": "#9B59B6",
    "udp_latency": "#50C878",
    "proxy": "#E05555",
    "sqpoll_net_echo":    "#9B59B6",
    "sqpoll_net_send":    "#E05555",
    "sqpoll_net_thru":    "#4A90D9",
    "sqpoll_disk_read":   "#50C878",
    "sqpoll_disk_write":  "#E8963E",
    "sqpoll_disk_fsync":  "#9B59B6",
    "sqpoll_disk_conc":   "#4A90D9",
    "sqpoll_disk_rand":   "#E05555",
    "sqpoll_disk_rand_conc": "#E8963E",
    "sqpoll_task_spawn":  "#4A90D9",
    "sqpoll_task_io":     "#50C878",
    "sqpoll_net_conc":    "#E8963E",
    "sqpoll_timer":       "#9B59B6",
    "sqpoll_timer_conc":  "#50C878",
    "sync_uncontended":   "#E8963E",
    "sync_contended":     "#E05555",
    "sync_signal":        "#9B59B6",
    "xdp_rx":             "#4A90D9",
    "throughput":         "#4A90D9",
    "latency":            "#4A90D9",
}

DEFAULT_COLOR = "#888888"


def format_ns(ns: float) -> str:
    """Format a nanosecond value with compact units."""
    if ns >= 1_000_000:
        return f"{ns / 1_000_000:.2f} ms"
    elif ns >= 1_000:
        return f"{ns / 1_000:.1f} \u00b5s"
    else:
        return f"{ns:.1f} ns"


# ── SVG chart generation ─────────────────────────────────────────────────────

def _bar_color(category: str, name: str) -> str:
    """Pick a bar color, with special handling for comparison categories."""
    if category == "tcp_send":
        if name.startswith("send_zc"):
            return "#4A90D9"  # blue for zero-copy
        return "#E05555"      # red for regular send
    if category == "recv_buf":
        if "bufselect" in name:
            return "#4A90D9"  # blue for buffer-select (provided ring)
        if "prealloc" in name:
            return "#E8963E"  # orange for pre-allocated
        return "#E05555"      # red for heap
    if category == "read_buf":
        if "fixed" in name:
            return "#4A90D9"  # blue for read_fixed (pre-pinned)
        return "#E05555"      # red for read_regular
    if category == "accept":
        if "multi" in name:
            return "#4A90D9"  # blue for multishot
        return "#E05555"      # red for single
    if category == "proxy":
        if "splice" in name:
            return "#4A90D9"  # blue for splice (zero-copy)
        return "#E05555"      # red for manual
    if category.startswith("sqpoll_"):
        if name.startswith("sqpoll_"):
            return "#4A90D9"  # blue for SQPOLL
        return "#E05555"      # red for default
    if category.startswith("sync_"):
        if "futex" in name or "condvar" in name:
            return "#4A90D9"  # blue for futex-backed
        return "#E05555"      # red for userspace
    if category == "xdp_rx":
        if "drain_batch" in name:
            return "#4A90D9"  # blue for batch
        return "#E05555"      # red for try_recv
    if category in ("throughput", "latency"):
        if name.startswith("xdp-sqpoll"):
            return "#9B59B6"  # purple for SQPOLL
        if name.startswith("xdp-int"):
            return "#50C878"  # green for interrupt
        if name.startswith("xdp"):
            return "#4A90D9"  # blue for busypoll
        return "#E05555"      # red for kernel
    return COLORS.get(category, DEFAULT_COLOR)


def make_bar_chart(category: str, benchmarks: list[dict], width: int = 800) -> str:
    """Generate an SVG horizontal bar chart for a single category.

    Each chart uses its own scale so bars are readable within that category.
    """
    bar_height = 36
    label_width = 200
    value_width = 200
    chart_width = width - label_width - value_width
    padding = 8
    top_margin = 40

    max_ns = max(b["ns_per_op"] for b in benchmarks)
    if max_ns == 0:
        max_ns = 1

    total_height = top_margin + len(benchmarks) * (bar_height + padding) + padding
    lines = []
    lines.append(
        f'<svg xmlns="http://www.w3.org/2000/svg" '
        f'width="{width}" height="{total_height}" '
        f'style="font-family: monospace; font-size: 13px;">'
    )

    # Title.
    TITLES = {
        "tcp_send": "tcp_send: send (red) vs send_zc (blue)",
        "recv_buf": "recv_buf: heap (red) / prealloc (orange) / bufselect (blue)",
        "read_buf": "read_buf: regular (red) vs fixed (blue)",
        "tcp_throughput": "tcp_throughput: sustained streaming (ns/chunk)",
        "tcp_latency": "tcp_latency: echo round-trip by message size",
        "udp_latency": "udp_latency: echo round-trip by message size",
        "accept": "accept: single (red) vs multishot (blue)",
        "proxy": "proxy: manual read+send (red) vs splice (blue)",
        "sqpoll_net_echo": "sqpoll_net_echo: default (red) vs SQPOLL (blue) — TCP echo RTT",
        "sqpoll_net_send": "sqpoll_net_send: default (red) vs SQPOLL (blue) — TCP send 1 KiB",
        "sqpoll_net_thru": "sqpoll_net_thru: default (red) vs SQPOLL (blue) — TCP streaming",
        "sqpoll_disk_read": "sqpoll_disk_read: default (red) vs SQPOLL (blue) — buffered read 4 KiB",
        "sqpoll_disk_write": "sqpoll_disk_write: default (red) vs SQPOLL (blue) — buffered write 4 KiB",
        "sqpoll_disk_fsync": "sqpoll_disk_fsync: default (red) vs SQPOLL (blue) — write + fsync 4 KiB",
        "sqpoll_disk_conc": "sqpoll_disk_conc: default (red) vs SQPOLL (blue) — 64 concurrent 4 KiB",
        "sqpoll_disk_rand": "sqpoll_disk_rand: default (red) vs SQPOLL (blue) — serial random 4 KiB",
        "sqpoll_disk_rand_conc": "sqpoll_disk_rand_conc: default (red) vs SQPOLL (blue) — 64 concurrent random 4 KiB",
        "sqpoll_task_spawn": "sqpoll_task_spawn: default (red) vs SQPOLL (blue) — spawn throughput",
        "sqpoll_task_io": "sqpoll_task_io: default (red) vs SQPOLL (blue) — I/O task throughput",
        "sqpoll_net_conc": "sqpoll_net_conc: default (red) vs SQPOLL (blue) — 32 concurrent TCP connections",
        "sqpoll_timer": "sqpoll_timer: default (red) vs SQPOLL (blue) — serial sleep(50µs)",
        "sqpoll_timer_conc": "sqpoll_timer_conc: default (red) vs SQPOLL (blue) — 64 concurrent sleep(50µs)",
        "sync_uncontended": "sync_uncontended: userspace (red) vs futex (blue) — uncontended lock/unlock",
        "sync_contended": "sync_contended: userspace (red) vs futex (blue) — contended lock",
        "sync_signal": "sync_signal: userspace Notify (red) vs futex Condvar (blue) — ping-pong",
        "xdp_rx": "xdp_rx: try_recv (red) vs drain_batch (blue) — raw AF_XDP receive",
        "throughput": "throughput: kernel (red) / busypoll (blue) / interrupt (green) / SQPOLL (purple) — UDP pps",
        "latency": "latency: kernel (red) / busypoll (blue) / interrupt (green) / SQPOLL (purple) — UDP echo RTT",
    }
    title = TITLES.get(category, category)
    lines.append(
        f'  <text x="{width // 2}" y="24" text-anchor="middle" '
        f'font-size="16" font-weight="bold" fill="#333">{title}</text>'
    )

    for i, b in enumerate(benchmarks):
        y = top_margin + i * (bar_height + padding)
        bar_w = (b["ns_per_op"] / max_ns) * chart_width
        bar_w = max(bar_w, 2)  # minimum visible width
        color = _bar_color(category, b["name"])

        # Label.
        lines.append(
            f'  <text x="{label_width - 8}" y="{y + bar_height // 2 + 5}" '
            f'text-anchor="end" fill="#333">{b["name"]}</text>'
        )

        # Bar.
        lines.append(
            f'  <rect x="{label_width}" y="{y}" '
            f'width="{bar_w:.1f}" height="{bar_height}" '
            f'rx="3" fill="{color}" opacity="0.85"/>'
        )

        # Value.
        ns = b["ns_per_op"]
        label = format_ns(ns)

        mbps = b.get("mb_per_sec")
        if mbps is not None:
            if mbps >= 1_000:
                label += f"  ({mbps / 1_000:.2f} GB/s)"
            else:
                label += f"  ({mbps:.1f} MB/s)"

        p99 = b.get("p99_ns")
        if p99 is not None:
            label += f"  p99: {format_ns(p99)}"

        lines.append(
            f'  <text x="{label_width + bar_w + 8}" y="{y + bar_height // 2 + 5}" '
            f'fill="#555">{label}</text>'
        )

    lines.append("</svg>")
    return "\n".join(lines)


# ── HTML report ──────────────────────────────────────────────────────────────

def generate_html(benchmarks: list[dict], timestamp: str = "unknown") -> str:
    # Group by category, preserving order.
    categories: dict[str, list[dict]] = {}
    for b in benchmarks:
        cat = b["category"]
        categories.setdefault(cat, []).append(b)

    charts_html = []
    for cat, benches in categories.items():
        svg = make_bar_chart(cat, benches)
        charts_html.append(f'<div class="chart">{svg}</div>')

    # Summary table.
    has_throughput = any(b.get("mb_per_sec") is not None for b in benchmarks)
    has_p99 = any(b.get("p99_ns") is not None for b in benchmarks)
    table_rows = []
    for b in benchmarks:
        ns = b["ns_per_op"]
        ops = b["ops_per_sec"]
        mbps = b.get("mb_per_sec")
        tp_cell = f"<td class='num'>{mbps:,.1f}</td>" if mbps is not None else "<td class='num'>-</td>"
        p99 = b.get("p99_ns")
        p99_cell = f"<td class='num'>{format_ns(p99)}</td>" if p99 is not None else "<td class='num'>-</td>"
        table_rows.append(
            f"<tr>"
            f"<td>{b['category']}</td>"
            f"<td>{b['name']}</td>"
            f"<td class='num'>{b['iterations']:,}</td>"
            f"<td class='num'>{ns:,.1f}</td>"
            f"{p99_cell if has_p99 else ''}"
            f"{tp_cell if has_throughput else ''}"
            f"<td class='num'>{ops:,.0f}</td>"
            f"</tr>"
        )

    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>monterey benchmark report</title>
<style>
  body {{
    font-family: "SF Mono", "Cascadia Code", "Fira Code", monospace;
    max-width: 1000px;
    margin: 40px auto;
    padding: 0 20px;
    background: #fafafa;
    color: #333;
  }}
  h1 {{
    font-size: 22px;
    border-bottom: 2px solid #333;
    padding-bottom: 8px;
  }}
  .meta {{
    color: #777;
    font-size: 13px;
    margin-bottom: 24px;
  }}
  .chart {{
    margin: 24px 0;
    background: #fff;
    border: 1px solid #ddd;
    border-radius: 6px;
    padding: 16px;
  }}
  table {{
    width: 100%;
    border-collapse: collapse;
    margin-top: 32px;
    font-size: 13px;
  }}
  th, td {{
    padding: 6px 12px;
    text-align: left;
    border-bottom: 1px solid #ddd;
  }}
  th {{
    background: #f0f0f0;
    font-weight: bold;
  }}
  td.num {{
    text-align: right;
    font-variant-numeric: tabular-nums;
  }}
</style>
</head>
<body>
  <h1>monterey benchmark report</h1>
  <div class="meta">Generated: {timestamp}</div>

  {"".join(charts_html)}

  <table>
    <thead>
      <tr>
        <th>Category</th>
        <th>Benchmark</th>
        <th style="text-align:right">Iterations</th>
        <th style="text-align:right">ns/op</th>
        {'<th style="text-align:right">p99</th>' if has_p99 else ''}
        {'<th style="text-align:right">MB/s</th>' if has_throughput else ''}
        <th style="text-align:right">ops/sec</th>
      </tr>
    </thead>
    <tbody>
      {"".join(table_rows)}
    </tbody>
  </table>
</body>
</html>
"""


# ── Main ─────────────────────────────────────────────────────────────────────

def _find_default_inputs() -> list[Path]:
    """Find all bench*results.json files in target/."""
    paths = sorted(Path("target").glob("bench*results.json"))
    return paths


def main():
    parser = argparse.ArgumentParser(description="Generate HTML benchmark report")
    parser.add_argument("inputs", nargs="*",
                        help="Paths to benchmark JSON results (default: all bench-*-results.json in target/)")
    parser.add_argument("--output", "-o", default=None,
                        help="Output HTML path (default: target/bench-report.html)")
    args = parser.parse_args()

    if args.inputs:
        input_paths = [Path(p) for p in args.inputs]
    else:
        input_paths = _find_default_inputs()

    if not input_paths:
        print("Error: no benchmark JSON files found. Run `cargo bench` first.", file=sys.stderr)
        sys.exit(1)

    output_path = Path(args.output) if args.output else Path("target/bench-report.html")

    # Merge all JSON files.
    all_benchmarks = []
    latest_timestamp = "unknown"
    for path in input_paths:
        if not path.exists():
            print(f"Warning: {path} not found, skipping.", file=sys.stderr)
            continue
        with open(path) as f:
            data = json.load(f)
        latest_timestamp = data.get("timestamp", latest_timestamp)
        all_benchmarks.extend(data.get("benchmarks", []))

    if not all_benchmarks:
        print("Error: no benchmarks found in input files.", file=sys.stderr)
        sys.exit(1)

    print(f"Merging {len(input_paths)} file(s): {', '.join(p.name for p in input_paths)}")
    print(f"Total benchmarks: {len(all_benchmarks)}")

    html = generate_html(all_benchmarks, latest_timestamp)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(html)
    print(f"Report written to {output_path}")


if __name__ == "__main__":
    main()
