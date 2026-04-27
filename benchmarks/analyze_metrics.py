#!/usr/bin/env python3
"""
analyze_metrics.py

WHY: The project needs reproducible experimental results with comparison
charts for the demo presentation. This script reads SQLite metrics databases
from multiple experiment runs and generates side-by-side comparisons of
all 3 cache strategies (disabled, batch, cross-batch).

WHAT IT DOES:
  1. Scans a results directory for metricCollector.db files
  2. Extracts per-batch latency segments (Fetch, Process, Flush, Total)
  3. Extracts throughput metrics (OutputRate, InputRate)
  4. Generates comparison bar charts and time-series plots
  5. Outputs a CSV summary table

HOW TO RUN:
  python benchmarks/analyze_metrics.py --results-dir query/savedresults
  python benchmarks/analyze_metrics.py --results-dir query/savedresults/perf_*

OUTPUT:
  graphs/perf_comparison_bar.png       - Bar chart comparing avg batch time
  graphs/perf_latency_breakdown.png    - Stacked bar: fetch/process/flush
  graphs/perf_throughput_comparison.png - Throughput comparison
  graphs/perf_timeseries.png           - Latency over time
  benchmarks/summary.csv               - CSV with all metrics
"""

import argparse
import csv
import os
import sqlite3
import sys
from collections import defaultdict

# Try to import matplotlib; if not available, skip chart generation
try:
    import matplotlib
    matplotlib.use("Agg")  # non-interactive backend for saving to file
    import matplotlib.pyplot as plt
    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False
    print("[WARN] matplotlib not installed. Charts will be skipped.")
    print("       Install with: pip install matplotlib")


def find_metric_dbs(results_dir):
    """Find all metricCollector.db files under the results directory."""
    dbs = {}
    for entry in sorted(os.listdir(results_dir)):
        db_path = os.path.join(results_dir, entry, "metricCollector.db")
        if os.path.isfile(db_path):
            dbs[entry] = db_path
    return dbs


def query_metric(db_path, metric_type):
    """Extract time-series data for a given metric type from SQLite."""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT timestamp, metric_value FROM metrics "
            "WHERE metric_type = ? AND metric_value >= 0 "
            "ORDER BY timestamp",
            (metric_type,),
        )
        rows = cursor.fetchall()
    except sqlite3.OperationalError:
        rows = []
    conn.close()
    return rows


def query_avg_metric(db_path, metric_type):
    """Get average value for a metric type, ignoring invalid (-1) values."""
    conn = sqlite3.connect(db_path)
    cursor = conn.cursor()
    try:
        cursor.execute(
            "SELECT AVG(metric_value) FROM metrics "
            "WHERE metric_type = ? AND metric_value >= 0",
            (metric_type,),
        )
        result = cursor.fetchone()
    except sqlite3.OperationalError:
        result = (None,)
    conn.close()
    return result[0] if result and result[0] is not None else 0.0


def extract_summary(db_path):
    """Extract summary statistics from one experiment's metric DB."""
    return {
        "avg_fetch_time_ms": query_avg_metric(db_path, "Latency.FetchTime") / 1e6,
        "avg_process_time_ms": query_avg_metric(db_path, "Latency.ProcessTime") / 1e6,
        "avg_flush_time_ms": query_avg_metric(db_path, "Latency.FlushTime") / 1e6,
        "avg_total_batch_ms": query_avg_metric(db_path, "Latency.TotalBatchTime") / 1e6,
        "avg_output_rate": query_avg_metric(db_path, "OutputRate"),
        "avg_input_rate": query_avg_metric(db_path, "InputRate"),
        "avg_idle_pct": query_avg_metric(db_path, "IdleRate"),
        "avg_backpressure_pct": query_avg_metric(db_path, "BackpressureRate"),
    }


def write_csv(summaries, output_path):
    """Write summary statistics to CSV."""
    if not summaries:
        print("[WARN] No data to write to CSV.")
        return

    fieldnames = ["experiment"] + list(next(iter(summaries.values())).keys())

    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for name, stats in sorted(summaries.items()):
            row = {"experiment": name}
            row.update({k: f"{v:.4f}" for k, v in stats.items()})
            writer.writerow(row)

    print(f"[OK] Summary CSV written to {output_path}")


def plot_comparison_bar(summaries, output_path):
    """Bar chart comparing average total batch time across experiments."""
    if not HAS_MATPLOTLIB:
        return

    names = sorted(summaries.keys())
    values = [summaries[n]["avg_total_batch_ms"] for n in names]

    # Color by cache mode
    colors = []
    for name in names:
        if "disabled" in name:
            colors.append("#e74c3c")
        elif "crossbatch" in name or "cross-batch" in name:
            colors.append("#2ecc71")
        else:
            colors.append("#3498db")

    fig, ax = plt.subplots(figsize=(max(10, len(names) * 1.2), 6))
    bars = ax.bar(range(len(names)), values, color=colors)
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(names, rotation=45, ha="right", fontsize=8)
    ax.set_ylabel("Avg Total Batch Time (ms)")
    ax.set_title("Cache Strategy: Average Batch Latency Comparison")

    # Add value labels on bars
    for bar, val in zip(bars, values):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(),
                f"{val:.2f}", ha="center", va="bottom", fontsize=7)

    # Legend
    from matplotlib.patches import Patch
    legend_elements = [
        Patch(facecolor="#3498db", label="batch"),
        Patch(facecolor="#e74c3c", label="disabled"),
        Patch(facecolor="#2ecc71", label="cross-batch"),
    ]
    ax.legend(handles=legend_elements, loc="upper right")

    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    plt.close()
    print(f"[OK] Bar chart saved to {output_path}")


def plot_latency_breakdown(summaries, output_path):
    """Stacked bar chart showing fetch/process/flush breakdown."""
    if not HAS_MATPLOTLIB:
        return

    names = sorted(summaries.keys())
    fetch = [summaries[n]["avg_fetch_time_ms"] for n in names]
    process = [summaries[n]["avg_process_time_ms"] for n in names]
    flush = [summaries[n]["avg_flush_time_ms"] for n in names]

    fig, ax = plt.subplots(figsize=(max(10, len(names) * 1.2), 6))
    x = range(len(names))

    ax.bar(x, fetch, label="Fetch", color="#3498db")
    ax.bar(x, process, bottom=fetch, label="Process", color="#e67e22")
    ax.bar(x, flush, bottom=[f + p for f, p in zip(fetch, process)],
           label="Flush", color="#9b59b6")

    ax.set_xticks(x)
    ax.set_xticklabels(names, rotation=45, ha="right", fontsize=8)
    ax.set_ylabel("Time (ms)")
    ax.set_title("Per-Batch Latency Breakdown: Fetch / Process / Flush")
    ax.legend()

    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    plt.close()
    print(f"[OK] Latency breakdown saved to {output_path}")


def plot_throughput_comparison(summaries, output_path):
    """Bar chart comparing output rate (records/sec) across experiments."""
    if not HAS_MATPLOTLIB:
        return

    names = sorted(summaries.keys())
    rates = [summaries[n]["avg_output_rate"] for n in names]

    colors = []
    for name in names:
        if "disabled" in name:
            colors.append("#e74c3c")
        elif "crossbatch" in name or "cross-batch" in name:
            colors.append("#2ecc71")
        else:
            colors.append("#3498db")

    fig, ax = plt.subplots(figsize=(max(10, len(names) * 1.2), 6))
    bars = ax.bar(range(len(names)), rates, color=colors)
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(names, rotation=45, ha="right", fontsize=8)
    ax.set_ylabel("Output Rate (records/sec)")
    ax.set_title("Cache Strategy: Throughput Comparison")

    for bar, val in zip(bars, rates):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(),
                f"{val:.0f}", ha="center", va="bottom", fontsize=7)

    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    plt.close()
    print(f"[OK] Throughput chart saved to {output_path}")


def plot_timeseries(dbs, metric_type, ylabel, title, output_path):
    """Time-series line plot for a metric across experiments."""
    if not HAS_MATPLOTLIB:
        return

    fig, ax = plt.subplots(figsize=(12, 6))

    for name, db_path in sorted(dbs.items()):
        rows = query_metric(db_path, metric_type)
        if not rows:
            continue

        # Convert timestamps to relative seconds
        times = []
        values = []
        t0 = None
        for ts, val in rows:
            if t0 is None:
                t0 = ts
            times.append(len(times))  # approximate seconds
            values.append(val / 1e6 if "Time" in metric_type else val)

        ax.plot(times, values, label=name, linewidth=1.2, alpha=0.8)

    ax.set_xlabel("Time (reporting intervals)")
    ax.set_ylabel(ylabel)
    ax.set_title(title)
    ax.legend(fontsize=7, loc="upper right")

    plt.tight_layout()
    plt.savefig(output_path, dpi=150)
    plt.close()
    print(f"[OK] Time series saved to {output_path}")


def main():
    parser = argparse.ArgumentParser(
        description="Analyze HoloStream benchmark metrics and generate comparison charts."
    )
    parser.add_argument(
        "--results-dir",
        default="query/savedresults",
        help="Directory containing experiment result subdirectories "
             "(each with a metricCollector.db file).",
    )
    parser.add_argument(
        "--output-dir",
        default="graphs",
        help="Directory to save generated charts.",
    )
    parser.add_argument(
        "--csv-output",
        default="benchmarks/summary.csv",
        help="Path for the CSV summary output.",
    )
    args = parser.parse_args()

    # Find all metric databases
    dbs = find_metric_dbs(args.results_dir)
    if not dbs:
        print(f"[ERROR] No metricCollector.db files found in {args.results_dir}/")
        print("        Run the performance suite first:")
        print("        cd query/test && go test -v -run TestPerformanceSuiteAll -timeout 30m")
        sys.exit(1)

    print(f"Found {len(dbs)} experiment(s):")
    for name in sorted(dbs.keys()):
        print(f"  - {name}")

    # Extract summaries
    summaries = {}
    for name, db_path in dbs.items():
        summaries[name] = extract_summary(db_path)

    # Write CSV summary
    os.makedirs(os.path.dirname(args.csv_output) or ".", exist_ok=True)
    write_csv(summaries, args.csv_output)

    # Generate charts
    os.makedirs(args.output_dir, exist_ok=True)

    plot_comparison_bar(
        summaries,
        os.path.join(args.output_dir, "perf_comparison_bar.png"),
    )
    plot_latency_breakdown(
        summaries,
        os.path.join(args.output_dir, "perf_latency_breakdown.png"),
    )
    plot_throughput_comparison(
        summaries,
        os.path.join(args.output_dir, "perf_throughput_comparison.png"),
    )
    plot_timeseries(
        dbs,
        "Latency.TotalBatchTime",
        "Total Batch Time (ms)",
        "Total Batch Latency Over Time",
        os.path.join(args.output_dir, "perf_timeseries.png"),
    )

    print("\n[DONE] Analysis complete.")
    print(f"  CSV: {args.csv_output}")
    print(f"  Charts: {args.output_dir}/")


if __name__ == "__main__":
    main()
