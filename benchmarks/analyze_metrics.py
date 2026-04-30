#!/usr/bin/env python3
"""
benchmarks/analyze_metrics.py

WHY: Each performance experiment writes a metricCollector.db (SQLite) with
per-second per-operator metrics. This script collects all such DBs from a
results directory and produces a CSV summary plus comparison charts so the
3 cache strategies can be evaluated visually.

WHAT: Scans the given --results-dir for subdirectories containing a
metricCollector.db, extracts averages, and writes:
  - summary.csv: per-experiment averaged metrics
  - graphs/*.png: comparison bar charts, latency breakdown, throughput,
                  time-series

WORKS FOR: both local results (query/savedresults/) and CloudLab results
(scripts/perfCloudlab/results/).

HOW: python benchmarks/analyze_metrics.py --results-dir query/savedresults
"""

import argparse
import csv
import os
import sqlite3
import sys

# matplotlib is optional; the CSV is produced regardless.
try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    HAS_MATPLOTLIB = True
except ImportError:
    HAS_MATPLOTLIB = False


PLOT_TIMESERIES_SMOOTHING_WINDOW = 5


def find_metric_dbs(results_dir):
    """Return {experiment_name -> db_path} for every subdir with a metricCollector.db."""
    dbs = {}
    if not os.path.isdir(results_dir):
        return dbs
    for entry in sorted(os.listdir(results_dir)):
        db_path = os.path.join(results_dir, entry, "metricCollector.db")
        if os.path.isfile(db_path):
            dbs[entry] = db_path
    return dbs


def query_avg_metric(db_path, metric_type):
    """Average of a given metric type across all rows, ignoring sentinel -1 values."""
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


def query_metric_series(db_path, metric_type):
    """Return [(timestamp, value)] ordered by timestamp; for time-series plots."""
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


def moving_average(values, window):
    """Return a trailing moving average with the same length as input."""
    if window <= 1 or not values:
        return values

    smoothed = []
    running_sum = 0.0
    for idx, value in enumerate(values):
        running_sum += value
        if idx >= window:
            running_sum -= values[idx - window]
        current_window = min(idx + 1, window)
        smoothed.append(running_sum / current_window)

    return smoothed


def extract_summary(db_path):
    """Per-experiment averaged metrics. Latency segments converted ns -> ms."""
    return {
        "avg_fetch_time_ms":   query_avg_metric(db_path, "Latency.FetchTime") / 1e6,
        "avg_process_time_ms": query_avg_metric(db_path, "Latency.ProcessTime") / 1e6,
        "avg_flush_time_ms":   query_avg_metric(db_path, "Latency.FlushTime") / 1e6,
        "avg_total_batch_ms":  query_avg_metric(db_path, "Latency.TotalBatchTime") / 1e6,
        "avg_output_rate":     query_avg_metric(db_path, "OutputRate"),
        "avg_input_rate":      query_avg_metric(db_path, "InputRate"),
        "avg_idle_pct":        query_avg_metric(db_path, "IdleRate"),
        "avg_backpressure_pct": query_avg_metric(db_path, "BackpressureRate"),
    }


def write_csv(summaries, output_path):
    if not summaries:
        print("[WARN] No data to write to CSV.")
        return
    fieldnames = ["experiment"] + list(next(iter(summaries.values())).keys())
    os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        for name, stats in sorted(summaries.items()):
            row = {"experiment": name}
            row.update({k: f"{v:.4f}" for k, v in stats.items()})
            writer.writerow(row)
    print(f"[OK] Summary CSV written to {output_path}")


def color_for_experiment(name):
    """Color-code by cache mode visible in the experiment name."""
    if "disabled" in name:
        return "#e74c3c"
    if "crossbatch" in name or "cross-batch" in name:
        return "#2ecc71"
    return "#3498db"  # batch / default


def plot_comparison_bar(summaries, output_path):
    if not HAS_MATPLOTLIB or not summaries:
        return
    names = sorted(summaries.keys())
    values = [summaries[n]["avg_total_batch_ms"] for n in names]
    colors = [color_for_experiment(n) for n in names]

    fig, ax = plt.subplots(figsize=(max(10, len(names) * 1.2), 6))
    bars = ax.bar(range(len(names)), values, color=colors)
    ax.set_xticks(range(len(names)))
    ax.set_xticklabels(names, rotation=45, ha="right", fontsize=8)
    ax.set_ylabel("Avg Total Batch Time (ms)")
    ax.set_title("Cache Strategy: Average Batch Latency Comparison")
    for bar, val in zip(bars, values):
        ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height(),
                f"{val:.2f}", ha="center", va="bottom", fontsize=7)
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
    if not HAS_MATPLOTLIB or not summaries:
        return
    names = sorted(summaries.keys())
    fetch =   [summaries[n]["avg_fetch_time_ms"]   for n in names]
    process = [summaries[n]["avg_process_time_ms"] for n in names]
    flush =   [summaries[n]["avg_flush_time_ms"]   for n in names]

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
    if not HAS_MATPLOTLIB or not summaries:
        return
    names = sorted(summaries.keys())
    rates = [summaries[n]["avg_output_rate"] for n in names]
    colors = [color_for_experiment(n) for n in names]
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
    if not HAS_MATPLOTLIB or not dbs:
        return
    fig, ax = plt.subplots(figsize=(12, 6))
    has_any = False
    for name, db_path in sorted(dbs.items()):
        rows = query_metric_series(db_path, metric_type)
        if not rows:
            continue
        # X axis is the index of each reporting interval (each row is ~1s of data).
        values = [r[1] / 1e6 if "Time" in metric_type else r[1] for r in rows]
        smoothed_values = moving_average(values, PLOT_TIMESERIES_SMOOTHING_WINDOW)
        ax.plot(range(len(smoothed_values)), smoothed_values, label=name, linewidth=1.2, alpha=0.8)
        has_any = True
    if not has_any:
        plt.close()
        return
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
        description="Analyze HoloStream benchmark metrics."
    )
    parser.add_argument(
        "--results-dir",
        default="query/savedresults",
        help="Directory with experiment subdirectories (each containing metricCollector.db)",
    )
    parser.add_argument(
        "--output-dir",
        default="graphs",
        help="Where to save PNG charts.",
    )
    parser.add_argument(
        "--csv-output",
        default="benchmarks/summary.csv",
        help="Where to save the CSV summary.",
    )
    parser.add_argument(
        "--timeseries-smoothing-window",
        type=int,
        default=5,
        help="Trailing moving-average window for time-series plots. Use 1 to disable smoothing.",
    )
    args = parser.parse_args()

    global PLOT_TIMESERIES_SMOOTHING_WINDOW
    PLOT_TIMESERIES_SMOOTHING_WINDOW = max(1, args.timeseries_smoothing_window)

    dbs = find_metric_dbs(args.results_dir)
    if not dbs:
        print(f"[ERROR] No metricCollector.db files found in {args.results_dir}/")
        print("        Expected: <dir>/<experiment>/metricCollector.db")
        sys.exit(1)

    print(f"Found {len(dbs)} experiment(s) in {args.results_dir}:")
    for name in sorted(dbs.keys()):
        print(f"  - {name}")

    summaries = {name: extract_summary(path) for name, path in dbs.items()}

    write_csv(summaries, args.csv_output)

    if not HAS_MATPLOTLIB:
        print("[WARN] matplotlib not installed - charts skipped.")
        print("       pip install matplotlib")
        print("\n[DONE] CSV produced at:", args.csv_output)
        return

    os.makedirs(args.output_dir, exist_ok=True)
    plot_comparison_bar(summaries,
        os.path.join(args.output_dir, "perf_comparison_bar.png"))
    plot_latency_breakdown(summaries,
        os.path.join(args.output_dir, "perf_latency_breakdown.png"))
    plot_throughput_comparison(summaries,
        os.path.join(args.output_dir, "perf_throughput_comparison.png"))
    plot_timeseries(dbs, "Latency.TotalBatchTime",
        "Total Batch Time (ms)",
        "Total Batch Latency Over Time",
        os.path.join(args.output_dir, "perf_timeseries.png"))

    print("\n[DONE] Analysis complete.")
    print(f"  CSV:    {args.csv_output}")
    print(f"  Charts: {args.output_dir}/")


if __name__ == "__main__":
    main()
