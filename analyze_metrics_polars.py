#!/usr/bin/env python3

from __future__ import annotations

import argparse
import math
import re
import sqlite3
import sys
import textwrap
from pathlib import Path

try:
	import matplotlib.pyplot as plt
except ModuleNotFoundError:
	plt = None

try:
	import polars as pl
except ModuleNotFoundError:
	pl = None


LATENCY_BREAKDOWN_METRICS = [
    "Latency.FetchTime",
    "Latency.ProcessTime",
    "Latency.FlushTime",
]

PRESETS = {
    "throughput": ["OutputRate", "InputRate"],
    "utilization": ["IdleRate", "BackpressureRate"],
    "latency": LATENCY_BREAKDOWN_METRICS + ["Latency.TotalBatchTime"],
    "all-core": [
        "OutputRate",
        "InputRate",
        "IdleRate",
        "BackpressureRate",
        "Latency.FetchTime",
        "Latency.ProcessTime",
        "Latency.FlushTime",
        "Latency.TotalBatchTime",
    ],
}

CACHE_MODE_COLORS = {
    "batch": "#3266AD",
    "disabled": "#D85A30",
    "cross-batch": "#1D9E75",
    "unknown": "#7F8C8D",
}

LATENCY_COMPONENT_COLORS = {
    "Latency.FetchTime": "#378ADD",
    "Latency.ProcessTime": "#639922",
    "Latency.FlushTime": "#EF9F27",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Analyze HoloStream metricCollector.db outputs with Polars.",
    )
    parser.add_argument("--db-path", help="Path to one metricCollector.db")
    parser.add_argument(
        "--results-dir",
        help="Directory containing experiment subdirectories with metricCollector.db",
    )
    parser.add_argument(
        "--output-dir",
        default="analysis",
        help="Root output directory for plots and tables",
    )
    parser.add_argument(
        "--operator",
        action="append",
        default=[],
        help="Filter to operator name; can be repeated",
    )
    parser.add_argument(
        "--metric",
        action="append",
        default=[],
        help="Filter to metric type; can be repeated",
    )
    parser.add_argument(
        "--preset",
        choices=sorted(PRESETS.keys()),
        default="all-core",
        help="Metric preset to include when --metric is not supplied",
    )
    parser.add_argument(
        "--start-sec",
        type=float,
        help="Filter samples before this relative second",
    )
    parser.add_argument(
        "--end-sec",
        type=float,
        help="Filter samples after this relative second",
    )
    parser.add_argument(
        "--csv-output",
        help="Optional path for filtered time-series CSV export",
    )
    parser.add_argument(
        "--pivot-workers",
        action="store_true",
        help="Export worker-pivoted CSVs for selected metrics",
    )
    parser.add_argument(
        "--top-workers",
        type=int,
        default=8,
        help="Max worker series to include in worker comparison plots",
    )
    parser.add_argument(
        "--title-prefix",
        default="",
        help="Optional prefix added to plot titles",
    )
    args = parser.parse_args()
    if bool(args.db_path) == bool(args.results_dir):
        parser.error("Specify exactly one of --db-path or --results-dir")
    return args


def metric_unit(metric_type: str) -> str:
    if metric_type.startswith("Latency."):
        return "ms"
    if metric_type in {"OutputRate", "InputRate"}:
        return "records/sec"
    if metric_type in {"IdleRate", "BackpressureRate"}:
        return "percent"
    return "value"


def metric_display_name(metric_type: str) -> str:
    if metric_type.startswith("Latency."):
        return metric_type.split(".", 1)[1]
    return metric_type


def display_value_expression() -> pl.Expr:
    return (
        pl.when(pl.col("metric_type").str.starts_with("Latency."))
        .then(pl.col("metric_value_clean") / 1_000_000.0)
        .otherwise(pl.col("metric_value_clean"))
        .alias("metric_value_display")
    )


def infer_cache_mode(name: str) -> str:
    lowered = name.lower()
    if "crossbatch" in lowered or "cross-batch" in lowered:
        return "cross-batch"
    if "disabled" in lowered:
        return "disabled"
    if "enabled" in lowered or "batch" in lowered:
        return "batch"
    return "unknown"


def clean_label(name: str) -> str:
    label = name.replace("_", " ")
    label = re.sub(r"\bcrossbatch\b", "cross-batch", label, flags=re.IGNORECASE)
    return label.title()


def wrap_label(label: str, width: int = 18) -> str:
    return "\n".join(textwrap.wrap(label, width=width)) or label


def set_plot_style() -> None:
    plt.style.use("seaborn-v0_8-whitegrid")
    plt.rcParams.update(
        {
            "figure.dpi": 160,
            "savefig.dpi": 220,
            "axes.titlesize": 16,
            "axes.titleweight": "semibold",
            "axes.labelsize": 13,
            "xtick.labelsize": 11,
            "ytick.labelsize": 11,
            "legend.fontsize": 10,
            "grid.alpha": 0.25,
            "grid.linewidth": 0.7,
            "axes.spines.top": False,
            "axes.spines.right": False,
        }
    )


def make_output_dirs(root: Path) -> tuple[Path, Path]:
    plots_dir = root / "plots"
    tables_dir = root / "tables"
    plots_dir.mkdir(parents=True, exist_ok=True)
    tables_dir.mkdir(parents=True, exist_ok=True)
    return plots_dir, tables_dir


def load_db_rows(db_path: Path) -> list[tuple[str, str, str, float]]:
    with sqlite3.connect(db_path) as conn:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT operator_id, timestamp, metric_type, metric_value FROM metrics ORDER BY timestamp, rowid"
        )
        return cursor.fetchall()


def load_single_db(db_path: Path) -> pl.DataFrame:
    rows = load_db_rows(db_path)
    if not rows:
        return pl.DataFrame(
            schema={
                "experiment": pl.String,
                "operator_id": pl.String,
                "timestamp": pl.String,
                "metric_type": pl.String,
                "metric_value": pl.Float64,
            }
        )

    experiment = db_path.parent.name if db_path.parent.name else db_path.stem
    return pl.DataFrame(
        {
            "experiment": [experiment] * len(rows),
            "operator_id": [row[0] for row in rows],
            "timestamp": [row[1] for row in rows],
            "metric_type": [row[2] for row in rows],
            "metric_value": [float(row[3]) for row in rows],
        }
    )


def load_results_dir(results_dir: Path) -> pl.DataFrame:
    frames: list[pl.DataFrame] = []
    for db_path in sorted(results_dir.glob("*/metricCollector.db")):
        rows = load_db_rows(db_path)
        if not rows:
            continue
        experiment = db_path.parent.name
        frames.append(
            pl.DataFrame(
                {
                    "experiment": [experiment] * len(rows),
                    "operator_id": [row[0] for row in rows],
                    "timestamp": [row[1] for row in rows],
                    "metric_type": [row[2] for row in rows],
                    "metric_value": [float(row[3]) for row in rows],
                }
            )
        )
    if not frames:
        return pl.DataFrame(
            schema={
                "experiment": pl.String,
                "operator_id": pl.String,
                "timestamp": pl.String,
                "metric_type": pl.String,
                "metric_value": pl.Float64,
            }
        )
    return pl.concat(frames, how="vertical")


def enrich_metrics(df: pl.DataFrame) -> pl.DataFrame:
    if df.is_empty():
        return df

    timestamp_expr = pl.coalesce(
        [
            pl.col("timestamp").str.strptime(
                pl.Datetime(time_zone="UTC"),
                format="%Y-%m-%d %H:%M:%S%.f%:z",
                strict=False,
            ),
            pl.col("timestamp").str.strptime(
                pl.Datetime(time_zone="UTC"),
                format="%Y-%m-%d %H:%M:%S%.f%z",
                strict=False,
            ),
            pl.col("timestamp")
            .str.strptime(pl.Datetime, format="%Y-%m-%d %H:%M:%S%.f", strict=False)
            .dt.replace_time_zone("UTC"),
            pl.col("timestamp")
            .str.strptime(pl.Datetime, format="%Y-%m-%d %H:%M:%S", strict=False)
            .dt.replace_time_zone("UTC"),
        ]
    ).alias("timestamp_dt")

    enriched = df.with_columns(
        [
            pl.col("operator_id").str.extract(r"^(.*?):", 1).fill_null(pl.col("operator_id")).alias("operator_name"),
            pl.col("operator_id").str.extract(r":(\d+)$", 1).cast(pl.Int64, strict=False).alias("worker_id"),
            timestamp_expr,
            pl.when(pl.col("metric_value") < 0).then(None).otherwise(pl.col("metric_value")).alias("metric_value_clean"),
            pl.col("experiment").map_elements(infer_cache_mode, return_dtype=pl.String).alias("cache_mode"),
            pl.col("experiment").map_elements(clean_label, return_dtype=pl.String).alias("experiment_label"),
            pl.col("metric_type").map_elements(metric_unit, return_dtype=pl.String).alias("metric_unit"),
            pl.col("metric_type").map_elements(metric_display_name, return_dtype=pl.String).alias("metric_label"),
        ]
    ).with_columns(display_value_expression())

    starts = enriched.group_by("experiment").agg(pl.col("timestamp_dt").min().alias("experiment_start"))
    enriched = enriched.join(starts, on="experiment", how="left").with_columns(
        ((pl.col("timestamp_dt") - pl.col("experiment_start")).dt.total_milliseconds() / 1000.0).alias("seconds_since_start")
    )
    return enriched


def selected_metrics(args: argparse.Namespace) -> list[str]:
    if args.metric:
        return list(dict.fromkeys(args.metric))
    return PRESETS[args.preset]


def filter_metrics(df: pl.DataFrame, args: argparse.Namespace) -> pl.DataFrame:
    metrics = selected_metrics(args)
    filtered = df.filter(pl.col("metric_type").is_in(metrics))
    if args.operator:
        filtered = filtered.filter(pl.col("operator_name").is_in(args.operator))
    if args.start_sec is not None:
        filtered = filtered.filter(pl.col("seconds_since_start") >= args.start_sec)
    if args.end_sec is not None:
        filtered = filtered.filter(pl.col("seconds_since_start") <= args.end_sec)
    return filtered


def summarize(df: pl.DataFrame, group_cols: list[str]) -> pl.DataFrame:
    if df.is_empty():
        return pl.DataFrame()
    return (
        df.filter(pl.col("metric_value_display").is_not_null())
        .group_by(group_cols + ["metric_type", "metric_unit"])
        .agg(
            [
                pl.len().alias("count"),
                pl.col("metric_value_display").mean().alias("mean"),
                pl.col("metric_value_display").median().alias("p50"),
                pl.col("metric_value_display").quantile(0.95).alias("p95"),
                pl.col("metric_value_display").min().alias("min"),
                pl.col("metric_value_display").max().alias("max"),
            ]
        )
        .sort(group_cols + ["metric_type"])
    )


def write_table(df: pl.DataFrame, path: Path) -> None:
    if df.is_empty():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    df.write_csv(path)


def export_filtered_timeseries(df: pl.DataFrame, path: Path | None) -> None:
    if path is None or df.is_empty():
        return
    export = df.select(
        [
            "experiment",
            "operator_id",
            "operator_name",
            "worker_id",
            "timestamp_dt",
            "seconds_since_start",
            "metric_type",
            "metric_unit",
            "metric_value_clean",
            "metric_value_display",
        ]
    ).sort(["experiment", "operator_name", "worker_id", "metric_type", "timestamp_dt"])
    write_table(export, path)


def export_worker_pivots(df: pl.DataFrame, tables_dir: Path) -> None:
    if df.is_empty():
        return
    for metric in df.select("metric_type").unique().to_series().to_list():
        subset = df.filter(pl.col("metric_type") == metric)
        if subset.get_column("worker_id").drop_nulls().is_empty():
            continue
        pivot = subset.select(
            [
                "experiment",
                "operator_name",
                "seconds_since_start",
                "worker_id",
                "metric_value_display",
            ]
        ).pivot(
            values="metric_value_display",
            index=["experiment", "operator_name", "seconds_since_start"],
            columns="worker_id",
            aggregate_function="mean",
        ).sort(["experiment", "operator_name", "seconds_since_start"])
        metric_slug = slugify(metric)
        write_table(pivot, tables_dir / f"pivot_workers_{metric_slug}.csv")


def slugify(text: str) -> str:
    return re.sub(r"[^a-zA-Z0-9]+", "_", text).strip("_").lower()


def plot_metric_timeseries(df: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    if df.is_empty():
        return
    for metric in df.select("metric_type").unique().to_series().to_list():
        subset = df.filter(
            (pl.col("metric_type") == metric) & pl.col("metric_value_display").is_not_null()
        )
        if subset.is_empty():
            continue

        fig, ax = plt.subplots(figsize=(10.5, 5.8))
        for experiment in subset.select("experiment").unique().to_series().to_list():
            exp_df = subset.filter(pl.col("experiment") == experiment).sort("seconds_since_start")
            series = exp_df.group_by("seconds_since_start").agg(
                pl.col("metric_value_display").mean().alias("value")
            ).sort("seconds_since_start")
            ax.plot(
                series["seconds_since_start"].to_list(),
                series["value"].to_list(),
                linewidth=2.2,
                color=CACHE_MODE_COLORS.get(infer_cache_mode(experiment), CACHE_MODE_COLORS["unknown"]),
                label=clean_label(experiment),
            )

        unit = subset.select("metric_unit").item(0, 0)
        ax.set_title(format_title(title_prefix, f"{metric_display_name(metric)} Over Time"))
        ax.set_xlabel("Seconds Since Start")
        ax.set_ylabel(unit_label(metric, unit))
        ax.legend(loc="upper right", frameon=True)
        fig.tight_layout()
        fig.savefig(plots_dir / f"timeseries_{slugify(metric)}.png")
        plt.close(fig)


def unit_label(metric_type: str, unit: str) -> str:
    if unit == "ms":
        return f"{metric_display_name(metric_type)} ({unit})"
    return f"{metric_display_name(metric_type)} [{unit}]"


def format_title(prefix: str, title: str) -> str:
    if prefix:
        return f"{prefix} | {title}"
    return title


def plot_metric_by_operator(summary: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    if summary.is_empty():
        return
    for metric in summary.select("metric_type").unique().to_series().to_list():
        subset = summary.filter(pl.col("metric_type") == metric).sort("mean", descending=True)
        if subset.is_empty():
            continue

        labels = [wrap_label(x, 16) for x in subset["operator_name"].to_list()]
        values = subset["mean"].to_list()
        unit = subset.select("metric_unit").item(0, 0)

        fig, ax = plt.subplots(figsize=(9.8, 5.8))
        bars = ax.bar(labels, values, color="#3266AD", width=0.65)
        add_bar_labels(ax, bars)
        ax.set_title(format_title(title_prefix, f"Average {metric_display_name(metric)} By Operator"))
        ax.set_ylabel(unit_label(metric, unit))
        fig.autofmt_xdate(rotation=0)
        fig.tight_layout()
        fig.savefig(plots_dir / f"operator_bar_{slugify(metric)}.png")
        plt.close(fig)


def add_bar_labels(ax, bars) -> None:
    ymax = max((bar.get_height() for bar in bars), default=0)
    pad = 0.01 * ymax if ymax else 0.1
    for bar in bars:
        value = bar.get_height()
        if value is None or (isinstance(value, float) and math.isnan(value)):
            continue
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            value + pad,
            format_number(value),
            ha="center",
            va="bottom",
            fontsize=10,
        )


def format_number(value: float) -> str:
    if abs(value) >= 1000:
        return f"{value:,.0f}"
    if abs(value) >= 100:
        return f"{value:.1f}"
    return f"{value:.2f}"


def plot_worker_bars(df: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    if df.is_empty() or df.get_column("worker_id").drop_nulls().is_empty():
        return
    summary = summarize(df, ["experiment", "operator_name", "worker_id"])
    if summary.is_empty():
        return
    for metric in summary.select("metric_type").unique().to_series().to_list():
        subset = summary.filter(pl.col("metric_type") == metric).sort(["experiment", "worker_id"])
        if subset.is_empty():
            continue
        labels = [
            wrap_label(f"{clean_label(exp)}\n{op}: {worker}", 18)
            for exp, op, worker in zip(
                subset["experiment"].to_list(),
                subset["operator_name"].to_list(),
                subset["worker_id"].to_list(),
            )
        ]
        colors = [CACHE_MODE_COLORS.get(infer_cache_mode(exp), CACHE_MODE_COLORS["unknown"]) for exp in subset["experiment"].to_list()]
        values = subset["mean"].to_list()
        unit = subset.select("metric_unit").item(0, 0)

        fig, ax = plt.subplots(figsize=(max(10.5, len(labels) * 0.85), 6.2))
        bars = ax.bar(labels, values, color=colors, width=0.68)
        add_bar_labels(ax, bars)
        ax.set_title(format_title(title_prefix, f"Average {metric_display_name(metric)} By Worker"))
        ax.set_ylabel(unit_label(metric, unit))
        fig.tight_layout()
        fig.savefig(plots_dir / f"worker_bar_{slugify(metric)}.png")
        plt.close(fig)


def plot_worker_timeseries(df: pl.DataFrame, plots_dir: Path, title_prefix: str, top_workers: int) -> None:
    if df.is_empty() or df.get_column("worker_id").drop_nulls().is_empty():
        return
    operators = df.select("operator_name").unique().to_series().to_list()
    for metric in df.select("metric_type").unique().to_series().to_list():
        for operator_name in operators:
            subset = df.filter(
                (pl.col("metric_type") == metric)
                & (pl.col("operator_name") == operator_name)
                & pl.col("worker_id").is_not_null()
                & pl.col("metric_value_display").is_not_null()
            )
            if subset.is_empty():
                continue
            worker_means = (
                subset.group_by(["experiment", "worker_id"])
                .agg(pl.col("metric_value_display").mean().alias("mean_value"))
                .sort("mean_value", descending=True)
            )
            allowed = worker_means.head(top_workers).select(["experiment", "worker_id"])
            subset = subset.join(allowed, on=["experiment", "worker_id"], how="inner")

            fig, ax = plt.subplots(figsize=(10.8, 6.0))
            for experiment, worker_id in subset.select(["experiment", "worker_id"]).unique().rows():
                line_df = (
                    subset.filter((pl.col("experiment") == experiment) & (pl.col("worker_id") == worker_id))
                    .group_by("seconds_since_start")
                    .agg(pl.col("metric_value_display").mean().alias("value"))
                    .sort("seconds_since_start")
                )
                ax.plot(
                    line_df["seconds_since_start"].to_list(),
                    line_df["value"].to_list(),
                    linewidth=2.0,
                    label=f"{clean_label(experiment)} | worker {worker_id}",
                    color=CACHE_MODE_COLORS.get(infer_cache_mode(experiment), CACHE_MODE_COLORS["unknown"]),
                    alpha=0.9,
                )
            unit = subset.select("metric_unit").item(0, 0)
            ax.set_title(format_title(title_prefix, f"{metric_display_name(metric)} By Worker | {operator_name}"))
            ax.set_xlabel("Seconds Since Start")
            ax.set_ylabel(unit_label(metric, unit))
            ax.legend(loc="upper right", frameon=True, ncol=1)
            fig.tight_layout()
            fig.savefig(plots_dir / f"worker_timeseries_{slugify(operator_name)}_{slugify(metric)}.png")
            plt.close(fig)


def plot_latency_breakdown_single(df: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    subset = df.filter(pl.col("metric_type").is_in(LATENCY_BREAKDOWN_METRICS))
    if subset.is_empty():
        return
    summary = summarize(subset, ["experiment", "operator_name"])
    if summary.is_empty():
        return

    rows = []
    for experiment, operator_name in summary.select(["experiment", "operator_name"]).unique().rows():
        label = wrap_label(f"{clean_label(experiment)}\n{operator_name}", 18)
        values = {
            metric: summary.filter(
                (pl.col("experiment") == experiment)
                & (pl.col("operator_name") == operator_name)
                & (pl.col("metric_type") == metric)
            )["mean"].item()
            if not summary.filter(
                (pl.col("experiment") == experiment)
                & (pl.col("operator_name") == operator_name)
                & (pl.col("metric_type") == metric)
            ).is_empty()
            else 0.0
            for metric in LATENCY_BREAKDOWN_METRICS
        }
        rows.append((label, experiment, values))

    fig, ax = plt.subplots(figsize=(max(10.0, len(rows) * 1.4), 6.2))
    x = list(range(len(rows)))
    bottoms = [0.0] * len(rows)
    for metric in LATENCY_BREAKDOWN_METRICS:
        vals = [row[2][metric] for row in rows]
        ax.bar(
            x,
            vals,
            bottom=bottoms,
            color=LATENCY_COMPONENT_COLORS[metric],
            label=metric_display_name(metric),
            width=0.68,
        )
        bottoms = [bottoms[i] + vals[i] for i in range(len(vals))]

    ax.set_xticks(x)
    ax.set_xticklabels([row[0] for row in rows])
    ax.set_ylabel("Latency (ms)")
    ax.set_title(format_title(title_prefix, "Latency Breakdown By Operator"))
    ax.legend(loc="upper right")
    fig.tight_layout()
    fig.savefig(plots_dir / "latency_breakdown_single.png")
    plt.close(fig)


def plot_experiment_bars(summary: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    if summary.is_empty():
        return
    metrics = ["Latency.TotalBatchTime", "OutputRate", "InputRate"]
    for metric in metrics:
        subset = summary.filter(pl.col("metric_type") == metric).sort("mean", descending=True)
        if subset.is_empty():
            continue
        labels = [wrap_label(clean_label(name), 16) for name in subset["experiment"].to_list()]
        values = subset["mean"].to_list()
        unit = subset.select("metric_unit").item(0, 0)
        colors = [CACHE_MODE_COLORS.get(mode, CACHE_MODE_COLORS["unknown"]) for mode in subset["cache_mode"].to_list()]
        fig, ax = plt.subplots(figsize=(max(10.0, len(labels) * 1.1), 6.2))
        bars = ax.bar(labels, values, color=colors, width=0.68)
        add_bar_labels(ax, bars)
        ax.set_title(format_title(title_prefix, f"Average {metric_display_name(metric)} By Experiment"))
        ax.set_ylabel(unit_label(metric, unit))
        add_cache_mode_legend(ax)
        fig.tight_layout()
        fig.savefig(plots_dir / f"experiment_bar_{slugify(metric)}.png")
        plt.close(fig)


def add_cache_mode_legend(ax) -> None:
    handles = [
        plt.Rectangle((0, 0), 1, 1, color=CACHE_MODE_COLORS["batch"], label="batch"),
        plt.Rectangle((0, 0), 1, 1, color=CACHE_MODE_COLORS["disabled"], label="disabled"),
        plt.Rectangle((0, 0), 1, 1, color=CACHE_MODE_COLORS["cross-batch"], label="cross-batch"),
    ]
    ax.legend(handles=handles, loc="upper right", frameon=True)


def plot_latency_breakdown_experiments(summary: pl.DataFrame, plots_dir: Path, title_prefix: str) -> None:
    subset = summary.filter(pl.col("metric_type").is_in(LATENCY_BREAKDOWN_METRICS))
    if subset.is_empty():
        return
    experiments = subset.select(["experiment", "cache_mode"]).unique().sort("experiment")
    labels = [wrap_label(clean_label(name), 16) for name in experiments["experiment"].to_list()]
    cache_modes = experiments["cache_mode"].to_list()

    metric_to_values: dict[str, list[float]] = {metric: [] for metric in LATENCY_BREAKDOWN_METRICS}
    for experiment in experiments["experiment"].to_list():
        for metric in LATENCY_BREAKDOWN_METRICS:
            metric_subset = subset.filter(
                (pl.col("experiment") == experiment) & (pl.col("metric_type") == metric)
            )
            value = metric_subset["mean"].mean() if not metric_subset.is_empty() else 0.0
            metric_to_values[metric].append(float(value))

    fig, ax = plt.subplots(figsize=(max(10.0, len(labels) * 1.15), 6.2))
    x = list(range(len(labels)))
    bottoms = [0.0] * len(labels)
    for metric in LATENCY_BREAKDOWN_METRICS:
        vals = metric_to_values[metric]
        ax.bar(
            x,
            vals,
            bottom=bottoms,
            color=LATENCY_COMPONENT_COLORS[metric],
            width=0.68,
            label=metric_display_name(metric),
        )
        bottoms = [bottoms[i] + vals[i] for i in range(len(vals))]

    for idx, total in enumerate(bottoms):
        ax.text(idx, total + (0.01 * max(bottoms) if max(bottoms) else 0.1), format_number(total), ha="center", va="bottom", fontsize=10)

    ax.set_xticks(x)
    ax.set_xticklabels(labels)
    ax.set_ylabel("Latency (ms)")
    ax.set_title(format_title(title_prefix, "Latency Breakdown By Experiment"))
    ax.legend(loc="upper right")
    add_cache_mode_band(fig, ax, cache_modes)
    fig.tight_layout()
    fig.savefig(plots_dir / "latency_breakdown_experiments.png")
    plt.close(fig)


def add_cache_mode_band(fig, ax, cache_modes: list[str]) -> None:
    text = "Cache Modes: " + ", ".join(f"{mode}" for mode in cache_modes)
    fig.text(0.5, 0.01, text, ha="center", va="bottom", fontsize=9, color="#4C566A")


def print_terminal_summaries(df: pl.DataFrame) -> None:
    if df.is_empty():
        print("No matching metrics found.")
        return
    summary = summarize(df, ["experiment", "operator_name"])
    if summary.is_empty():
        print("No non-sentinel metrics available after filtering.")
        return
    display = summary.select(
        [
            "experiment",
            "operator_name",
            "metric_type",
            pl.col("mean").round(3),
            pl.col("p95").round(3),
            "metric_unit",
            "count",
        ]
    )
    with pl.Config(tbl_rows=20, tbl_cols=8):
        print(display)


def analyze_single_db(df: pl.DataFrame, tables_dir: Path, plots_dir: Path, args: argparse.Namespace) -> None:
    op_summary = summarize(df, ["experiment", "operator_name"])
    worker_summary = summarize(df, ["experiment", "operator_name", "worker_id"])
    write_table(op_summary, tables_dir / "summary_by_operator.csv")
    write_table(worker_summary, tables_dir / "summary_by_worker.csv")
    export_filtered_timeseries(df, Path(args.csv_output) if args.csv_output else tables_dir / "timeseries_filtered.csv")
    if args.pivot_workers:
        export_worker_pivots(df, tables_dir)
    plot_metric_timeseries(df, plots_dir, args.title_prefix)
    plot_metric_by_operator(op_summary, plots_dir, args.title_prefix)
    plot_worker_bars(df, plots_dir, args.title_prefix)
    plot_worker_timeseries(df, plots_dir, args.title_prefix, args.top_workers)
    plot_latency_breakdown_single(df, plots_dir, args.title_prefix)


def analyze_results_dir(df: pl.DataFrame, tables_dir: Path, plots_dir: Path, args: argparse.Namespace) -> None:
    exp_summary = summarize(df, ["experiment", "cache_mode"])
    op_summary = summarize(df, ["experiment", "cache_mode", "operator_name"])
    worker_summary = summarize(df, ["experiment", "cache_mode", "operator_name", "worker_id"])
    write_table(exp_summary, tables_dir / "summary_by_experiment.csv")
    write_table(op_summary, tables_dir / "summary_by_operator.csv")
    write_table(worker_summary, tables_dir / "summary_by_worker.csv")
    export_filtered_timeseries(df, Path(args.csv_output) if args.csv_output else tables_dir / "timeseries_filtered.csv")
    if args.pivot_workers:
        export_worker_pivots(df, tables_dir)
    plot_metric_timeseries(df, plots_dir, args.title_prefix)
    plot_experiment_bars(exp_summary, plots_dir, args.title_prefix)
    plot_latency_breakdown_experiments(op_summary, plots_dir, args.title_prefix)
    plot_worker_bars(df, plots_dir, args.title_prefix)


def main() -> int:
    args = parse_args()

    if pl is None or plt is None:
        missing = []
        if pl is None:
            missing.append("polars")
        if plt is None:
            missing.append("matplotlib")
        print(
            "Missing Python dependencies: "
            + ", ".join(missing)
            + ". Install them with `python3 -m pip install polars matplotlib`.",
            file=sys.stderr,
        )
        return 1

    set_plot_style()

    output_root = Path(args.output_dir)
    plots_dir, tables_dir = make_output_dirs(output_root)

    source_df = (
        load_single_db(Path(args.db_path))
        if args.db_path
        else load_results_dir(Path(args.results_dir))
    )
    if source_df.is_empty():
        print("No metric rows found.", file=sys.stderr)
        return 1

    enriched = enrich_metrics(source_df)
    filtered = filter_metrics(enriched, args)
    print_terminal_summaries(filtered)

    if filtered.is_empty():
        return 1

    if args.db_path:
        analyze_single_db(filtered, tables_dir, plots_dir, args)
    else:
        analyze_results_dir(filtered, tables_dir, plots_dir, args)

    print(f"Wrote plots to {plots_dir}")
    print(f"Wrote tables to {tables_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
