#!/usr/bin/env python3

import argparse
import csv
import json
import math
import os
import re
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_RESULTS_DIR = ROOT / "benchmarks" / "results"
BASE_CONFIG_PATH = ROOT / "config.yaml"
BIN_DIR = ROOT / "bin"
COORDINATOR_BIN = BIN_DIR / "coordinator"
WORKER_BIN = BIN_DIR / "worker"
CLIENT_BIN = BIN_DIR / "client"
CLUSTER_CLEANUP_SCRIPT = ROOT / "cluster_cleanup.sh"
PERF_CLOUDLAB_DIR = ROOT / "scripts" / "perfCloudlab"
DISTRIBUTE_WITH_CONFIG_SCRIPT = PERF_CLOUDLAB_DIR / "distribute_with_config.sh"

COORDINATOR_ADDR = "localhost:8888"
COORDINATOR_API_ADDR = "localhost:9999"
COORDINATOR_METRICS_ADDR = "localhost:8887"
WORKER_PORTS = [
    (5001, 6001),
    (5002, 6002),
    (5003, 6003),
    (5004, 6004),
    (5005, 6005),
]

DEFAULT_CACHE_MODES = ["disabled", "batch", "cross-batch"]
DEFAULT_REUSE_LEVELS = ["high", "low"]
DEFAULT_MODES = ["readwrite", "appendonly", "appendwriteonly"]


@dataclass(frozen=True)
class Experiment:
    name: str
    cache_mode: str
    reuse_level: str
    mode: str
    event_rate: int
    max_records: int
    batch_overlap: str
    cache_capacity: int
    eviction_policy: str
    num_workers: int
    run_seconds: int
    metrics_db_relative: str


def parse_csv_arg(raw: str) -> list[str]:
    return [item.strip() for item in raw.split(",") if item.strip()]


def infer_default_overlap(reuse_level: str) -> str:
    if reuse_level == "high":
        return "full"
    return "none"


def build_experiments(args: argparse.Namespace) -> list[Experiment]:
    cache_modes = parse_csv_arg(args.cache_modes)
    reuse_levels = parse_csv_arg(args.reuse_levels)
    modes = parse_csv_arg(args.modes)
    event_rates = [int(value) for value in parse_csv_arg(args.event_rates)]
    cache_capacities = [int(value) for value in parse_csv_arg(args.cache_capacities)]
    eviction_policies = parse_csv_arg(args.eviction_policies)

    if args.batch_overlaps == "auto":
        overlap_mode = "auto"
        explicit_overlaps: list[str] = []
    else:
        overlap_mode = "explicit"
        explicit_overlaps = parse_csv_arg(args.batch_overlaps)

    experiments: list[Experiment] = []
    for cache_mode in cache_modes:
        for reuse_level in reuse_levels:
            overlaps = [infer_default_overlap(reuse_level)] if overlap_mode == "auto" else explicit_overlaps
            for mode in modes:
                for event_rate in event_rates:
                    for batch_overlap in overlaps:
                        for cache_capacity in cache_capacities:
                            for eviction_policy in eviction_policies:
                                run_seconds = (
                                    args.fixed_duration_sec
                                    if args.fixed_duration_sec is not None
                                    else int(math.ceil(args.max_records / max(event_rate, 1)) + args.buffer_sec)
                                )
                                name = (
                                    f"cache-{cache_mode}"
                                    f"__reuse-{reuse_level}"
                                    f"__mode-{mode}"
                                    f"__rate-{event_rate}"
                                    f"__overlap-{batch_overlap}"
                                    f"__cap-{cache_capacity}"
                                    f"__evict-{eviction_policy}"
                                )
                                experiments.append(
                                    Experiment(
                                        name=name,
                                        cache_mode=cache_mode,
                                        reuse_level=reuse_level,
                                        mode=mode,
                                        event_rate=event_rate,
                                        max_records=args.max_records,
                                        batch_overlap=batch_overlap,
                                        cache_capacity=cache_capacity,
                                        eviction_policy=eviction_policy,
                                        num_workers=args.num_workers,
                                        run_seconds=run_seconds,
                                        metrics_db_relative="data/metricDB/metricCollector.db",
                                    )
                                )
    return experiments


def yaml_scalar(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    escaped = str(value).replace('"', '\\"')
    return f'"{escaped}"'


def update_yaml_keys(base_text: str, updates: dict[str, object]) -> str:
    text = base_text
    for key, value in updates.items():
        pattern = re.compile(rf"^(\s*{re.escape(key)}\s*:\s*).*$", re.MULTILINE)
        replacement = f"{key}: {yaml_scalar(value)}"
        if pattern.search(text):
            text = pattern.sub(replacement, text, count=1)
        else:
            if not text.endswith("\n"):
                text += "\n"
            text += replacement + "\n"
    return text


def build_coordinator_addresses(host: str) -> dict[str, str]:
    return {
        "CoordinatorAddr": f"{host}:8888",
        "CoordinatorAPIAddr": f"{host}:9999",
        "CoordinatorMetricCollectorAddr": f"{host}:8887",
    }


def write_experiment_config(
    base_config_path: Path,
    output_path: Path,
    experiment: Experiment,
    coordinator_host: str,
) -> None:
    base_text = base_config_path.read_text(encoding="utf-8")
    coordinator_addresses = build_coordinator_addresses(coordinator_host)
    config_text = update_yaml_keys(
        base_text,
        {
            "CoordinatorAddr": coordinator_addresses["CoordinatorAddr"],
            "CoordinatorAPIAddr": coordinator_addresses["CoordinatorAPIAddr"],
            "CoordinatorMetricCollectorAddr": coordinator_addresses["CoordinatorMetricCollectorAddr"],
            "StateCacheMode": experiment.cache_mode,
            "PrefetchBatch": experiment.cache_mode == "cross-batch",
            "CrossBatchCacheCapacity": experiment.cache_capacity,
            "CrossBatchEvictionPolicy": experiment.eviction_policy,
            "MetricsDBPath": experiment.metrics_db_relative,
        },
    )
    output_path.write_text(config_text, encoding="utf-8")


def cleanup_stale_processes() -> None:
    patterns = [str(COORDINATOR_BIN), str(WORKER_BIN)]
    for pattern in patterns:
        subprocess.run(["pkill", "-f", pattern], cwd=ROOT, check=False)


def cleanup_data_dir() -> None:
    shutil.rmtree(ROOT / "data", ignore_errors=True)


def cleanup_root_logs() -> None:
    coordinator_log = ROOT / "coordinator.log"
    if coordinator_log.exists():
        coordinator_log.unlink()


def build_binaries() -> None:
    subprocess.run(["make", "build"], cwd=ROOT, check=True)


def make_env(experiment: Experiment) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "HS_REUSE_LEVEL": experiment.reuse_level,
            "HS_EVENT_RATE": str(experiment.event_rate),
            "HS_MAX_RECORDS": str(experiment.max_records),
            "HS_MODE": experiment.mode,
            "HS_BATCH_OVERLAP": experiment.batch_overlap,
            "HS_CACHE_CAPACITY": str(experiment.cache_capacity),
        }
    )
    return env


def start_logged_process(command: list[str], log_path: Path, env: dict[str, str]) -> subprocess.Popen:
    log_file = log_path.open("w", encoding="utf-8")
    return subprocess.Popen(
        command,
        cwd=ROOT,
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        preexec_fn=os.setsid,
        text=True,
    )


def wait_for_port(host: str, port: int, timeout_sec: float) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            time.sleep(0.5)
    raise TimeoutError(f"Timed out waiting for {host}:{port}")


def wait_for_worker_registration(log_path: Path, expected_workers: int, timeout_sec: float) -> None:
    deadline = time.time() + timeout_sec
    pattern = re.compile(r"New Worker registered with worker id")
    while time.time() < deadline:
        if log_path.exists():
            content = log_path.read_text(encoding="utf-8", errors="ignore")
            if len(pattern.findall(content)) >= expected_workers:
                return
        time.sleep(0.5)
    raise TimeoutError("Timed out waiting for workers to register")


def terminate_process_group(proc: subprocess.Popen | None, timeout_sec: float = 5.0) -> None:
    if proc is None or proc.poll() is not None:
        return

    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except ProcessLookupError:
        return

    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        if proc.poll() is not None:
            return
        time.sleep(0.2)

    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        return
    proc.wait(timeout=5)


def copy_metrics_files(source_db_path: Path, result_dir: Path) -> None:
    for suffix in ["", "-wal", "-shm"]:
        source = Path(str(source_db_path) + suffix)
        if source.exists():
            shutil.copy2(source, result_dir / source.name)


def copy_if_exists(source: Path, destination: Path) -> None:
    if source.exists():
        shutil.copy2(source, destination)


def scp_from_remote(remote_spec: str, destination: Path) -> bool:
    destination.parent.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        ["scp", "-q", remote_spec, str(destination)],
        cwd=ROOT,
        check=False,
    )
    return result.returncode == 0


def collect_cloudlab_worker_logs(result_dir: Path, args: argparse.Namespace, experiment: Experiment) -> None:
    worker_logs_dir = result_dir / "worker_logs"
    remote_root = args.cloudlab_remote_root or f"/users/{args.cloudlab_user}/HoloStream-Team-5"
    nodes = parse_csv_arg(args.cloudlab_worker_nodes)

    for worker_index in range(experiment.num_workers):
        data_port = 5001 + worker_index
        node = nodes[worker_index % len(nodes)]
        remote_log_name = f"worker_{worker_index}_port_{data_port}.log"
        remote_spec = f"{args.cloudlab_user}@{node}:{remote_root}/{remote_log_name}"
        destination = worker_logs_dir / f"worker_{worker_index}.log"
        scp_from_remote(remote_spec, destination)


def cloudlab_cleanup(args: argparse.Namespace) -> None:
    subprocess.run(
        [str(CLUSTER_CLEANUP_SCRIPT), args.cloudlab_user],
        cwd=ROOT,
        check=False,
    )


def build_cloudlab_env(experiment: Experiment) -> dict[str, str]:
    env = os.environ.copy()
    env.update(make_env(experiment))
    env["SKIP_BUILD"] = "1"
    return env


def deploy_cloudlab_cluster(config_path: Path, args: argparse.Namespace, experiment: Experiment) -> None:
    env = build_cloudlab_env(experiment)
    subprocess.run(
        [
            str(DISTRIBUTE_WITH_CONFIG_SCRIPT),
            args.cloudlab_user,
            str(experiment.num_workers),
            str(config_path),
        ],
        cwd=ROOT,
        env=env,
        check=True,
    )


def sqlite_percentile(values: list[float], percentile: float) -> float:
    if not values:
        return 0.0
    sorted_values = sorted(values)
    index = int(math.ceil(percentile * len(sorted_values))) - 1
    index = max(0, min(index, len(sorted_values) - 1))
    return sorted_values[index]


def metric_unit_and_scale(metric_type: str) -> tuple[str, float]:
    if metric_type.startswith("Latency."):
        return "ms", 1e6
    if metric_type.endswith("Rate"):
        if metric_type in {"IdleRate", "BackpressureRate"}:
            return "percent", 1.0
        return "records/sec", 1.0
    return "raw", 1.0


def write_metric_breakdown(results_dir: Path, experiments: Iterable[Experiment]) -> None:
    output_path = results_dir / "comparison_metrics.csv"
    rows: list[dict[str, object]] = []

    for experiment in experiments:
        db_path = results_dir / experiment.name / "metricCollector.db"
        if not db_path.exists():
            continue

        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        cursor.execute(
            "SELECT operator_id, metric_type, metric_value FROM metrics WHERE metric_value >= 0"
        )
        grouped: dict[tuple[str, str], list[float]] = {}
        for operator_name, metric_type, metric_value in cursor.fetchall():
            grouped.setdefault((operator_name, metric_type), []).append(float(metric_value))
        conn.close()

        for (operator_name, metric_type), values in sorted(grouped.items()):
            unit, scale = metric_unit_and_scale(metric_type)
            normalized_values = [value / scale for value in values]
            rows.append(
                {
                    "experiment": experiment.name,
                    "cache_mode": experiment.cache_mode,
                    "reuse_level": experiment.reuse_level,
                    "mode": experiment.mode,
                    "event_rate": experiment.event_rate,
                    "max_records": experiment.max_records,
                    "batch_overlap": experiment.batch_overlap,
                    "cache_capacity": experiment.cache_capacity,
                    "eviction_policy": experiment.eviction_policy,
                    "operator_name": operator_name,
                    "metric_type": metric_type,
                    "mean": f"{sum(normalized_values) / len(normalized_values):.6f}",
                    "p95": f"{sqlite_percentile(normalized_values, 0.95):.6f}",
                    "metric_unit": unit,
                    "count": len(normalized_values),
                }
            )

    with output_path.open("w", newline="", encoding="utf-8") as csv_file:
        writer = csv.DictWriter(
            csv_file,
            fieldnames=[
                "experiment",
                "cache_mode",
                "reuse_level",
                "mode",
                "event_rate",
                "max_records",
                "batch_overlap",
                "cache_capacity",
                "eviction_policy",
                "operator_name",
                "metric_type",
                "mean",
                "p95",
                "metric_unit",
                "count",
            ],
        )
        writer.writeheader()
        writer.writerows(rows)


def run_analyzer(results_dir: Path) -> None:
    subprocess.run(
        [
            sys.executable,
            str(ROOT / "benchmarks" / "analyze_metrics.py"),
            "--results-dir",
            str(results_dir),
            "--output-dir",
            str(results_dir / "charts"),
            "--csv-output",
            str(results_dir / "summary.csv"),
        ],
        cwd=ROOT,
        check=True,
    )


def run_experiment(experiment: Experiment, result_dir: Path, registration_timeout_sec: float) -> None:
    cleanup_stale_processes()
    cleanup_data_dir()
    cleanup_root_logs()
    result_dir.mkdir(parents=True, exist_ok=True)

    env = make_env(experiment)
    config_path = result_dir / "config.yaml"
    write_experiment_config(BASE_CONFIG_PATH, config_path, experiment, "localhost")
    (result_dir / "metadata.json").write_text(
        json.dumps(asdict(experiment), indent=2, sort_keys=True),
        encoding="utf-8",
    )

    processes: list[subprocess.Popen] = []
    try:
        coordinator_log = result_dir / "coordinator.log"
        coordinator_proc = start_logged_process(
            [str(COORDINATOR_BIN), str(config_path)],
            coordinator_log,
            env,
        )
        processes.append(coordinator_proc)

        wait_for_port("localhost", 8888, 15)
        wait_for_port("localhost", 9999, 15)
        wait_for_port("localhost", 8887, 15)

        for worker_index in range(experiment.num_workers):
            data_port, state_port = WORKER_PORTS[worker_index]
            worker_log = result_dir / f"worker_{worker_index}.log"
            worker_proc = start_logged_process(
                [str(WORKER_BIN), str(data_port), str(state_port), str(config_path)],
                worker_log,
                env,
            )
            processes.append(worker_proc)

        wait_for_worker_registration(
            coordinator_log,
            experiment.num_workers,
            registration_timeout_sec,
        )

        client_log = result_dir / "client.log"
        with client_log.open("w", encoding="utf-8") as log_file:
            subprocess.run(
                [str(CLIENT_BIN), "deploy", str(config_path)],
                cwd=ROOT,
                env=env,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=30,
            )

        time.sleep(experiment.run_seconds)
    finally:
        for proc in reversed(processes):
            terminate_process_group(proc)
        copy_if_exists(ROOT / "coordinator.log", result_dir / "coordinator.log")
        copy_metrics_files(ROOT / experiment.metrics_db_relative, result_dir)
        cleanup_data_dir()
        cleanup_stale_processes()


def run_cloudlab_experiment(
    experiment: Experiment,
    result_dir: Path,
    registration_timeout_sec: float,
    args: argparse.Namespace,
) -> None:
    cloudlab_cleanup(args)
    cleanup_data_dir()
    cleanup_root_logs()
    result_dir.mkdir(parents=True, exist_ok=True)

    coordinator_host = args.cloudlab_coordinator_host
    config_path = result_dir / "config.yaml"
    write_experiment_config(BASE_CONFIG_PATH, config_path, experiment, coordinator_host)
    (result_dir / "metadata.json").write_text(
        json.dumps(asdict(experiment), indent=2, sort_keys=True),
        encoding="utf-8",
    )

    try:
        deploy_cloudlab_cluster(config_path, args, experiment)
        wait_for_worker_registration(ROOT / "coordinator.log", experiment.num_workers, registration_timeout_sec)

        client_log = result_dir / "client.log"
        with client_log.open("w", encoding="utf-8") as log_file:
            subprocess.run(
                [str(CLIENT_BIN), "deploy", str(config_path)],
                cwd=ROOT,
                stdout=log_file,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=30,
            )

        time.sleep(experiment.run_seconds)
        collect_cloudlab_worker_logs(result_dir, args, experiment)
    finally:
        copy_if_exists(ROOT / "coordinator.log", result_dir / "coordinator.log")
        cloudlab_cleanup(args)
        time.sleep(args.cloudlab_post_cleanup_wait_sec)
        copy_metrics_files(ROOT / experiment.metrics_db_relative, result_dir)
        cleanup_data_dir()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run HoloStream experiment matrix locally or on CloudLab.")
    parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS_DIR))
    parser.add_argument("--executor", choices=["local", "cloudlab"], default="local")
    parser.add_argument("--num-workers", type=int, default=5)
    parser.add_argument("--max-records", type=int, default=30000)
    parser.add_argument("--buffer-sec", type=int, default=10)
    parser.add_argument("--fixed-duration-sec", type=int)
    parser.add_argument("--registration-timeout-sec", type=int, default=30)
    parser.add_argument("--cache-modes", default=",".join(DEFAULT_CACHE_MODES))
    parser.add_argument("--reuse-levels", default=",".join(DEFAULT_REUSE_LEVELS))
    parser.add_argument("--modes", default=",".join(DEFAULT_MODES))
    parser.add_argument("--event-rates", default="1000")
    parser.add_argument("--cache-capacities", default="1000")
    parser.add_argument("--eviction-policies", default="lru")
    parser.add_argument("--batch-overlaps", default="auto")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--cloudlab-user")
    parser.add_argument("--cloudlab-coordinator-host", default="node0")
    parser.add_argument("--cloudlab-worker-nodes", default="node1,node2,node3")
    parser.add_argument("--cloudlab-remote-root")
    parser.add_argument("--cloudlab-post-cleanup-wait-sec", type=int, default=2)
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    results_dir = Path(args.results_dir).resolve()
    results_dir.mkdir(parents=True, exist_ok=True)

    if args.executor == "local" and args.num_workers > len(WORKER_PORTS):
        raise ValueError(f"num-workers={args.num_workers} exceeds supported local worker slots={len(WORKER_PORTS)}")

    if args.executor == "cloudlab" and not args.cloudlab_user:
        raise ValueError("--cloudlab-user is required when --executor cloudlab")

    experiments = build_experiments(args)
    if args.limit is not None:
        experiments = experiments[: args.limit]

    if not experiments:
        print("No experiments selected.")
        return 1

    if not args.skip_build:
        build_binaries()

    manifest_path = results_dir / "experiment_manifest.json"
    manifest_path.write_text(
        json.dumps([asdict(experiment) for experiment in experiments], indent=2),
        encoding="utf-8",
    )

    failures: list[dict[str, str]] = []
    for index, experiment in enumerate(experiments, start=1):
        print(f"[{index}/{len(experiments)}] Running {experiment.name} for {experiment.run_seconds}s")
        try:
            if args.executor == "local":
                run_experiment(
                    experiment,
                    results_dir / experiment.name,
                    args.registration_timeout_sec,
                )
            else:
                run_cloudlab_experiment(
                    experiment,
                    results_dir / experiment.name,
                    args.registration_timeout_sec,
                    args,
                )
        except Exception as exc:
            failures.append({"experiment": experiment.name, "error": str(exc)})
            print(f"[FAIL] {experiment.name}: {exc}")

    write_metric_breakdown(results_dir, experiments)
    run_analyzer(results_dir)

    if failures:
        failure_path = results_dir / "failures.json"
        failure_path.write_text(json.dumps(failures, indent=2), encoding="utf-8")
        print(f"Completed with {len(failures)} failure(s). See {failure_path}")
        return 1

    print(f"Completed {len(experiments)} experiment(s). Results in {results_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
