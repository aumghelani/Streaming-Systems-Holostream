#!/usr/bin/env python3
import sqlite3
import os
import re
import matplotlib.pyplot as plt
import numpy as np
from pathlib import Path

BASE_DIR = Path(__file__).parent
DATA_DIR = BASE_DIR / "data_cacheEnabled_2048"

METRIC_TYPES = [
    "OutputRate",
    "InputRate", 
    "Latency.OutputBufferQueueTime",
    "Latency.ProcessingTime",
    "Latency.CommunicationTime",
    "IdleRate",
    "BackpressureRate",
    "Latency.FetchTime",
    "Latency.ProcessTime",
    "Latency.FlushTime",
    "Latency.TotalBatchTime",
    "Latency.KafkaQueueTime",
    "Latency.InputBufferQueueTime",
]

def get_data_dirs():
    dirs = {}
    for d in BASE_DIR.glob("data_cache*"):
        if d.is_dir():
            match = re.match(r"data_cache(Enabled|Disabled)_(\d+)", d.name)
            if match:
                status = match.group(1)
                batch_size = int(match.group(2))
                dirs[(status, batch_size)] = d / "metricDB" / "metricCollector.db"
    return dirs

def get_metric_avg(db_path, metric_type):
    if not db_path.exists():
        return None
    try:
        conn = sqlite3.connect(db_path)
        cursor = conn.cursor()
        cursor.execute(
            "SELECT AVG(metric_value) FROM metrics WHERE metric_type = ?",
            (metric_type,)
        )
        result = cursor.fetchone()[0]
        conn.close()
        return result
    except Exception as e:
        print(f"Error reading {db_path}: {e}")
        return None

def main():
    data_dirs = get_data_dirs()
    
    batch_sizes = sorted(set(bs for _, bs in data_dirs.keys()))
    
    cache_enabled = {m: [] for m in METRIC_TYPES}
    cache_disabled = {m: [] for m in METRIC_TYPES}
    
    for bs in batch_sizes:
        for metric in METRIC_TYPES:
            db_enabled = data_dirs.get(("Enabled", bs))
            db_disabled = data_dirs.get(("Disabled", bs))
            
            val_enabled = get_metric_avg(db_enabled, metric) if db_enabled else None
            val_disabled = get_metric_avg(db_disabled, metric) if db_disabled else None
            
            cache_enabled[metric].append(val_enabled)
            cache_disabled[metric].append(val_disabled)
    
    cache_enabled["InputThroughput"] = []
    cache_disabled["InputThroughput"] = []
    cache_enabled["OutputThroughput"] = []
    cache_disabled["OutputThroughput"] = []
    
    for i, bs in enumerate(batch_sizes):
        in_rate_en = cache_enabled["InputRate"][i]
        in_rate_dis = cache_disabled["InputRate"][i]
        out_rate_en = cache_enabled["OutputRate"][i]
        out_rate_dis = cache_disabled["OutputRate"][i]
        
        cache_enabled["InputThroughput"].append(in_rate_en * bs if in_rate_en else None)
        cache_disabled["InputThroughput"].append(in_rate_dis * bs if in_rate_dis else None)
        cache_enabled["OutputThroughput"].append(out_rate_en * bs if out_rate_en else None)
        cache_disabled["OutputThroughput"].append(out_rate_dis * bs if out_rate_dis else None)
    
    THROUGHPUT_METRICS = ["InputThroughput", "OutputThroughput"]
    
    for metric in METRIC_TYPES + THROUGHPUT_METRICS:
        fig, ax = plt.subplots(figsize=(10, 6))
        
        data_en = cache_enabled.get(metric, cache_enabled.get(metric.replace("Throughput", "Rate")))
        data_dis = cache_disabled.get(metric, cache_disabled.get(metric.replace("Throughput", "Rate")))
        
        valid_enabled = [(bs, v) for bs, v in zip(batch_sizes, data_en) if v is not None]
        valid_disabled = [(bs, v) for bs, v in zip(batch_sizes, data_dis) if v is not None]
        
        if valid_enabled:
            bs_en, vals_en = zip(*valid_enabled)
            ax.plot(bs_en, vals_en, 'o-', label='Cache Enabled', linewidth=2, markersize=8)
        
        if valid_disabled:
            bs_dis, vals_dis = zip(*valid_disabled)
            ax.plot(bs_dis, vals_dis, 's-', label='Cache Disabled', linewidth=2, markersize=8)
        
        ax.set_xlabel('Batch Size (bytes)')
        ylabel = metric.replace('Throughput', 'Throughput (bytes/sec)')
        ax.set_ylabel(ylabel)
        ax.set_title(f'{ylabel} vs Batch Size')
        ax.legend()
        ax.grid(True, alpha=0.3)
        
        filename = metric.replace('.', '_') + '.png'
        plt.tight_layout()
        plt.savefig(BASE_DIR / filename, dpi=150)
        plt.close()
        print(f"Saved: {filename}")
    
    fig, ax = plt.subplots(figsize=(10, 6))
    
    valid_enabled_tp = [(bs, v) for bs, v in zip(batch_sizes, cache_enabled["InputThroughput"]) if v is not None]
    valid_disabled_tp = [(bs, v) for bs, v in zip(batch_sizes, cache_disabled["InputThroughput"]) if v is not None]
    
    if valid_enabled_tp:
        bs_en, vals_en = zip(*valid_enabled_tp)
        ax.plot(bs_en, vals_en, 'o-', label='Cache Enabled', linewidth=2, markersize=8)
    if valid_disabled_tp:
        bs_dis, vals_dis = zip(*valid_disabled_tp)
        ax.plot(bs_dis, vals_dis, 's-', label='Cache Disabled', linewidth=2, markersize=8)
    
    ax.set_xlabel('Batch Size (bytes)')
    ax.set_ylabel('Throughput (bytes/sec)')
    ax.set_title('Throughput (InputRate × BatchSize) vs Batch Size')
    ax.legend()
    ax.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(BASE_DIR / "Throughput_Combined.png", dpi=150)
    plt.close()
    print("Saved: Throughput_Combined.png")
    
    print(f"\nProcessed {len(METRIC_TYPES) + len(THROUGHPUT_METRICS)} metrics across {len(batch_sizes)} batch sizes")

if __name__ == "__main__":
    main()
