#!/usr/bin/env bash
#
# scripts/perfCloudlab/collect_metrics.sh
#
# WHY: After an experiment finishes, the SQLite metrics DB lives at
# data/metricDB/metricCollector.db on node0. Copy it into a results
# subdirectory so subsequent experiments don't overwrite it.
#
# WHAT: cp the metric DB (and -wal/-shm sidecars if present) into
# scripts/perfCloudlab/results/<experiment_name>/.
#
# HOW: bash scripts/perfCloudlab/collect_metrics.sh <experiment_name>
#      e.g. bash scripts/perfCloudlab/collect_metrics.sh tikv_cache_enabled

set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: $0 <experiment_name>"
  exit 1
fi

EXP_NAME="$1"
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
SRC_DIR="data/metricDB"
DEST_DIR="$SCRIPT_DIR/results/$EXP_NAME"

if [ ! -f "$SRC_DIR/metricCollector.db" ]; then
  echo "[collect] WARN: $SRC_DIR/metricCollector.db not found - was the experiment actually run?"
  exit 1
fi

mkdir -p "$DEST_DIR"
cp "$SRC_DIR/metricCollector.db" "$DEST_DIR/"
[ -f "$SRC_DIR/metricCollector.db-wal" ] && cp "$SRC_DIR/metricCollector.db-wal" "$DEST_DIR/" || true
[ -f "$SRC_DIR/metricCollector.db-shm" ] && cp "$SRC_DIR/metricCollector.db-shm" "$DEST_DIR/" || true

echo "[collect] Saved metrics for '$EXP_NAME' to $DEST_DIR"
