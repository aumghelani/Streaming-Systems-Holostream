#!/usr/bin/env bash
#
# scripts/perfCloudlab/run_perf_cloudlab.sh
#
# WHY: Drives the full performance comparison on a CloudLab cluster with
# TiKV as the state backend. Runs each experiment as: deploy -> wait ->
# cleanup -> collect metrics -> next experiment. Each experiment gets its
# own metricCollector.db so analyze_metrics.py can compare them.
#
# WHAT: For now we vary only DisableStateCache (true/false) since that's
# the only cache knob in the Go config struct on this branch. Once the
# teammate adds StateCacheMode + CrossBatchCacheCapacity + cross-batch
# logic, this script gets a one-line addition per experiment to test
# those modes.
#
# HOW: bash scripts/perfCloudlab/run_perf_cloudlab.sh <username> [num_workers] [duration_sec]
#      e.g. bash scripts/perfCloudlab/run_perf_cloudlab.sh sanyamj 3 60
#
# PRECONDITIONS:
#   1. TiKV is running on node0 (run tikv_start.sh first)
#   2. node0 can SSH to node1/node2/node3 (cluster scripts use this)
#   3. Repo is checked out on node0 at /users/<username>/HoloStream-Team-5

set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: $0 <username> [num_workers] [duration_sec]"
  echo "Example: $0 sanyamj 3 60"
  exit 1
fi

USER_NAME="$1"
NUM_WORKERS="${2:-3}"
DURATION_SEC="${3:-60}"

SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"
cd "$SCRIPT_DIR/.."/..  # project root

# Detect node0 private IP (used for TiKVAddr)
NODE0_IP=$(hostname -I | tr ' ' '\n' | grep -E '^10\.' | head -1)
if [ -z "$NODE0_IP" ]; then
  NODE0_IP=$(hostname -I | awk '{print $1}')
fi
TIKV_ADDR="$NODE0_IP:2379"

echo "============================================="
echo "HoloStream Perf Suite on CloudLab + TiKV"
echo "  User:      $USER_NAME"
echo "  Workers:   $NUM_WORKERS"
echo "  Duration:  ${DURATION_SEC}s per experiment"
echo "  TiKV addr: $TIKV_ADDR"
echo "============================================="
echo ""

run_one_experiment() {
  local exp_name="$1"
  local disable_cache="$2"

  echo ""
  echo ">>> Experiment: $exp_name (DisableStateCache=$disable_cache)"
  echo ""

  # 1. Generate the per-experiment config from template.
  local cfg_path="/tmp/holostream-${exp_name}-config.yaml"
  sed \
    -e "s|__TIKV_ADDR__|$TIKV_ADDR|g" \
    -e "s|__DISABLE_CACHE__|$disable_cache|g" \
    -e "s|__METRICS_DB_PATH__|data/metricDB/metricCollector.db|g" \
    "$SCRIPT_DIR/config.tikv.template.yaml" > "$cfg_path"

  # 2. Wipe the previous experiment's metric DB so we collect cleanly.
  rm -rf data/metricDB
  mkdir -p data/metricDB

  # 3. Distribute binaries + start coordinator + workers
  bash "$SCRIPT_DIR/distribute_with_config.sh" "$USER_NAME" "$NUM_WORKERS" "$cfg_path"

  # 4. Wait for the cluster to register (matches the team's existing pattern)
  echo "[run_perf] Waiting 10s for workers to register..."
  sleep 10

  # 5. Submit the job (uses whatever DefaultDataflow() returns in user/user.go)
  echo "[run_perf] Deploying job via ./bin/client deploy ..."
  ./bin/client deploy "$cfg_path" || true

  # 6. Let the experiment run
  echo "[run_perf] Running experiment for ${DURATION_SEC}s..."
  sleep "$DURATION_SEC"

  # 7. Cleanup (uses the team's existing cluster_cleanup.sh)
  echo "[run_perf] Cleaning up cluster..."
  if [ -x ./cluster_cleanup.sh ]; then
    ./cluster_cleanup.sh "$USER_NAME" || true
  else
    bash ./cluster_cleanup.sh "$USER_NAME" || true
  fi

  # Coordinator was started backgrounded by distribute_with_config.sh
  pkill -f "./bin/coordinator" 2>/dev/null || true
  sleep 2

  # 8. Collect the metrics DB into a per-experiment results subdir
  bash "$SCRIPT_DIR/collect_metrics.sh" "$exp_name"
}

# ---------------------------------------------------------------------------
# Experiment matrix
# ---------------------------------------------------------------------------
# Today (cross-batch not yet on this branch): only DisableStateCache toggles.
# When teammate lands cross-batch, append more rows here.

run_one_experiment "tikv_cache_enabled"  "false"
run_one_experiment "tikv_cache_disabled" "true"

# ---------------------------------------------------------------------------
# Analyze
# ---------------------------------------------------------------------------

echo ""
echo "[run_perf] Running analysis on $SCRIPT_DIR/results/ ..."
PYTHON_CMD=""
if command -v python >/dev/null 2>&1; then PYTHON_CMD="python"; fi
if [ -z "$PYTHON_CMD" ] && command -v python3 >/dev/null 2>&1; then PYTHON_CMD="python3"; fi

if [ -n "$PYTHON_CMD" ]; then
  $PYTHON_CMD benchmarks/analyze_metrics.py \
    --results-dir "$SCRIPT_DIR/results" \
    --output-dir  "$SCRIPT_DIR/results/charts" \
    --csv-output  "$SCRIPT_DIR/results/summary.csv"
else
  echo "[run_perf] Python missing - run analyzer manually:"
  echo "  python benchmarks/analyze_metrics.py --results-dir $SCRIPT_DIR/results"
fi

echo ""
echo "Done. Results in: $SCRIPT_DIR/results/"
