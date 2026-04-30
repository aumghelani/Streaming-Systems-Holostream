#!/usr/bin/env bash
#
# scripts/perfCloudlab/distribute_with_config.sh
#
# WHY: The team's existing cluster_distribute.sh hardcodes CONFIG_FILE="config.yaml".
# We need a version that takes the config path as an argument so we can
# deploy with our generated TiKV-specific config WITHOUT touching the
# team's config.yaml or cluster_distribute.sh.
#
# WHAT: Same logic as cluster_distribute.sh (build, scp worker binary +
# config to worker nodes, start coordinator + workers across nodes round-
# robin), but with the config path passed in.
#
# HOW: bash scripts/perfCloudlab/distribute_with_config.sh <username> <num_workers> <config_path>
#      e.g. bash scripts/perfCloudlab/distribute_with_config.sh sanyamj 3 /tmp/holostream-tikv-config.yaml

set -euo pipefail

if [ $# -lt 3 ]; then
  echo "Usage: $0 <username> <num_workers> <config_path>"
  echo "Example: $0 sanyamj 3 /tmp/holostream-tikv-config.yaml"
  exit 1
fi

USER_NAME="$1"
TOTAL_WORKERS="$2"
CONFIG_FILE="$3"
BIN_DIR="./bin"

NODES=("node1" "node2" "node3")
NUM_NODES=${#NODES[@]}
REMOTE_PATH="/users/$USER_NAME/HoloStream-Team-5"

if [ ! -f "$CONFIG_FILE" ]; then
  echo "[distribute] ERROR: config file not found: $CONFIG_FILE"
  exit 1
fi

export PATH="$PATH:/usr/local/go/bin"

HS_ENV_VARS=(
  HS_REUSE_LEVEL
  HS_EVENT_RATE
  HS_MAX_RECORDS
  HS_MODE
  HS_BATCH_OVERLAP
  HS_CACHE_CAPACITY
)

build_env_prefix() {
  local prefix=""
  local value=""
  for var_name in "${HS_ENV_VARS[@]}"; do
    value="${!var_name:-}"
    if [ -n "$value" ]; then
      prefix+="$var_name=$(printf '%q' "$value") "
    fi
  done
  printf '%s' "$prefix"
}

ENV_PREFIX="$(build_env_prefix)"

# 1. Build
if [ "${SKIP_BUILD:-0}" = "1" ]; then
  echo "[distribute] Skipping build (SKIP_BUILD=1)"
else
  echo "[distribute] Building binaries..."
  make build
fi

# 2. Distribute worker binary + chosen config
for node in "${NODES[@]}"; do
  echo "[distribute] Syncing $node ..."
  ssh -n "$USER_NAME@$node" "mkdir -p $REMOTE_PATH/bin"
  scp -q "$BIN_DIR/worker" "$USER_NAME@$node:$REMOTE_PATH/bin/"
  scp -q "$CONFIG_FILE"    "$USER_NAME@$node:$REMOTE_PATH/$(basename "$CONFIG_FILE")"
done

# 3. Start coordinator (background, log to coordinator.log)
echo "[distribute] Starting coordinator with $CONFIG_FILE ..."
nohup env ${ENV_PREFIX}"$BIN_DIR/coordinator" "$CONFIG_FILE" > coordinator.log 2>&1 &
COORD_PID=$!
echo "[distribute] Coordinator PID: $COORD_PID"

# Give the coordinator a moment to bind ports
sleep 2

# 4. Start workers across nodes round-robin
DATA_PORT=5001
STATE_PORT=6001
REMOTE_CONFIG_BASENAME="$(basename "$CONFIG_FILE")"

for (( i=0; i<TOTAL_WORKERS; i++ )); do
  NODE_INDEX=$(( i % NUM_NODES ))
  TARGET_NODE=${NODES[$NODE_INDEX]}
  WORKER_LOG="worker_${i}_port_${DATA_PORT}.log"

  echo "[distribute] Worker $i on $TARGET_NODE (ports $DATA_PORT/$STATE_PORT)..."

  ssh -n -f "$USER_NAME@$TARGET_NODE" \
    "cd $REMOTE_PATH && nohup env ${ENV_PREFIX}./bin/worker $DATA_PORT $STATE_PORT $REMOTE_CONFIG_BASENAME > $WORKER_LOG 2>&1 &"

  ((DATA_PORT++))
  ((STATE_PORT++))
done

echo "[distribute] $TOTAL_WORKERS workers deployed for $USER_NAME."
echo "[distribute] Coordinator log: ./coordinator.log"
