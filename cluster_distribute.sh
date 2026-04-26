#!/bin/bash

# --- Configuration ---
NODES=("node1" "node2" "node3")
NUM_NODES=${#NODES[@]}
CONFIG_FILE="config.yaml"
BIN_DIR="./bin"
REMOTE_PATH="/users/sanyamj/HoloStream-Team-5"

if [ $# -lt 1 ]; then
    echo "Usage: $0 <total_number_of_workers>"
    exit 1
fi

TOTAL_WORKERS=$1
export PATH=$PATH:/usr/local/go/bin

# 1. Build
echo "[Local] Building binaries..."
make build || exit 1

# 2. Distribute Files (Once per node)
for node in "${NODES[@]}"; do
    echo "[Cluster] Syncing $node..."
    ssh -n "$node" "mkdir -p $REMOTE_PATH"
    scp $BIN_DIR/worker "$CONFIG_FILE" "$node:$REMOTE_PATH/"
done

# 3. Start Coordinator
echo "[Local] Starting Coordinator..."
nohup $BIN_DIR/coordinator "$CONFIG_FILE" > coordinator.log 2>&1 &

# 4. Distribute and Start Workers
DATA_PORT=5001
STATE_PORT=6001

for (( i=0; i<$TOTAL_WORKERS; i++ )); do
    # Determine which node to use (Round Robin)
    NODE_INDEX=$(( i % NUM_NODES ))
    TARGET_NODE=${NODES[$NODE_INDEX]}
    
    # Unique log name for this specific worker instance
    WORKER_LOG="worker_${i}_port_${DATA_PORT}.log"
    
    echo "[Cluster] Starting Worker $i on $TARGET_NODE (Port $DATA_PORT)..."
    
    # Launch worker with unique log
    ssh -n -f "$TARGET_NODE" "cd $REMOTE_PATH && nohup ./worker $DATA_PORT $STATE_PORT $CONFIG_FILE > $WORKER_LOG 2>&1 &"
    
    ((DATA_PORT++))
    ((STATE_PORT++))
done

echo "Deployment of $TOTAL_WORKERS workers complete."
