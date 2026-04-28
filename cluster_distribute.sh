#!/bin/bash

# --- Configuration ---
NODES=("node1" "node2" "node3")
NUM_NODES=${#NODES[@]}
CONFIG_FILE="config.yaml"
BIN_DIR="./bin"

# 1. Check for proper arguments
if [ $# -lt 2 ]; then
    echo "Usage: $0 <username> <total_number_of_workers>"
    echo "Example: $0 sanyamj 6"
    exit 1
fi

USER_NAME=${1:-$USER}
TOTAL_WORKERS=$2
REMOTE_PATH="/users/$USER_NAME/HoloStream-Team-5"

export PATH=$PATH:/usr/local/go/bin

# 2. Build
echo "[Local] Building binaries..."
make build || exit 1

# 3. Distribute Files (Once per node)
for node in "${NODES[@]}"; do
    echo "[Cluster] Syncing $node for user $USER_NAME..."
    ssh -n "$node" "mkdir -p $REMOTE_PATH/bin"
    scp $BIN_DIR/worker "$node:$REMOTE_PATH/bin/"
    scp "$CONFIG_FILE" "$node:$REMOTE_PATH/"
done

# 4. Start Coordinator
echo "[Local] Starting Coordinator..."
nohup $BIN_DIR/coordinator "$CONFIG_FILE" > coordinator.log 2>&1 &

# 5. Distribute and Start Workers
DATA_PORT=5001
STATE_PORT=6001

for (( i=0; i<$TOTAL_WORKERS; i++ )); do
    NODE_INDEX=$(( i % NUM_NODES ))
    TARGET_NODE=${NODES[$NODE_INDEX]}
    WORKER_LOG="worker_${i}_port_${DATA_PORT}.log"
    
    echo "[Cluster] Starting Worker $i on $TARGET_NODE (User: $USER_NAME, Port: $DATA_PORT)..."
    
    # We use the dynamic USER_NAME in the SSH string as well
    ssh -n -f "$USER_NAME@$TARGET_NODE" "cd $REMOTE_PATH && nohup ./bin/worker $DATA_PORT $STATE_PORT $CONFIG_FILE > $WORKER_LOG 2>&1 &"
    
    ((DATA_PORT++))
    ((STATE_PORT++))
done

echo "Deployment of $TOTAL_WORKERS workers for $USER_NAME complete."
