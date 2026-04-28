#!/bin/bash

if [ $# -lt 1 ]; then
    echo "Usage: $0 <username>"
    echo "Example: $0 sanyamj"
    exit 1
fi

NODES=("node1" "node2" "node3")
USER_NAME=${1:-$USER}
REMOTE_PATH="/users/$USER_NAME/HoloStream-Team-5"

echo "[Local] Killing Coordinator..."
pkill -f "./bin/coordinator"

for node in "${NODES[@]}"; do
    echo "[Cluster] Cleaning up $node..."
    # 1. Kill all worker processes
    # 2. Remove old worker logs to prevent confusion
    ssh -n "$node" "pkill -f './bin/worker|./worker'; rm -f $REMOTE_PATH/worker_*.log"
done

echo "Cluster released and logs cleared."
