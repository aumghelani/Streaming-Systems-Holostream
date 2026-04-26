#!/bin/bash

NODES=("node1" "node2" "node3")
REMOTE_PATH="/users/sanyamj/HoloStream-Team-5"

echo "[Local] Killing Coordinator..."
pkill -f "./bin/coordinator"

for node in "${NODES[@]}"; do
    echo "[Cluster] Cleaning up $node..."
    # 1. Kill all worker processes
    # 2. Remove old worker logs to prevent confusion
    ssh -n "$node" "pkill -f './worker'; rm -f $REMOTE_PATH/worker_*.log"
done

echo "Cluster released and logs cleared."
