#!/usr/bin/env bash
#
# scripts/perfCloudlab/setup_all_nodes.sh
#
# WHY: Run setup_node.sh on every cluster node from node0 in one shot.
# Requires that node0 can SSH to node1/2/3 (same precondition the
# existing cluster_distribute.sh has).
#
# WHAT: SSH-loops setup_node.sh to each node listed in NODES.
#       Runs setup_node.sh locally for node0.
#
# HOW: bash scripts/perfCloudlab/setup_all_nodes.sh <username>
#      e.g. bash scripts/perfCloudlab/setup_all_nodes.sh sanyamj
#
# FALLBACK: If node-to-node SSH is not configured, run setup_node.sh
# manually on each node (see setup_node.sh header for instructions).

set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: $0 <username>"
  echo "Example: $0 sanyamj"
  exit 1
fi

USER_NAME="$1"
SCRIPT_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )" &> /dev/null && pwd )"

# Mirror the node list used by the team's cluster_distribute.sh.
# node0 is implicit (this script runs on node0).
NODES=("node1" "node2" "node3")

echo "[setup_all] Setting up node0 (this machine)..."
bash "$SCRIPT_DIR/setup_node.sh"

for node in "${NODES[@]}"; do
  echo "[setup_all] Setting up $node via SSH..."
  if ! ssh -n -o BatchMode=yes -o ConnectTimeout=5 "$USER_NAME@$node" "echo 'ssh ok'" >/dev/null 2>&1; then
    echo "[setup_all] WARN: cannot SSH to $node as $USER_NAME."
    echo "          Set up SSH keys (ssh-keygen + ssh-copy-id) and retry,"
    echo "          OR run setup_node.sh on $node manually."
    continue
  fi
  ssh -n "$USER_NAME@$node" "bash -s" < "$SCRIPT_DIR/setup_node.sh"
  echo "[setup_all] $node done."
done

echo "[setup_all] All nodes set up."
