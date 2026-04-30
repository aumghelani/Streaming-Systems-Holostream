#!/usr/bin/env bash
#
# scripts/perfCloudlab/tikv_stop.sh
#
# WHY: After experiments, free up resources by stopping the TiKV cluster.
# Use --destroy to also wipe the deploy / data dirs (recommended between
# distinct experiment days; otherwise stale data can affect timing).
#
# WHAT:
#   Default mode  : stops processes, keeps data (can restart with tikv_start.sh)
#   --destroy mode: stops + removes deploy and data dirs (full cleanup)
#
# HOW: bash scripts/perfCloudlab/tikv_stop.sh [--destroy] [cluster_name]

set -euo pipefail

DESTROY=false
CLUSTER_NAME="holostream-tikv"

for arg in "$@"; do
  case "$arg" in
    --destroy) DESTROY=true ;;
    *) CLUSTER_NAME="$arg" ;;
  esac
done

export PATH="$PATH:$HOME/.tiup/bin"
if ! command -v tiup >/dev/null 2>&1; then
  echo "[tikv_stop] tiup not found - nothing to do."
  exit 0
fi

if ! tiup cluster list 2>/dev/null | grep -q "^$CLUSTER_NAME "; then
  echo "[tikv_stop] Cluster '$CLUSTER_NAME' not found - nothing to do."
  exit 0
fi

echo "[tikv_stop] Stopping cluster '$CLUSTER_NAME'..."
tiup cluster stop "$CLUSTER_NAME" --yes

if [ "$DESTROY" = "true" ]; then
  echo "[tikv_stop] Destroying cluster '$CLUSTER_NAME' (removing data)..."
  tiup cluster destroy "$CLUSTER_NAME" --yes
  echo "[tikv_stop] Destroyed."
else
  echo "[tikv_stop] Stopped (data preserved). Use --destroy to wipe."
fi
