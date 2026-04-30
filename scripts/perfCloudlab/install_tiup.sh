#!/usr/bin/env bash
#
# scripts/perfCloudlab/install_tiup.sh
#
# WHY: tiup is the official cluster manager for TiKV/TiDB. We use it to
# bring up a single-node TiKV cluster on node0 from a topology file.
# Run this once per CloudLab experiment on node0.
#
# WHAT: Installs tiup via the official one-line installer + the cluster
# component. Idempotent: skips if already installed.
#
# HOW: bash scripts/perfCloudlab/install_tiup.sh

set -euo pipefail

if command -v tiup >/dev/null 2>&1; then
  echo "[install_tiup] tiup already installed at $(command -v tiup)"
  tiup --version | head -1
  exit 0
fi

echo "[install_tiup] Installing tiup..."
curl --proto '=https' --tlsv1.2 -sSf https://tiup-mirrors.pingcap.com/install.sh | sh

# tiup adds itself to ~/.bashrc but this shell needs PATH right now
export PATH="$PATH:$HOME/.tiup/bin"

# Persist so future shells (including the one started by tiup_start.sh) see it
if ! grep -q ".tiup/bin" ~/.profile 2>/dev/null; then
  echo 'export PATH=$PATH:$HOME/.tiup/bin' >> ~/.profile
fi

echo "[install_tiup] Installing tiup cluster component..."
tiup install cluster

echo "[install_tiup] Done."
tiup --version | head -1
