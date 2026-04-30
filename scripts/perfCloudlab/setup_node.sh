#!/usr/bin/env bash
#
# scripts/perfCloudlab/setup_node.sh
#
# WHY: CloudLab nodes come with a bare Ubuntu install. Before HoloStream
# can run, every node needs Go, gcc, and a few libraries. This script
# is idempotent (skips installs that already happened) and can be run
# either via SSH from node0 (see setup_all_nodes.sh) or manually on
# each node if SSH between nodes is not configured.
#
# WHAT: Installs Go 1.25.6, build-essential, librdkafka-dev (for the
# confluent-kafka-go CGo bindings), sqlite3, and Python 3 + matplotlib.
#
# HOW (per node, manually):
#   ssh user@nodeX "bash -s" < scripts/perfCloudlab/setup_node.sh
# OR copy and run on the node:
#   scp scripts/perfCloudlab/setup_node.sh user@nodeX:~
#   ssh user@nodeX "bash ~/setup_node.sh"

set -euo pipefail

GO_VERSION="${GO_VERSION:-1.25.6}"

echo "[setup_node] Updating apt..."
sudo apt-get update -y -qq

echo "[setup_node] Installing build tools, librdkafka, sqlite, python..."
sudo apt-get install -y -qq \
  build-essential wget git pkg-config \
  librdkafka-dev sqlite3 \
  python3 python3-pip

# Install Go only if missing or wrong version
if ! command -v go >/dev/null || [[ "$(go version 2>/dev/null)" != *"go${GO_VERSION}"* ]]; then
  echo "[setup_node] Installing Go ${GO_VERSION}..."
  cd /tmp
  wget -q "https://go.dev/dl/go${GO_VERSION}.linux-amd64.tar.gz"
  sudo rm -rf /usr/local/go
  sudo tar -C /usr/local -xzf "go${GO_VERSION}.linux-amd64.tar.gz"
  rm -f "go${GO_VERSION}.linux-amd64.tar.gz"
  # Make sure new shells pick Go up
  if ! grep -q "/usr/local/go/bin" ~/.profile 2>/dev/null; then
    echo 'export PATH=$PATH:/usr/local/go/bin' >> ~/.profile
  fi
fi

# Make Go available in this script
export PATH="$PATH:/usr/local/go/bin"

echo "[setup_node] Installing matplotlib for analysis..."
pip3 install --quiet matplotlib 2>/dev/null || pip3 install --quiet --user matplotlib

echo "[setup_node] Verifying installs..."
go version
gcc --version | head -1
sqlite3 --version | head -1
python3 --version

echo "[setup_node] Done on $(hostname)."
